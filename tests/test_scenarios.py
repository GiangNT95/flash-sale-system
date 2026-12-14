"""Integration scenarios of spec §11 that need only Postgres and Redis."""

import asyncio
import os
import signal
import socket
import subprocess
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from sqlalchemy import func, insert, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.core import background
from app.core import redis as r
from app.db.models import Order, OrderEvent, OrderStatus, Outbox, Payment, Product
from app.db.session import get_sessionmaker
from app.services import order_service, payment_simulator, payment_worker, settlement
from app.services import catalog, stock_sync, sweeps
from tests.conftest import ADMIN_KEY
from tests.support import (
    QueriesPerRequest,
    TcpProxy,
    clean_database,
    database_at,
    execute,
    gather_limited,
    redis_at,
)
from tests.test_orders import Statements, buy, counter, order_count, quantity, scalar
from tests.test_payment import FakeProducer, events_of, order_of, payment_of, placed

ADMIN = {"X-Admin-Key": ADMIN_KEY}
OUTAGE_S = 20
DEAD = "redis://127.0.0.1:1/0"


@pytest.fixture(autouse=True)
def fast_payments(monkeypatch):
    for name in (
        "payment_decline_rate",
        "payment_timeout_rate",
        "payment_latency_ms",
        "payment_timeout_ms",
    ):
        monkeypatch.setattr(get_settings(), name, 0)


@pytest.fixture
async def clean(db_client):
    await clean_database()


async def buyers(product):
    return await r.get_redis().hlen(r.buyers_key(product))


async def statuses(product):
    async with get_sessionmaker()() as session:
        rows = await session.execute(
            select(Order.status, func.count())
            .where(Order.product_id == product)
            .group_by(Order.status)
        )
        return dict(rows.all())


async def outbox_events(product):
    async with get_sessionmaker()() as session:
        rows = await session.scalars(select(Outbox.payload).order_by(Outbox.id))
        return [p for p in rows if p["type"] == "order.created" and p["product_id"] == product]


# --- buying ---


async def test_1000_buyers_for_100_units(db_client, clean, shop):
    users, product = await shop.users(1000), await shop.product(quantity=100)
    await catalog.rebuild_entry(uuid.UUID(product))  # as the scheduler's warm-up does

    interrupted = set()  # buyers who got a 503: their retries may read the DB

    async def client_rules(user):
        """Spec §7: retry with the same key. 100 winners at once can outwait the pool."""
        for _ in range(40):  # past the 5 s after which a retry takes a reservation over
            response = await buy(db_client, user, product, key="k")
            if response.status_code == 503:
                interrupted.add(user)
            elif response.json().get("code") != "REQUEST_IN_PROGRESS":
                break
            await asyncio.sleep(0.2)
        return user, response

    with QueriesPerRequest() as sql:
        results = await gather_limited(100, (sql.measure(client_rules(u)) for u in users))
    won = [queries for (_, response), queries in results if response.status_code == 202]
    lost = [(u, x, queries) for (u, x), queries in results if x.status_code != 202]
    assert len(won) == 100 and min(won) > 0
    assert {response.json()["code"] for _, response, _ in lost} == {"SOLD_OUT"}
    assert sum(queries for user, _, queries in lost if user not in interrupted) == 0
    assert await order_count(product) == 100
    assert (await counter(product), await quantity(product)) == (0, 0)


async def test_same_key_twice_at_once(db_client, clean, shop, monkeypatch):
    (user,), product = await shop.users(1), await shop.product()
    write = order_service._write_order

    async def slow(*args):
        await asyncio.sleep(0.3)
        return await write(*args)

    monkeypatch.setattr(order_service, "_write_order", slow)
    both = await asyncio.gather(*(buy(db_client, user, product, key="k") for _ in range(2)))
    assert sorted(x.status_code for x in both) == [202, 409]
    assert {x.json().get("code") for x in both} == {None, "REQUEST_IN_PROGRESS"}
    again = await buy(db_client, user, product, key="k")
    assert again.status_code == 202 and await order_count(product) == 1


async def test_flood_of_made_up_ids_beside_a_real_buyer(db_client, clean, shop):
    (user,), product = await shop.users(1), await shop.product(quantity=1)

    def fake(i):
        if i % 2:
            return buy(db_client, str(uuid.uuid4()), product)
        return buy(db_client, user, str(uuid.uuid4()))

    with QueriesPerRequest() as sql:
        tasks = [sql.measure(fake(i)) for i in range(5000)]
        tasks.insert(2500, sql.measure(buy(db_client, user, product)))
        results = await gather_limited(100, tasks)
    real = results.pop(2500)[0]
    assert real.status_code == 202, real.text
    assert {response.status_code for response, _ in results} == {401, 404}
    assert sum(queries for _, queries in results) == 0


async def test_flood_of_wrong_prices_then_a_price_change(db_client, clean, shop):
    users, product = await shop.users(1001), await shop.product(quantity=100)
    real, flood = users[0], users[1:]
    await catalog.rebuild_entry(uuid.UUID(product))
    with QueriesPerRequest() as sql:
        tasks = [sql.measure(buy(db_client, u, product, price="9.99")) for u in flood]
        tasks.insert(500, sql.measure(buy(db_client, real, product)))
        results = await gather_limited(100, tasks)
    assert results.pop(500)[0].status_code == 202
    assert {response.status_code for response, _ in results} == {409}
    assert sum(queries for _, queries in results) == 0
    assert await counter(product) == 99

    await db_client.patch(f"/products/{product}", json={"price": "11"}, headers=ADMIN)
    old = await buy(db_client, flood[0], product)
    assert old.json()["code"] == "PRICE_CHANGED"


async def test_charge_uses_the_price_at_order_time(db_client, clean, shop):
    _, product, order_id, event = await placed(db_client, shop)
    await db_client.patch(f"/products/{product}", json={"price": "99"}, headers=ADMIN)
    await payment_worker.handle(event)
    charged = select(Payment.amount).where(Payment.order_id == uuid.UUID(order_id))
    assert await scalar(charged) == 10


# --- stale caches and gates ---


@pytest.mark.parametrize(
    ("change", "status", "code"),
    [
        ({"is_active": False}, 404, "PRODUCT_NOT_FOUND"),
        ({"sale_starts_at": "2099-01-01T00:00:00Z"}, 422, "SALE_NOT_STARTED"),
    ],
)
async def test_stale_cache_after_a_patch(db_client, clean, shop, change, status, code):
    (user,), product = await shop.users(1), await shop.product()
    await db_client.get(f"/products/{product}")
    old_entry = await r.get_redis().get(r.cache_key(product))
    old_gate = await r.get_redis().get(r.sale_key(product))
    await db_client.patch(f"/products/{product}", json=change, headers=ADMIN)
    await r.get_redis().set(r.cache_key(product), old_entry, ex=600)
    await r.get_redis().sadd(r.ACTIVE_IDS, product)

    with Statements() as sql:
        refused = await buy(db_client, user, product)
    assert (refused.status_code, refused.json()["code"], sql.count) == (status, code, 0)

    # The gate write was lost too. A *missing* gate answers 503 (spec §8), so put the old one back.
    await r.get_redis().set(r.sale_key(product), old_gate)
    refused = await buy(db_client, user, product)
    assert (refused.status_code, refused.json()["code"]) == (status, code)
    assert (await counter(product), await buyers(product)) == (5, 0)


# --- dead requests ---


async def die(*_args, **_kwargs):
    raise KeyboardInterrupt  # not an Exception: no give-back runs, like a killed process


async def kill_after_lua(user, product, monkeypatch):
    with monkeypatch.context() as patch:
        patch.setattr(order_service, "_db_step", die)
        with pytest.raises(KeyboardInterrupt):
            await order_service.place_order(
                order_service.Purchase(user, uuid.UUID(product), "k", 10)
            )


async def test_buyer_who_never_retries(db_client, clean, shop, monkeypatch):
    (user,), product = await shop.users(1), await shop.product()
    await kill_after_lua(user, product, monkeypatch)
    assert (await buy(db_client, user, product, key="new")).status_code == 409
    monkeypatch.setattr(sweeps, "ORPHAN_AGE_MS", 0)
    await asyncio.sleep(0.01)
    await sweeps.sweep_lost_reservations()
    assert (await counter(product), await quantity(product)) == (5, 5)
    assert (await buy(db_client, user, product, key="new")).status_code == 202


async def test_reconciliation_repairs_after_a_kill(db_client, clean, shop, monkeypatch):
    (user,), product = await shop.users(1), await shop.product()
    await kill_after_lua(user, product, monkeypatch)
    await r.get_redis().delete(r.reserving_key(product))  # no record for the sweep to find
    monkeypatch.setattr(sweeps, "DRIFT_RECHECK_S", 0.01)
    await sweeps.reconcile()
    assert (await counter(product), await buyers(product)) == (5, 0)


async def test_buyer_entry_without_a_record_is_taken_over(db_client, clean, shop, monkeypatch):
    (user,), product = await shop.users(1), await shop.product()
    await kill_after_lua(user, product, monkeypatch)
    await r.get_redis().zrem(r.reserving_key(product), user)
    response = await buy(db_client, user, product, key="k")
    assert response.status_code == 202, response.text
    assert (await counter(product), await quantity(product)) == (4, 4)


# --- sync ---


async def test_sync_that_overran_runs_again(db_client, clean, shop, monkeypatch):
    product = await shop.product()
    await r.get_redis().set(r.stock_key(product), 99)
    with monkeypatch.context() as patch:
        patch.setattr(stock_sync, "PAUSE_TTL_MS", 1)
        await stock_sync.sync_products([uuid.UUID(product)])
    assert await counter(product) == 99
    await stock_sync.sync_products([uuid.UUID(product)])
    assert await counter(product) == 5


async def test_sync_while_200_orders_are_in_flight(db_client, clean, shop, monkeypatch):
    users, product = await shop.users(200), await shop.product(quantity=300)
    monkeypatch.setattr(get_settings(), "sync_wait_s", 3.0)

    async def later(delay, user):
        await asyncio.sleep(delay)
        return await buy(db_client, user, product)

    async def sync():
        await asyncio.sleep(0.05)
        await stock_sync.sync_products([uuid.UUID(product)])

    *responses, _ = await asyncio.gather(
        *(later(i * 0.001, u) for i, u in enumerate(users)), sync()
    )
    assert {x.status_code for x in responses} <= {202, 503}
    accepted = sum(x.status_code == 202 for x in responses)
    assert accepted == await order_count(product)
    assert await counter(product) <= await quantity(product)
    assert await counter(product) == 300 - accepted


async def test_order_fails_between_the_reads_of_a_sync(db_client, clean, shop, monkeypatch):
    _, product, order_id, _ = await placed(db_client, shop)
    isolation = []

    class Interrupted(AsyncSession):
        interrupted = False

        async def execute(self, statement, *args, **kwargs):
            result = await super().execute(statement, *args, **kwargs)
            text = str(statement)
            if "inventory.quantity" in text and not Interrupted.interrupted:
                Interrupted.interrupted = True
                isolation.append(await super().scalar(select(func.current_setting(
                    "transaction_isolation"))))
                # quantity is read; the order now fails before the buyers and failed ids are
                await settlement.mark_failed(uuid.UUID(order_id), "declined")
            return result

    monkeypatch.setattr(stock_sync, "AsyncSession", Interrupted)
    await stock_sync.sync_products([uuid.UUID(product)])
    assert isolation == ["repeatable read"]
    await sweeps.sweep_give_backs()
    assert (await counter(product), await quantity(product), await buyers(product)) == (5, 5, 0)


# --- payments and recovery ---


async def test_charged_then_flush_then_redelivery(db_client, clean, shop):
    _, _, order_id, event = await placed(db_client, shop, "timeout_after_charge")
    with pytest.raises(payment_simulator.PaymentTimeout):
        await payment_simulator.charge(uuid.UUID(order_id), 10, "timeout_after_charge")
    await r.get_redis().flushdb()  # the worker dies here; Redis restarts
    await payment_worker.handle(event)
    assert (await order_of(order_id)).status == OrderStatus.paid
    assert await scalar(select(func.count()).select_from(Payment)) == 1


async def test_dlq_after_the_charge_is_expired_and_refunded(db_client, clean, shop, monkeypatch):
    _, product, order_id, event = await placed(db_client, shop)

    async def bug_after_charge(_order_id):
        raise KeyError("bug")

    monkeypatch.setattr(settlement, "mark_paid", bug_after_charge)
    monkeypatch.setattr(payment_worker, "ERROR_BACKOFF_S", (0, 0, 0))
    producer = FakeProducer()
    await payment_worker.process(__import__("json").dumps(event).encode(), producer)
    assert [topic for topic, _ in producer.sent] == ["orders.dlq"]
    assert await payment_of(order_id) == "succeeded"

    monkeypatch.setattr(get_settings(), "order_pending_timeout_s", 0)
    await sweeps.expire_pending_orders()
    await sweeps.sweep_refunds()
    assert (await order_of(order_id)).status == OrderStatus.refunded
    assert await payment_of(order_id) == "refunded"
    assert (await counter(product), await quantity(product)) == (5, 5)


async def test_old_failed_order_is_not_given_back_after_a_flush(db_client, clean, shop):
    _, product, order_id, event = await placed(db_client, shop)
    await settlement.mark_failed(uuid.UUID(order_id), "declined")
    await execute(
        update(OrderEvent)
        .where(OrderEvent.event_type == "order.failed")
        .values(created_at=func.now() - timedelta(hours=2))
    )
    await r.get_redis().flushdb()
    await stock_sync.sync_products([uuid.UUID(product)])
    await payment_worker.handle(event)
    assert (await counter(product), await quantity(product)) == (5, 5)


async def test_waiting_orders_do_not_expire_and_raise_the_backlog_alert(db_client, clean, shop):
    users, product = await shop.users(20), await shop.product(quantity=20)
    await gather_limited(10, (buy(db_client, u, product) for u in users))
    # published long ago; the worker has been paused since, past the 10 min expiry
    await execute(update(Outbox).values(published_at=func.now() - timedelta(minutes=30)))
    await sweeps.expire_pending_orders()
    assert await statuses(product) == {OrderStatus.pending: 20}
    assert await sweeps.count_stuck_orders() == 20
    for event in await outbox_events(product):
        await payment_worker.handle(event)
    assert await statuses(product) == {OrderStatus.paid: 20}


@pytest.mark.parametrize("server", ["database", "redis"])
async def test_outage_while_100_orders_are_in_flight(
    db_client, clean, shop, monkeypatch, server
):
    users, product = await shop.users(100), await shop.product(quantity=100)
    await gather_limited(10, (buy(db_client, u, product) for u in users))
    events = await outbox_events(product)
    assert len(events) == 100
    monkeypatch.setattr(get_settings(), "payment_latency_ms", 100)
    monkeypatch.setattr(get_settings(), "payment_decline_rate", 0.2)
    settings = get_settings()
    url, port, at = (
        (settings.database_url, 5432, database_at)
        if server == "database"
        else (settings.redis_url, 6379, redis_at)
    )
    producer, done = FakeProducer(), []

    async def partition(lane):
        for event in lane:
            await payment_worker.process(__import__("json").dumps(event).encode(), producer)
            done.append(event)

    async with TcpProxy(url, port) as proxy, at(proxy.proxied_url, monkeypatch):
        workers = asyncio.gather(*(partition(events[i::6]) for i in range(6)))
        await asyncio.sleep(0.4)
        proxy.cut()
        await asyncio.sleep(1)
        finished = len(done)
        await asyncio.sleep(OUTAGE_S - 1)
        during = len(done)
        proxy.restore()
        await asyncio.wait_for(workers, timeout=90)

    # With Redis down, a successful payment still completes (deleting the status copy is best
    # effort); a failed one needs the give-back, so its partition waits.
    if server == "database":
        assert during == finished
    assert during < 100
    assert producer.sent == []
    assert len(done) == 100
    counts = await statuses(product)
    assert OrderStatus.pending not in counts and sum(counts.values()) == 100
    if server == "redis":
        await sweeps.sweep_give_backs()
    assert await counter(product) == await quantity(product) == counts.get(OrderStatus.failed, 0)


# --- order status polls ---


async def make_pending_orders(shop, count):
    users, product = await shop.users(count), await shop.product(quantity=1)
    ids = [uuid.uuid4() for _ in users]
    async with get_sessionmaker()() as session, session.begin():
        await session.execute(
            insert(Order),
            [
                {
                    "id": i,
                    "user_id": uuid.UUID(u),
                    "product_id": uuid.UUID(product),
                    "quantity": 1,
                    "unit_price": 10,
                    "idempotency_key": "k",
                }
                for i, u in zip(ids, users)
            ],
        )
    return list(zip(ids, users))


async def test_1000_pending_orders_polled_every_second(db_client, clean, shop):
    orders = await make_pending_orders(shop, 1000)

    async def poll_all():
        return await gather_limited(10, (order_service.get_order(i, u) for i, u in orders))

    seconds = 12
    with Statements() as sql:
        for _ in range(seconds):
            started = time.monotonic()
            await poll_all()
            await asyncio.sleep(max(0, 1 - (time.monotonic() - started)))
    # one read per order per 5 s, not one per poll (12,000)
    assert sql.count <= len(orders) * (seconds // 5 + 1)

    await execute(update(Order).values(status=OrderStatus.paid))
    for order_id, _ in orders:
        await settlement.drop_status_copy(order_id)
    await poll_all()
    with Statements() as sql:
        await poll_all()
    assert sql.count == 0


async def test_a_lost_delete_is_bounded_by_the_ttl(db_client, clean, shop, monkeypatch):
    user, _, order_id, _ = await placed(db_client, shop)
    url, headers = f"/orders/{order_id}", {"X-User-Id": user}
    await db_client.get(url, headers=headers)

    async def lost(_order_id):
        pass

    monkeypatch.setattr(settlement, "drop_status_copy", lost)
    await settlement.mark_paid(uuid.UUID(order_id))
    assert (await db_client.get(url, headers=headers)).json()["status"] == "pending"
    await asyncio.sleep(5.2)
    assert (await db_client.get(url, headers=headers)).json()["status"] == "paid"


async def test_order_status_with_redis_down(db_client, clean, shop, monkeypatch):
    user, _, order_id, _ = await placed(db_client, shop)
    async with redis_at(DEAD, monkeypatch):
        response = await db_client.get(f"/orders/{order_id}", headers={"X-User-Id": user})
    assert (response.status_code, response.json()["status"]) == (200, "pending")


# --- operations ---


async def test_full_redis_refuses_orders_and_evicts_nothing(db_client, clean, shop):
    (user,), product = await shop.users(1), await shop.product()
    redis = r.get_redis()
    old = await redis.config_get("maxmemory", "maxmemory-policy")
    assert old["maxmemory-policy"] == "noeviction"
    keys = await redis.dbsize()
    # The setting is instance-wide, so it is put back at once.
    await redis.config_set("maxmemory", 1)
    try:
        response = await buy(db_client, user, product)
        left = await redis.dbsize()
    finally:
        await redis.config_set("maxmemory", old["maxmemory"])
    assert (response.status_code, response.json()["code"]) == (503, "SERVICE_UNAVAILABLE")
    assert left == keys and await counter(product) == 5 and await order_count(product) == 0


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def test_shutdown_during_a_burst_leaves_no_orphan(db_client, clean, shop):
    users, product = await shop.users(300), await shop.product(quantity=300)
    port = free_port()
    windows = sys.platform == "win32"
    server = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app", "--port", str(port),
         "--timeout-graceful-shutdown", "10", "--no-access-log"],
        env=os.environ.copy(),
        creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if windows else 0,
    )
    try:
        limits = httpx.Limits(max_connections=50)
        base = f"http://127.0.0.1:{port}/api/v1"
        async with httpx.AsyncClient(base_url=base, limits=limits, timeout=20) as http:
            for _ in range(100):
                try:
                    await http.get("/health")
                    break
                except httpx.TransportError:
                    await asyncio.sleep(0.1)
            accepted: list = []

            async def one(user):
                try:
                    response = await buy(http, user, product)
                except httpx.TransportError:
                    return None  # refused: the server had stopped taking requests
                if response.status_code == 202:
                    accepted.append(response)
                return response.status_code

            async def stop():
                while len(accepted) < 20:
                    await asyncio.sleep(0.005)
                server.send_signal(signal.CTRL_BREAK_EVENT if windows else signal.SIGTERM)

            *codes, _ = await asyncio.gather(*(one(u) for u in users), stop())
        await asyncio.to_thread(server.wait, 15)
    finally:
        if server.poll() is None:
            server.kill()
    assert set(codes) <= {202, 503, None}
    orders = await order_count(product)
    assert orders >= len(accepted)
    assert await r.get_redis().zcard(r.reserving_key(product)) == 0
    assert await buyers(product) == orders
    assert await counter(product) == await quantity(product) == 300 - orders
