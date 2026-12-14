"""The remaining unit cases of spec §11: give-back table, retries, TTLs, limits."""

import asyncio
import json
import uuid
from datetime import timedelta

import pytest
from redis import exceptions as redis_errors
from sqlalchemy import func, select, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncSessionTransaction

from app.api import health
from app.config import get_settings
from app.core import kafka
from app.core import redis as r
from app.db.models import Order, OrderEvent, OrderStatus, Payment
from app.services import order_service, outbox_relay, payment_simulator, payment_worker
from app.services import settlement, sweeps
from tests.support import execute
from tests.test_lua import keys, load, release, reserve
from tests.test_orders import buy, counter, order_count, quantity, scalar
from tests.test_payment import order_of, placed


async def buyer_count(product):
    return await r.get_redis().hlen(r.buyers_key(product))


@pytest.fixture
def instant_payments(monkeypatch):
    for name in ("payment_latency_ms", "payment_timeout_ms"):
        monkeypatch.setattr(get_settings(), name, 0)
    monkeypatch.setattr(payment_worker, "TIMEOUT_BACKOFF_S", (0, 0, 0))


# --- Lua ---


async def test_release_modes(db_client):
    for mode, stock, held in (("stock", "1", 1), ("buyer", "0", 0)):
        k = await load()
        await reserve(k, "a")
        assert await release(k, "a", mode=mode) == 1
        assert await r.get_redis().get(k["stock"]) == stock
        assert await r.get_redis().hlen(k["buyers"]) == held


async def test_reservation_time_is_redis_time(db_client):
    k = await load()
    before = (await r.redis_now()).timestamp() * 1000
    await reserve(k, "a")
    after = (await r.redis_now()).timestamp() * 1000
    assert before - 1 <= await r.get_redis().zscore(k["reserving"], "a") <= after + 1


async def test_concurrent_claims_have_one_winner(db_client):
    for has_record in (True, False):
        k = keys(uuid.uuid4())
        await r.get_redis().hset(k["buyers"], "a", "k")
        if has_record:
            await r.get_redis().zadd(k["reserving"], {"a": 1})
        claim = [k["buyers"], k["reserving"], k["pause"]]
        results = await asyncio.gather(
            *(r.run_script(r.CLAIM_LUA, claim, ["a", "k", 5000]) for _ in range(10))
        )
        assert sorted(results) == [0] * 9 + [1]


# --- the give-back table ---


async def test_db_says_not_started(db_client, shop):
    (user,), product = await shop.users(1), await shop.product()
    await execute(
        update(Order.__table__.metadata.tables["products"])
        .where(Order.__table__.metadata.tables["products"].c.id == product)
        .values(sale_starts_at=func.now() + timedelta(hours=1))
    )
    response = await buy(db_client, user, product)
    assert response.json()["code"] == "SALE_NOT_STARTED"
    assert (await counter(product), await buyer_count(product)) == (5, 0)


async def test_user_missing_from_the_db(db_client, shop):
    product = await shop.product()
    ghost = str(uuid.uuid4())
    await shop.users(1)
    await r.get_redis().sadd(r.USERS_KNOWN, ghost)
    response = await buy(db_client, ghost, product)
    assert (response.status_code, response.json()["code"]) == (401, "UNKNOWN_USER")
    assert (await counter(product), await buyer_count(product)) == (5, 0)


async def test_commit_outcome_unknown(db_client, shop, monkeypatch):
    """The order committed, but the API never heard: the reservation stays, so a retry finds it."""
    (user, other), product = await shop.users(2), await shop.product(quantity=1)
    commit = AsyncSessionTransaction.__aexit__

    async def unheard(transaction, *exc_info):
        await commit(transaction, *exc_info)
        await asyncio.sleep(5)  # past the 2 s bound of the DB step

    with monkeypatch.context() as patch:
        patch.setattr(AsyncSessionTransaction, "__aexit__", unheard)
        first = await buy(db_client, user, product, key="k")
    assert first.json()["code"] == "SERVICE_UNAVAILABLE"
    assert (await counter(product), await quantity(product), await buyer_count(product)) == (0, 0, 1)

    assert (await buy(db_client, other, product)).json()["code"] == "SOLD_OUT"
    retry = await buy(db_client, user, product, key="k")
    assert retry.status_code == 202, retry.text  # sold out, and still told about the order
    assert await order_count(product) == 1


async def test_commit_that_never_happened_is_taken_over_later(db_client, shop, monkeypatch):
    (user,), product = await shop.users(1), await shop.product()
    commit = AsyncSessionTransaction.__aexit__

    async def lost(transaction, *exc_info):
        error = OSError("connection lost at COMMIT")
        await commit(transaction, OSError, error, None)  # rolls back
        raise error

    with monkeypatch.context() as patch:
        patch.setattr(AsyncSessionTransaction, "__aexit__", lost)
        first = await buy(db_client, user, product, key="k")
    assert first.json()["code"] == "SERVICE_UNAVAILABLE"
    assert (await counter(product), await quantity(product), await buyer_count(product)) == (4, 5, 1)
    assert (await buy(db_client, user, product, key="k")).json()["code"] == "REQUEST_IN_PROGRESS"

    await r.get_redis().zadd(r.reserving_key(product), {user: 0})  # as if 5 s had passed
    assert (await buy(db_client, user, product, key="k")).status_code == 202
    assert (await counter(product), await quantity(product), await order_count(product)) == (4, 4, 1)

@pytest.mark.parametrize(
    ("status", "http", "left", "held"),
    [
        (OrderStatus.pending, 202, 5, 1),  # stock only: the retry's unit returns, its entry stays
        (OrderStatus.paid, 200, 5, 1),
        (OrderStatus.failed, 200, 5, 0),  # stock and buyer
    ],
)
async def test_same_key_again_after_the_buyer_entry_is_gone(
    db_client, shop, status, http, left, held
):
    (user,), product = await shop.users(1), await shop.product()
    first = (await buy(db_client, user, product, key="k")).json()
    await execute(
        update(Order).where(Order.id == uuid.UUID(first["order_id"])).values(status=status)
    )
    await r.get_redis().delete(r.buyers_key(product))
    await r.get_redis().set(r.stock_key(product), 5)
    again = await buy(db_client, user, product, key="k")
    assert (again.status_code, again.json()["order_id"]) == (http, first["order_id"])
    assert (await counter(product), await buyer_count(product)) == (left, held)


async def test_retry_after_success_is_200(db_client, shop):
    (user,), product = await shop.users(1), await shop.product()
    order_id = (await buy(db_client, user, product, key="k")).json()["order_id"]
    await settlement.mark_paid(uuid.UUID(order_id))
    again = await buy(db_client, user, product, key="k")
    assert (again.status_code, again.json()["status"]) == (200, "paid")


@pytest.mark.parametrize(("units", "expected"), [(5, (200, "failed")), (0, (422, "SOLD_OUT"))])
async def test_retry_after_failure(db_client, shop, units, expected):
    (user,), product = await shop.users(1), await shop.product()
    order_id = (await buy(db_client, user, product, key="k")).json()["order_id"]
    await settlement.mark_failed(uuid.UUID(order_id), "declined")
    if not units:
        await r.get_redis().set(r.stock_key(product), 0)
    again = await buy(db_client, user, product, key="k")
    body = again.json()
    assert (again.status_code, body.get("status") or body["code"]) == expected
    assert await buyer_count(product) == 0


# --- payments ---


@pytest.mark.parametrize(("forced", "attempts"), [("decline", 1), ("timeout", 4)])
async def test_only_timeouts_are_retried(
    db_client, shop, monkeypatch, instant_payments, forced, attempts
):
    _, _, _, event = await placed(db_client, shop, forced)
    calls = []
    charge = payment_simulator.charge

    async def counted(*args):
        calls.append(1)
        return await charge(*args)

    monkeypatch.setattr(payment_simulator, "charge", counted)
    await payment_worker.handle(event)
    assert len(calls) == attempts


async def test_demo_header_is_ignored_without_demo_mode(db_client, shop, monkeypatch):
    monkeypatch.setattr(get_settings(), "demo_mode", False)
    *_, event = await placed(db_client, shop, "decline")
    assert "simulate_payment" not in event


async def test_refund_is_idempotent_and_results_survive_a_flush(
    db_client, shop, instant_payments
):
    _, _, order_id, _ = await placed(db_client, shop)
    order = uuid.UUID(order_id)
    assert await payment_simulator.charge(order, 10, "success") == "succeeded"
    await r.get_redis().flushdb()
    assert await payment_simulator.charge(order, 10, "decline") == "succeeded"
    await settlement.mark_failed(order, "expired")
    await settlement.refund_failed_order(order)
    refunded_at = select(Payment.refunded_at).where(Payment.order_id == order)
    first = await scalar(refunded_at)
    await settlement.refund_failed_order(order)
    assert first is not None and await scalar(refunded_at) == first
    assert (await order_of(order_id)).status == OrderStatus.refunded


@pytest.mark.parametrize(
    "error",
    [
        OperationalError("x", {}, Exception()),
        PoolTimeoutError(),
        redis_errors.ConnectionError(),
        redis_errors.TimeoutError(),
        redis_errors.OutOfMemoryError(),
        ConnectionRefusedError(),
        TimeoutError(),
        type("Deadlock", (Exception,), {"sqlstate": "40P01"})(),
        type("Serialisation", (Exception,), {"sqlstate": "40001"})(),
    ],
)
def test_transient_errors(error):
    assert payment_worker.is_transient(error)


@pytest.mark.parametrize("error", [KeyError("x"), ValueError("x"), redis_errors.ResponseError()])
def test_errors_that_go_to_the_dlq(error):
    assert not payment_worker.is_transient(error)


# --- caches, sweeps, health, relay ---


@pytest.mark.parametrize(
    ("status", "ttl"),
    [("pending", 5), ("failed", 30), ("paid", 3600), ("refunded", 3600)],
)
async def test_order_copy_ttl_by_status(db_client, shop, status, ttl):
    user, _, order_id, _ = await placed(db_client, shop)
    await execute(
        update(Order).where(Order.id == uuid.UUID(order_id)).values(status=OrderStatus(status))
    )
    await db_client.get(f"/orders/{order_id}", headers={"X-User-Id": user})
    assert ttl - 1 <= await r.get_redis().ttl(r.order_key(order_id)) <= ttl


@pytest.mark.parametrize("move", ["paid", "failed", "refunded"])
async def test_every_status_change_deletes_the_copy(db_client, shop, move):
    _, _, order_id, _ = await placed(db_client, shop)
    order = uuid.UUID(order_id)
    if move == "refunded":
        await payment_simulator.charge(order, 10, "success")
        await settlement.mark_failed(order, "expired")
    await r.get_redis().set(r.order_key(order_id), "old")
    if move == "paid":
        await settlement.mark_paid(order)
    elif move == "failed":
        await settlement.mark_failed(order, "expired")
    else:
        await settlement.refund_failed_order(order)
    assert await r.get_redis().exists(r.order_key(order_id)) == 0


async def test_give_back_sweep_ignores_old_failures(db_client, shop, monkeypatch):
    _, product, order_id, _ = await placed(db_client, shop)
    order = uuid.UUID(order_id)

    async def lost(_order):
        pass

    with monkeypatch.context() as patch:
        patch.setattr(settlement, "give_back", lost)
        await settlement.mark_failed(order, "expired")
    await execute(
        update(OrderEvent)
        .where(OrderEvent.order_id == order, OrderEvent.event_type == "order.failed")
        .values(created_at=func.now() - timedelta(minutes=11))
    )
    await sweeps.sweep_give_backs()
    assert await counter(product) == 4


@pytest.mark.parametrize(("used", "degraded"), [(69, False), (71, True)])
async def test_health_redis_memory(monkeypatch, used, degraded):
    async def database():
        return {"outbox_lag_s": 0, "outbox_failed_rows": 0, "stuck_orders": 0}

    async def redis():
        return {"redis_memory_used": used / 100, "stale_jobs": [], "worker_stuck": False}

    monkeypatch.setattr(health, "_database", database)
    monkeypatch.setattr(health, "_redis", redis)
    assert ("redis_memory" in (await health.health())["problems"]) is degraded


async def test_a_full_batch_loops_without_sleeping(monkeypatch):
    sizes = [outbox_relay.BATCH_SIZE, outbox_relay.BATCH_SIZE, 3]
    log: list = []

    class Stop(BaseException):
        pass

    async def publish(_producer):
        if not sizes:
            raise Stop
        log.append(sizes[0])
        return outbox_relay.Batch(size=sizes.pop(0))

    async def producer():
        class Producer:
            async def stop(self):
                pass

        return Producer()

    async def idle():
        pass

    sleep = asyncio.sleep

    async def record(seconds):
        log.append("sleep")
        await sleep(0)

    monkeypatch.setattr(outbox_relay, "publish_batch", publish)
    monkeypatch.setattr(outbox_relay, "log_lag", idle)
    monkeypatch.setattr(kafka, "start_producer", producer)
    monkeypatch.setattr(outbox_relay.asyncio, "sleep", record)
    with pytest.raises(Stop):
        await outbox_relay.main()
    assert log == [500, 500, 3, "sleep"]


def test_kafka_message_round_trip():
    payload = {"type": "order.created", "order_id": str(uuid.uuid4()), "unit_price": "10.00"}
    assert json.loads(kafka.encode(payload)) == payload
