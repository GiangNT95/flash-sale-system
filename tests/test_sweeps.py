"""The scheduler's repair jobs and /health against real Postgres and Redis."""

import uuid
from datetime import timedelta

import pytest
from sqlalchemy import delete, func, select, update

from app.core import redis as r
from app.db.models import Order, OrderStatus, Outbox, Payment
from app.db.session import get_sessionmaker
from app.services import heartbeat, payment_simulator, settlement, sweeps
from tests.test_orders import buy, counter, quantity, scalar


async def place(client, shop, quantity_=5):
    (user,), product = await shop.users(1), await shop.product(quantity=quantity_)
    order_id = (await buy(client, user, product, key="k")).json()["order_id"]
    return user, product, uuid.UUID(order_id)


async def execute(statement):
    async with get_sessionmaker()() as session, session.begin():
        await session.execute(statement)


async def status_of(order_id):
    return await scalar(select(Order.status).where(Order.id == order_id))


async def buyers(product):
    return await r.get_redis().hlen(r.buyers_key(product))


async def test_orphan_sweep(db_client, shop):
    (dead, alive), product = await shop.users(2), await shop.product()
    await buy(db_client, alive, product, key="k")
    # a request that died after Lua: unit and buyer entry taken, no order
    redis = r.get_redis()
    await redis.decr(r.stock_key(product))
    await redis.hset(r.buyers_key(product), dead, "lost")
    await redis.zadd(r.reserving_key(product), {dead: 1, alive: 1})  # both old

    await sweeps.sweep_lost_reservations()
    await sweeps.sweep_lost_reservations()

    assert (await counter(product), await quantity(product)) == (4, 4)
    assert await redis.hkeys(r.buyers_key(product)) == [alive]
    assert await redis.zcard(r.reserving_key(product)) == 0


async def test_give_back_sweep(db_client, shop, monkeypatch):
    user, product, order_id = await place(db_client, shop)

    async def lost(_order):
        pass

    with monkeypatch.context() as patch:
        patch.setattr(settlement, "give_back", lost)
        await settlement.mark_failed(order_id, "expired")
    assert (await counter(product), await buyers(product)) == (4, 1)

    await sweeps.sweep_give_backs()
    await sweeps.sweep_give_backs()
    assert (await counter(product), await buyers(product)) == (5, 0)

    assert (await buy(db_client, user, product, key="new")).status_code == 202
    await sweeps.sweep_give_backs()
    assert (await counter(product), await buyers(product)) == (4, 1)  # the new entry stays


@pytest.mark.parametrize(
    ("started_ago", "published_ago", "failed_ago", "expired"),
    [
        (11, 11, None, True),  # payment started 11 minutes ago
        (9, 60, None, False),
        (None, 60, None, False),  # waiting in Kafka never expires
        (None, 181, None, True),  # ... up to ORDER_QUEUE_TIMEOUT
        (None, None, 11, True),  # the outbox row can never be sent
        (None, None, None, False),  # Kafka outage: not yet published
    ],
)
async def test_expiry(db_client, shop, started_ago, published_ago, failed_ago, expired):
    _, product, order_id = await place(db_client, shop)

    def ago(minutes):
        return None if minutes is None else func.now() - timedelta(minutes=minutes)

    await execute(
        update(Order).where(Order.id == order_id).values(payment_started_at=ago(started_ago))
    )
    await execute(
        update(Outbox)
        .where(Outbox.key == str(order_id))
        .values(published_at=ago(published_ago), failed_at=ago(failed_ago))
    )
    await sweeps.expire_pending_orders()
    expected = OrderStatus.failed if expired else OrderStatus.pending
    assert await status_of(order_id) == expected
    assert await counter(product) == (5 if expired else 4)
    # leave no old pending order or unpublished row for other tests
    await settlement.mark_failed(order_id, "expired")
    await execute(delete(Outbox).where(Outbox.key == str(order_id)))


async def test_refund_sweep(db_client, shop):
    _, _, order_id = await place(db_client, shop)
    await payment_simulator.charge(order_id, 10, "success")
    await settlement.mark_failed(order_id, "expired")
    await sweeps.sweep_refunds()
    await sweeps.sweep_refunds()
    assert await status_of(order_id) == OrderStatus.refunded
    assert await scalar(select(Payment.status).where(Payment.order_id == order_id)) == "refunded"
    refunds = select(func.count()).select_from(Outbox).where(Outbox.key == str(order_id))
    assert await scalar(refunds) == 3  # created, failed, refunded


async def test_reconcile_repairs_only_a_stable_drift(db_client, shop, monkeypatch):
    _, product, _ = await place(db_client, shop)
    monkeypatch.setattr(sweeps, "DRIFT_RECHECK_S", 0.01)
    await r.get_redis().set(r.stock_key(product), 1)

    # a reservation in flight: not a quiet moment
    await r.get_redis().zadd(r.reserving_key(product), {str(uuid.uuid4()): 1})
    await sweeps.reconcile()
    assert await counter(product) == 1

    await r.get_redis().delete(r.reserving_key(product))
    await sweeps.reconcile()
    assert await counter(product) == 4


async def test_health(db_client, shop):
    await execute(delete(Outbox))
    await execute(
        update(Order).where(Order.status == OrderStatus.pending).values(status=OrderStatus.paid)
    )
    for job in heartbeat.INTERVALS_S:
        await heartbeat.beat(job)
    healthy = (await db_client.get("/health")).json()
    assert healthy["status"] == "ok", healthy

    await r.get_redis().set(heartbeat.key("expiry"), 1)
    await execute(Outbox.__table__.insert().values(
        topic="orders", key="x", payload={}, failed_at=func.now()
    ))
    degraded = (await db_client.get("/health")).json()
    assert set(degraded["problems"]) == {"scheduler", "outbox_failed_rows"}
    await execute(delete(Outbox))


async def test_missing_heartbeat_counts_after_the_grace(db_client):
    assert await heartbeat.stale_jobs(uptime_s=10) == []
    assert set(await heartbeat.stale_jobs(uptime_s=600)) == set(heartbeat.INTERVALS_S)


def test_every_job_has_an_interval():
    from app.services import scheduler

    assert set(scheduler.JOBS) == set(heartbeat.INTERVALS_S)


async def test_outbox_cleanup(db_client, monkeypatch):
    await execute(delete(Outbox))
    for key, days in (("old", 8), ("new", 1)):
        await execute(Outbox.__table__.insert().values(
            topic="orders", key=key, payload={}, published_at=func.now() - timedelta(days=days)
        ))
    monkeypatch.setattr(sweeps, "_last_cleanup", float("-inf"))
    await sweeps.cleanup_outbox()
    async with get_sessionmaker()() as session:
        assert list(await session.scalars(select(Outbox.key))) == ["new"]
    await execute(delete(Outbox))
