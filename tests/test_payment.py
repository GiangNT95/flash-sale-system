"""Payment worker and Saga against real Postgres and Redis; Kafka is faked."""

import asyncio
import json
import uuid

import pytest
from sqlalchemy import select, update
from sqlalchemy.exc import OperationalError

from app.config import get_settings
from app.core import redis as r
from app.core.kafka import newer_status
from app.db.models import Order, OrderStatus, Outbox, Payment
from app.db.session import get_sessionmaker
from app.services import payment_simulator, payment_worker, settlement
from tests.test_orders import buy, counter, quantity, scalar


@pytest.fixture(autouse=True)
def fast_payments(monkeypatch):
    settings = get_settings()
    for name, value in {
        "payment_decline_rate": 0.0,
        "payment_timeout_rate": 0.0,
        "payment_latency_ms": 0,
        "payment_timeout_ms": 0,
    }.items():
        monkeypatch.setattr(settings, name, value)
    monkeypatch.setattr(payment_worker, "TIMEOUT_BACKOFF_S", (0, 0, 0))
    monkeypatch.setattr(payment_worker, "ERROR_BACKOFF_S", (0, 0, 0))


class FakeProducer:
    def __init__(self, failures=0):
        self.failures = failures
        self.sent = []

    async def send_and_wait(self, topic, value=None, headers=None):
        if self.failures:
            self.failures -= 1
            raise TimeoutError("broker down")
        self.sent.append((topic, value))


async def placed(client, shop, simulate=None, quantity_=5):
    (user,), product = await shop.users(1), await shop.product(quantity=quantity_)
    headers = {"X-Simulate-Payment": simulate} if simulate else {}
    response = await buy(client, user, product, **headers)
    order_id = response.json()["order_id"]
    event = await scalar(select(Outbox.payload).where(Outbox.key == order_id))
    return user, product, order_id, event


async def order_of(order_id):
    async with get_sessionmaker()() as session:
        return await session.get(Order, uuid.UUID(order_id))


async def payment_of(order_id):
    return await scalar(select(Payment.status).where(Payment.order_id == uuid.UUID(order_id)))


async def events_of(order_id):
    async with get_sessionmaker()() as session:
        rows = await session.scalars(select(Outbox).where(Outbox.key == order_id).order_by(Outbox.id))
        return [row.payload["type"] for row in rows]


async def test_paid_once_even_when_redelivered(db_client, shop):
    user, product, order_id, event = await placed(db_client, shop)
    url, headers = f"/orders/{order_id}", {"X-User-Id": user}
    assert (await db_client.get(url, headers=headers)).json()["status"] == "pending"
    await payment_worker.handle(event)
    await payment_worker.handle(event)

    order = await order_of(order_id)
    assert order.status == OrderStatus.paid and order.payment_started_at is not None
    assert await payment_of(order_id) == "succeeded"
    assert await events_of(order_id) == ["order.created", "order.paid"]
    # the pending copy was deleted, not rewritten
    assert (await db_client.get(url, headers=headers)).json()["status"] == "paid"


@pytest.mark.parametrize(
    ("simulate", "reason", "payment"),
    [("decline", "declined", "declined"), ("timeout", "payment_timeout", None)],
)
async def test_saga_gives_back_once(db_client, shop, simulate, reason, payment):
    user, product, order_id, event = await placed(db_client, shop, simulate)
    assert (await counter(product), await quantity(product)) == (4, 4)
    await payment_worker.handle(event)
    await payment_worker.handle(event)

    order = await order_of(order_id)
    assert (order.status, order.failure_reason) == (OrderStatus.failed, reason)
    assert (await counter(product), await quantity(product)) == (5, 5)
    assert await r.get_redis().hlen(r.buyers_key(product)) == 0
    assert await payment_of(order_id) == payment
    assert await events_of(order_id) == ["order.created", "order.failed"]
    assert (await buy(db_client, user, product)).status_code == 202  # may buy again


async def test_timeout_after_charge_ends_paid_with_one_charge(db_client, shop):
    _, _, order_id, event = await placed(db_client, shop, "timeout_after_charge")
    await payment_worker.handle(event)
    assert (await order_of(order_id)).status == OrderStatus.paid
    assert await payment_of(order_id) == "succeeded"


async def test_give_back_lost_after_the_commit(db_client, shop, monkeypatch):
    _, product, order_id, event = await placed(db_client, shop, "decline")

    async def redis_down(_order):
        raise ConnectionError("redis")

    with monkeypatch.context() as patch:
        patch.setattr(settlement, "give_back", redis_down)
        with pytest.raises(ConnectionError):
            await payment_worker.handle(event)
    assert (await counter(product), await quantity(product)) == (4, 5)
    await payment_worker.handle(event)  # redelivery
    await payment_worker.handle(event)
    assert await counter(product) == 5


async def test_charge_that_lands_after_expiry_is_refunded(db_client, shop):
    _, product, order_id, event = await placed(db_client, shop)
    await settlement.mark_failed(uuid.UUID(order_id), "expired")
    await payment_simulator.charge(uuid.UUID(order_id), 10)
    await settlement.mark_paid(uuid.UUID(order_id))
    await settlement.mark_paid(uuid.UUID(order_id))
    await payment_worker.handle(event)

    assert (await order_of(order_id)).status == OrderStatus.refunded
    assert await payment_of(order_id) == "refunded"
    assert await events_of(order_id) == ["order.created", "order.failed", "order.refunded"]
    assert (await counter(product), await quantity(product)) == (5, 5)


async def test_first_final_result_wins(db_client, shop):
    _, _, order_id, _ = await placed(db_client, shop)
    order = uuid.UUID(order_id)
    results = await asyncio.gather(
        payment_simulator.charge(order, 10, "success"),
        payment_simulator.charge(order, 10, "decline"),
    )
    assert results[0] == results[1]


async def test_transient_error_is_retried_and_never_dead_lettered(monkeypatch):
    calls = []

    async def flaky(_event):
        calls.append(1)
        if len(calls) < 6:  # more than the 3 retries of an ordinary error
            raise OperationalError("select", {}, Exception("connection lost"))

    async def no_sleep(_seconds):
        pass

    monkeypatch.setattr(payment_worker, "handle", flaky)
    monkeypatch.setattr(payment_worker.asyncio, "sleep", no_sleep)
    producer = FakeProducer()
    await payment_worker.process(b"{}", producer)
    assert len(calls) == 6 and producer.sent == []


async def test_bad_event_goes_to_the_dlq_and_starts_the_clock(db_client, shop, monkeypatch):
    _, _, order_id, event = await placed(db_client, shop)
    calls = []

    async def bug(_event):
        calls.append(1)
        raise KeyError("bug")

    real_sleep = asyncio.sleep
    monkeypatch.setattr(payment_worker, "handle", bug)
    monkeypatch.setattr(payment_worker.asyncio, "sleep", lambda _s: real_sleep(0))
    producer = FakeProducer(failures=2)  # the DLQ write itself fails twice
    value = json.dumps(event).encode()
    await payment_worker.process(value, producer)

    assert len(calls) == 4
    assert producer.sent == [("orders.dlq", value)]
    order = await order_of(order_id)
    assert order.status == OrderStatus.pending and order.payment_started_at is not None
    async with get_sessionmaker()() as session, session.begin():
        await session.execute(
            update(Order).where(Order.id == order.id).values(status=OrderStatus.paid)
        )


def test_rank_rule():
    assert newer_status("refunded", "failed") == "refunded"
    assert newer_status("failed", "refunded") == "refunded"
    assert newer_status("paid", "paid") == "paid"
    assert newer_status(None, "failed") == "failed"
