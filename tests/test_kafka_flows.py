"""Scenarios of spec §11 against a real broker (TEST_KAFKA_BOOTSTRAP), on throwaway topics.

The relay and the worker run their real `main()` loops.
"""

import asyncio
import json
import os
import time
import uuid

import pytest
from aiokafka import AIOKafkaConsumer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from sqlalchemy import func, select

from app.config import get_settings
from app.core import kafka
from app.db.models import Order, OrderEvent, OrderStatus, Outbox, Payment
from app.db.session import get_sessionmaker
from app.services import order_service, outbox_relay, payment_simulator, payment_worker
from app.services import settlement, sweeps
from tests.support import clean_database, gather_limited
from tests.test_orders import buy, counter, quantity

BOOTSTRAP = os.environ.get("TEST_KAFKA_BOOTSTRAP")
pytestmark = pytest.mark.skipif(not BOOTSTRAP, reason="set TEST_KAFKA_BOOTSTRAP")


@pytest.fixture
async def topics(db_client, monkeypatch):
    await clean_database()  # the relay sends every unpublished row
    suffix = uuid.uuid4().hex[:8]
    orders, dlq = f"test-orders-{suffix}", f"test-dlq-{suffix}"
    admin = AIOKafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    await admin.start()
    await admin.create_topics([NewTopic(orders, 6, 1), NewTopic(dlq, 1, 1)])
    for module in (kafka, order_service, settlement):
        monkeypatch.setattr(module, "ORDERS_TOPIC", orders)
    monkeypatch.setattr(kafka, "DLQ_TOPIC", dlq)
    monkeypatch.setattr(kafka, "PAYMENT_GROUP", f"test-{suffix}")
    monkeypatch.setattr(get_settings(), "kafka_bootstrap_servers", BOOTSTRAP)
    tasks: list[asyncio.Task] = []

    def run(service):
        tasks.append(asyncio.create_task(service.main()))

    yield run, orders, dlq
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await admin.delete_topics([orders, dlq])
    await admin.close()


async def rows():
    async with get_sessionmaker()() as session:
        found = await session.scalars(select(Outbox).order_by(Outbox.id))
        return {o.key: (o.published_at is not None, o.failed_at is not None) for o in found}


async def add_rows(topic, **payloads):
    async with get_sessionmaker()() as session, session.begin():
        session.add_all(Outbox(topic=topic, key=k, payload=p) for k, p in payloads.items())


async def all_final(count, timeout_s):
    deadline = time.monotonic() + timeout_s
    while True:
        async with get_sessionmaker()() as session:
            statuses = list(await session.scalars(select(Order.status)))
        if len(statuses) == count and OrderStatus.pending not in statuses:
            return statuses
        assert time.monotonic() < deadline, f"not final: {statuses}"
        await asyncio.sleep(0.2)


async def test_100_orders_are_final_in_time(db_client, shop, topics):
    run, *_ = topics
    users, product = await shop.users(100), await shop.product(quantity=100)
    run(outbox_relay)
    run(payment_worker)
    await asyncio.sleep(5)  # let the group settle before the sale starts
    await gather_limited(20, (buy(db_client, u, product) for u in users))
    await all_final(100, timeout_s=30)

    async with get_sessionmaker()() as session:
        took = sorted(
            (finished - placed).total_seconds()
            for finished, placed in await session.execute(
                select(OrderEvent.created_at, Order.created_at)
                .join(Order, Order.id == OrderEvent.order_id)
                .where(OrderEvent.event_type.in_(["order.paid", "order.failed"]))
            )
        )
    assert len(took) == 100 and took[94] < 10 and took[-1] < 30


async def test_kafka_down_then_back(db_client, shop, topics, monkeypatch):
    run, *_ = topics
    users, product = await shop.users(20), await shop.product(quantity=20)
    monkeypatch.setattr(get_settings(), "kafka_bootstrap_servers", "127.0.0.1:1")
    run(outbox_relay)
    responses = await gather_limited(10, (buy(db_client, u, product) for u in users))
    assert {x.status_code for x in responses} == {202}
    monkeypatch.setattr(get_settings(), "order_pending_timeout_s", 0)
    await sweeps.expire_pending_orders()  # not published yet: nothing expires
    assert set((await rows()).values()) == {(False, False)}

    monkeypatch.setattr(get_settings(), "kafka_bootstrap_servers", BOOTSTRAP)
    run(payment_worker)
    statuses = await all_final(20, timeout_s=90)
    async with get_sessionmaker()() as session:
        reasons = set(await session.scalars(select(Order.failure_reason)))
    assert "expired" not in reasons
    for _ in range(50):  # the outcome events are published a moment after the status changes
        if all(published for published, _ in (await rows()).values()):
            break
        await asyncio.sleep(0.2)
    assert all(published for published, _ in (await rows()).values())
    assert await counter(product) == await quantity(product) == statuses.count(OrderStatus.failed)


async def test_oversized_row_does_not_block_the_queue(db_client, topics):
    run, orders, _ = topics
    await add_rows(orders, a={"type": "x"})
    await add_rows(orders, big={"type": "x" * 2_000_000})
    await add_rows(orders, c={"type": "x"})
    producer = await kafka.start_producer()
    try:
        await outbox_relay.publish_batch(producer)
    finally:
        await producer.stop()
    assert await rows() == {"a": (True, False), "big": (False, True), "c": (True, False)}


async def test_missing_topic_marks_nothing(db_client, topics):
    await add_rows(f"no-such-topic-{uuid.uuid4().hex}", a={"type": "x"}, b={"type": "x"})
    producer = await kafka.start_producer()
    try:
        with pytest.raises(Exception) as error:
            await asyncio.wait_for(outbox_relay.publish_batch(producer), 60)
    finally:
        await producer.stop()
    assert kafka.is_retriable(error.value)
    assert set((await rows()).values()) == {(False, False)}


async def test_bad_event_reaches_the_real_dlq(db_client, topics):
    run, orders, dlq = topics
    bad = {"type": "order.created", "order_id": str(uuid.uuid4())}
    run(payment_worker)
    producer = await kafka.start_producer()
    consumer = AIOKafkaConsumer(dlq, bootstrap_servers=BOOTSTRAP, auto_offset_reset="earliest")
    await consumer.start()
    try:
        await producer.send_and_wait(orders, kafka.encode(bad))
        record = await asyncio.wait_for(consumer.getone(), 60)
    finally:
        await consumer.stop()
        await producer.stop()
    assert json.loads(record.value) == bad


async def test_a_hanging_payment_holds_no_other_order_and_is_not_lost(
    db_client, shop, topics, monkeypatch
):
    run, *_ = topics
    users, product = await shop.users(30), await shop.product(quantity=30)
    charge = payment_simulator.charge
    hanging: list[uuid.UUID] = []
    provider_hangs = True

    async def first_one_hangs(order_id, amount, forced=None):
        if provider_hangs:
            hanging.append(order_id) if not hanging else None
            if order_id == hanging[0]:
                await asyncio.sleep(3600)
        return await charge(order_id, amount, "success")  # no random declines here

    async def statuses():
        async with get_sessionmaker()() as session:
            return list(await session.scalars(select(Order.status)))

    monkeypatch.setattr(payment_simulator, "charge", first_one_hangs)
    run(outbox_relay)
    worker = asyncio.create_task(payment_worker.main())
    await gather_limited(10, (buy(db_client, u, product) for u in users))
    for _ in range(150):
        if (await statuses()).count(OrderStatus.paid) == 29:
            break
        await asyncio.sleep(0.2)
    assert (await statuses()).count(OrderStatus.paid) == 29
    worker.cancel()  # dies with the first order unfinished
    await asyncio.gather(worker, return_exceptions=True)

    provider_hangs = False
    run(payment_worker)  # the unfinished event must be delivered again
    assert set(await all_final(30, timeout_s=60)) == {OrderStatus.paid}
    async with get_sessionmaker()() as session:
        assert await session.scalar(select(func.count()).select_from(Payment)) == 30
