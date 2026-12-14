"""Relay error handling, with a fake producer."""

import asyncio

import pytest
from aiokafka.errors import KafkaTimeoutError, MessageSizeTooLargeError
from sqlalchemy import delete, select

from app.db.models import Outbox
from app.db.session import get_sessionmaker
from app.services import outbox_relay


@pytest.fixture
async def outbox(db_client):
    async with get_sessionmaker()() as session, session.begin():
        await session.execute(delete(Outbox))

    async def add(*names):
        async with get_sessionmaker()() as session, session.begin():
            session.add_all(Outbox(topic="orders", key=n, payload={"type": n}) for n in names)

    return add


class FakeProducer:
    """Keys in `errors` fail with that error when their acknowledgement is awaited."""

    def __init__(self, errors=None):
        self.errors = errors or {}
        self.sent = []

    async def send(self, topic, value=None, key=None):
        future = asyncio.get_running_loop().create_future()
        if error := self.errors.get(key.decode()):
            future.set_exception(error)
        else:
            self.sent.append(key.decode())
            future.set_result(None)
        return future


async def rows():
    async with get_sessionmaker()() as session:
        found = await session.scalars(select(Outbox).order_by(Outbox.id))
        return {o.key: (o.published_at is not None, o.failed_at is not None) for o in found}


async def test_publishes_in_order(outbox):
    await outbox("a", "b", "c")
    producer = FakeProducer()
    batch = await outbox_relay.publish_batch(producer)
    assert (batch.size, batch.published, producer.sent) == (3, 3, ["a", "b", "c"])
    assert (await outbox_relay.publish_batch(producer)).size == 0


async def test_retriable_error_marks_nothing(outbox):
    await outbox("a", "b")
    with pytest.raises(KafkaTimeoutError):
        await outbox_relay.publish_batch(FakeProducer({"b": KafkaTimeoutError()}))
    assert await rows() == {"a": (False, False), "b": (False, False)}


async def test_one_bad_message_fails_only_its_row(outbox):
    await outbox("a", "big", "c")
    await outbox_relay.publish_batch(FakeProducer({"big": MessageSizeTooLargeError()}))
    assert await rows() == {"a": (True, False), "big": (False, True), "c": (True, False)}


async def test_whole_batch_failing_alike_marks_nothing(outbox):
    await outbox("a", "b")
    error = MessageSizeTooLargeError()
    with pytest.raises(outbox_relay.SystemicFailure):
        await outbox_relay.publish_batch(FakeProducer({"a": error, "b": error}))
    assert await rows() == {"a": (False, False), "b": (False, False)}
