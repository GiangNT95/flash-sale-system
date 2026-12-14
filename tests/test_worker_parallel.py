"""Events of one partition handled in parallel: what may be committed, and when (spec §4)."""

import asyncio
from dataclasses import dataclass

import pytest
from aiokafka import TopicPartition

from app.services import payment_worker

PARTITION = TopicPartition("orders", 0)


@dataclass
class Record:
    offset: int
    key: bytes
    value: bytes


class Consumer:
    def __init__(self, keys: list[str]) -> None:
        self.records = [Record(i, k.encode(), f"{i}".encode()) for i, k in enumerate(keys)]
        self.commits: list[int] = []
        self.failures = 0

    async def getmany(self, partition, timeout_ms=0, max_records=None):
        batch, self.records = self.records[:max_records], self.records[max_records:]
        if not batch:
            await asyncio.sleep(timeout_ms / 1000)
        return {partition: batch} if batch else {}

    async def commit(self, offsets):
        if self.failures:
            self.failures -= 1
            raise RuntimeError("rebalance in progress")
        self.commits.append(offsets[PARTITION])


class Events:
    """Stands for `process`: every event runs until the test releases it."""

    def __init__(self) -> None:
        self.started: list[int] = []
        self.finished: list[int] = []
        self.gates: dict[int, asyncio.Event] = {}

    def gate(self, offset: int) -> asyncio.Event:
        return self.gates.setdefault(offset, asyncio.Event())

    async def process(self, value: bytes, producer) -> None:
        offset = int(value)
        self.started.append(offset)
        await self.gate(offset).wait()
        self.finished.append(offset)

    def release(self, *offsets: int) -> None:
        for offset in offsets:
            self.gate(offset).set()


@pytest.fixture
def events(monkeypatch) -> Events:
    events = Events()
    monkeypatch.setattr(payment_worker, "process", events.process)
    return events


@pytest.fixture
async def consume():
    tasks: list[asyncio.Task] = []

    def start(consumer):
        task = asyncio.create_task(payment_worker._consume_partition(consumer, None, PARTITION))
        tasks.append(task)
        return task

    yield start
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def settle():
    await asyncio.sleep(0.3)


async def test_a_slow_event_does_not_hold_the_others(events, consume):
    consumer = Consumer(["a", "b", "c"])
    consume(consumer)
    events.release(1, 2)
    await settle()
    assert sorted(events.finished) == [1, 2]
    assert consumer.commits == []  # event 0 is not done: nothing may be committed

    events.release(0)
    await settle()
    assert consumer.commits == [3]  # one step over everything that was already done


async def test_the_commit_stops_at_the_first_unfinished_event(events, consume):
    consumer = Consumer(["a", "b", "c"])
    consume(consumer)
    events.release(0, 2)
    await settle()
    assert consumer.commits == [1]


async def test_a_partition_runs_a_bounded_number_of_events(events, consume):
    consume(Consumer([str(i) for i in range(12)]))
    await settle()
    assert events.started == [0, 1, 2, 3, 4]

    events.release(2)  # one slot frees, even though events 0 and 1 still run
    await settle()
    assert events.started == [0, 1, 2, 3, 4, 5]


async def test_two_events_of_one_order_never_run_together(events, consume):
    consume(Consumer(["same", "other", "same"]))
    await settle()
    assert events.started == [0, 1]

    events.release(0)
    await settle()
    assert events.started == [0, 1, 2]


async def test_a_revoked_partition_cancels_its_events_and_commits_no_gap(events, consume):
    consumer = Consumer(["a", "b", "c"])
    task = consume(consumer)
    events.release(1, 2)
    await settle()
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    events.release(0)  # a task left behind would now finish
    await settle()
    assert sorted(events.finished) == [1, 2] and consumer.commits == []


async def test_a_refused_commit_is_sent_again(events, consume):
    consumer = Consumer(["a"])
    consumer.failures = 1
    consume(consumer)
    events.release(0)
    await asyncio.sleep(2.5)  # 1 s back-off after the refusal, then one more fetch
    assert consumer.commits == [1]


async def test_an_event_that_raises_is_never_committed_past(consume, monkeypatch):
    attempts = []

    async def process(value, producer):
        if value == b"0":
            attempts.append(1)
            if len(attempts) == 1:
                raise RuntimeError("a bug outside the retry loop")

    monkeypatch.setattr(payment_worker, "process", process)
    consumer = Consumer(["a", "b"])
    consume(consumer)
    await settle()
    assert consumer.commits == []
    await asyncio.sleep(1.2)
    assert len(attempts) == 2 and consumer.commits == [2]
