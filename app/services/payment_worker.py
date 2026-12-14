"""Consumes `orders`: charge, record the outcome, compensate (spec §4, §8).

At-least-once: the offset is committed last, and every step is safe to repeat.
"""

import asyncio
import json
import logging
import time
import uuid

from aiokafka import ConsumerRebalanceListener, TopicPartition
from redis import exceptions as redis_errors
from sqlalchemy import func, select, update
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from app.core import kafka
from app.core.process import run_service
from app.core.redis import close_redis, get_redis
from app.db.models import Order, OrderStatus
from app.db.session import get_engine, get_sessionmaker
from app.services import heartbeat, payment_simulator, settlement

logger = logging.getLogger("payment-worker")

TIMEOUT_BACKOFF_S = (0.5, 1, 2)
ERROR_BACKOFF_S = (1, 2, 4)
MAX_TRANSIENT_BACKOFF_S = 30
STUCK_AFTER_S = 60

TRANSIENT_REDIS = (
    redis_errors.ConnectionError,
    redis_errors.TimeoutError,
    redis_errors.OutOfMemoryError,
    redis_errors.ReadOnlyError,
)
# connection, serialisation, deadlock, lock or statement timeout, resources, shutdown
TRANSIENT_SQLSTATES = ("08", "40001", "40P01", "55P03", "57014", "53", "57P")


def is_transient(error: BaseException) -> bool:
    """A failure of the infrastructure says nothing about the event: never the DLQ."""
    if isinstance(error, (PoolTimeoutError, OperationalError, InterfaceError)):
        return True
    if isinstance(error, DBAPIError) and error.connection_invalidated:
        return True
    sqlstate = getattr(getattr(error, "orig", error), "sqlstate", None)
    if sqlstate and sqlstate.startswith(TRANSIENT_SQLSTATES):
        return True
    return isinstance(error, TRANSIENT_REDIS) or kafka.is_retriable(error)


async def _charge(order: Order, forced: str | None) -> str:
    """Only timeouts are retried. A decline is final."""
    for delay in (*TIMEOUT_BACKOFF_S, None):
        try:
            return await payment_simulator.charge(order.id, order.unit_price, forced)
        except payment_simulator.PaymentTimeout:
            if delay is None:
                break
            await asyncio.sleep(delay)
    return "timeout"


async def handle(event: dict) -> None:
    if event.get("type") != "order.created":
        return
    order_id = uuid.UUID(event["order_id"])
    async with get_sessionmaker()() as session:
        order = await session.get(Order, order_id)
    if order is None:
        raise ValueError(f"no order {order_id}")

    if order.status == OrderStatus.failed:
        await settlement.finish_failed(order)
        return
    if order.status != OrderStatus.pending:
        return

    await _start_payment_clock(order_id)
    result = await _charge(order, event.get("simulate_payment"))
    if result == "succeeded":
        await settlement.mark_paid(order_id)
    else:
        reason = "declined" if result == "declined" else "payment_timeout"
        await settlement.mark_failed(order_id, reason)


async def _start_payment_clock(order_id: uuid.UUID) -> None:
    """Its own short transaction: the expiry clock starts here, not at publishing."""
    async with get_sessionmaker()() as session, session.begin():
        await session.execute(
            update(Order)
            .where(Order.id == order_id, Order.payment_started_at.is_(None))
            .values(payment_started_at=func.now())
        )


async def _until_done(step, what: str) -> None:
    """Retry a step that must not be skipped, such as the DLQ write."""
    delay = 1
    while True:
        try:
            await step()
            return
        except Exception as exc:
            logger.warning("%s failed, retrying in %d s: %r", what, delay, exc)
            await asyncio.sleep(delay)
            delay = min(delay * 2, MAX_TRANSIENT_BACKOFF_S)


async def _dead_letter(value: bytes, error: Exception, producer) -> None:
    """Returns only once the broker has the event, so the offset may be committed."""

    async def send() -> None:
        await producer.send_and_wait(
            kafka.DLQ_TOPIC, value=value, headers=[("error", repr(error)[:2000].encode())]
        )

    await _until_done(send, "DLQ write")
    try:
        order_id = uuid.UUID(json.loads(value)["order_id"])
    except (ValueError, KeyError, TypeError):
        return  # unreadable: only ORDER_QUEUE_TIMEOUT can catch its order

    async def stamp() -> None:
        async with get_sessionmaker()() as session:
            exists = await session.scalar(select(Order.id).where(Order.id == order_id))
        if exists:
            await _start_payment_clock(order_id)

    await _until_done(stamp, "stamping payment_started_at")


async def process(value: bytes, producer) -> None:
    """Returns when the offset may be committed."""
    attempts = 0
    delay = 1
    started = time.monotonic()
    while True:
        try:
            await handle(json.loads(value))
            return
        except Exception as exc:
            if is_transient(exc):
                logger.warning("transient failure, retrying in %d s: %r", delay, exc)
                if time.monotonic() - started > STUCK_AFTER_S:
                    await _report_stuck()
                await asyncio.sleep(delay)
                delay = min(delay * 2, MAX_TRANSIENT_BACKOFF_S)
            elif attempts < len(ERROR_BACKOFF_S):
                logger.warning("event failed, attempt %d: %r", attempts + 1, exc)
                await asyncio.sleep(ERROR_BACKOFF_S[attempts])
                attempts += 1
            else:
                logger.error("sending event to %s", kafka.DLQ_TOPIC, exc_info=exc)
                await _dead_letter(value, exc, producer)
                return


async def _report_stuck() -> None:
    """Expires by itself once no partition refreshes it (the back-off is at most 30 s)."""
    try:
        await get_redis().set(heartbeat.WORKER_STUCK_KEY, "1", ex=45)
    except redis_errors.RedisError:
        pass  # /health is degraded by Redis anyway


async def _consume_partition(consumer, producer, partition: TopicPartition) -> None:
    """One event at a time: a committed offset means every earlier event is done."""
    while True:
        try:
            records = await consumer.getmany(partition, timeout_ms=500, max_records=1)
            for record in records.get(partition, []):
                await process(record.value, producer)
                await consumer.commit({partition: record.offset + 1})
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # For example a commit refused during a rebalance: the event is redelivered.
            logger.warning("partition %d: %r", partition.partition, exc)
            await asyncio.sleep(1)


class PartitionTasks(ConsumerRebalanceListener):
    """One task per assigned partition, so partitions are worked off in parallel."""

    def __init__(self, consumer, producer) -> None:
        self.consumer = consumer
        self.producer = producer
        self.tasks: dict[TopicPartition, asyncio.Task] = {}

    async def stop(self) -> None:
        # Cancelling mid-event is safe: nothing is committed and every step repeats.
        tasks = list(self.tasks.values())
        self.tasks.clear()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def on_partitions_revoked(self, revoked) -> None:
        await self.stop()

    async def on_partitions_assigned(self, assigned) -> None:
        for partition in assigned:
            self.tasks[partition] = asyncio.create_task(
                _consume_partition(self.consumer, self.producer, partition)
            )
        logger.info("assigned partitions %s", sorted(p.partition for p in assigned))


async def _start() -> tuple:
    delay = 1
    while True:
        producer = consumer = None
        try:
            producer = await kafka.start_producer()
            consumer = kafka.make_consumer()
            await consumer.start()
            return consumer, producer
        except Exception as exc:
            logger.warning("Kafka not ready, retrying in %d s: %r", delay, exc)
            if consumer:
                await consumer.stop()
            if producer:
                await producer.stop()
            await asyncio.sleep(delay)
            delay = min(delay * 2, MAX_TRANSIENT_BACKOFF_S)


async def main() -> None:
    consumer, producer = await _start()
    partitions = PartitionTasks(consumer, producer)
    try:
        consumer.subscribe([kafka.ORDERS_TOPIC], listener=partitions)
        await asyncio.Event().wait()
    finally:
        await partitions.stop()
        await consumer.stop()
        await producer.stop()
        await close_redis()
        await get_engine().dispose()


if __name__ == "__main__":
    run_service(main)
