"""Publishes outbox rows to Kafka (spec §4, §9). One instance only."""

import asyncio
import logging
from dataclasses import dataclass

from aiokafka.errors import MessageSizeTooLargeError, RecordListTooLargeError, RecordTooLargeError
from sqlalchemy import func, select, update

from app.core import kafka
from app.core.process import run_service
from app.db.models import Outbox
from app.db.session import get_engine, get_sessionmaker

logger = logging.getLogger("outbox-relay")

BATCH_SIZE = 500
IDLE_SLEEP_S = 0.1
MAX_BACKOFF_S = 30
LAG_LOG_EVERY_S = 10

# Errors that are the fault of one message. Anything else is the system's: nothing is marked.
MESSAGE_ERRORS = (
    MessageSizeTooLargeError,
    RecordTooLargeError,
    RecordListTooLargeError,
    TypeError,
    ValueError,
)


@dataclass
class Batch:
    size: int = 0
    published: int = 0
    failed: int = 0


class SystemicFailure(Exception):
    """Every row failed alike: the cause is not the rows."""


async def publish_batch(producer) -> Batch:
    """One transaction: lock, send all, await all, mark. A raised error rolls everything back."""
    async with get_sessionmaker()() as session, session.begin():
        rows = (
            await session.scalars(
                select(Outbox)
                .where(Outbox.published_at.is_(None), Outbox.failed_at.is_(None))
                .order_by(Outbox.id)
                .limit(BATCH_SIZE)
                .with_for_update(skip_locked=True)
            )
        ).all()
        if not rows:
            return Batch()

        sent: list[tuple[Outbox, asyncio.Future]] = []
        bad: list[tuple[Outbox, BaseException]] = []
        for row in rows:
            try:
                future = await producer.send(
                    row.topic, value=kafka.encode(row.payload), key=row.key.encode()
                )
            except MESSAGE_ERRORS as exc:
                bad.append((row, exc))
            else:
                sent.append((row, future))

        results = await asyncio.gather(*(f for _, f in sent), return_exceptions=True)
        published: list[int] = []
        for (row, _), result in zip(sent, results):
            if isinstance(result, MESSAGE_ERRORS):
                bad.append((row, result))
            elif isinstance(result, BaseException):
                raise result
            else:
                published.append(row.id)

        if len(rows) > 1 and len(bad) == len(rows) and len({repr(e) for _, e in bad}) == 1:
            raise SystemicFailure(repr(bad[0][1]))

        for row, error in bad:
            logger.error("outbox row %d can never be sent: %r", row.id, error)
            row.failed_at = func.now()
            row.last_error = repr(error)[:2000]
        if published:
            await session.execute(
                update(Outbox).where(Outbox.id.in_(published)).values(published_at=func.now())
            )
    return Batch(len(rows), len(published), len(bad))


async def log_lag() -> None:
    while True:
        try:
            async with get_sessionmaker()() as session:
                lag = await session.scalar(
                    select(func.extract("epoch", func.now() - func.min(Outbox.created_at))).where(
                        Outbox.published_at.is_(None), Outbox.failed_at.is_(None)
                    )
                )
                failed = await session.scalar(
                    select(func.count()).select_from(Outbox).where(Outbox.failed_at.is_not(None))
                )
            logger.info(
                "outbox lag",
                extra={
                    "event": "outbox_lag",
                    "lag_s": round(float(lag or 0), 1),
                    "failed_rows": failed,
                },
            )
        except Exception as exc:
            logger.warning("could not read the outbox lag: %r", exc)
        await asyncio.sleep(LAG_LOG_EVERY_S)


async def main() -> None:
    lag_task = asyncio.create_task(log_lag())
    producer = None
    backoff = 1
    try:
        while True:
            try:
                if producer is None:
                    producer = await kafka.start_producer()
                batch = await publish_batch(producer)
                backoff = 1
                if batch.published:
                    logger.info(
                        "published", extra={"event": "published", "rows": batch.published}
                    )
                if batch.size < BATCH_SIZE:
                    await asyncio.sleep(IDLE_SLEEP_S)
            except Exception as exc:
                level = logging.WARNING if kafka.is_retriable(exc) else logging.ERROR
                logger.log(level, "batch not published, retrying in %d s: %r", backoff, exc)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, MAX_BACKOFF_S)
    finally:
        lag_task.cancel()
        if producer is not None:
            await producer.stop()
        await get_engine().dispose()


if __name__ == "__main__":
    run_service(main)
