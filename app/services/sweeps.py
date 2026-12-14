"""The scheduler's repair jobs (spec §4, §9). All are safe to repeat."""

import asyncio
import logging
import time
import uuid
from datetime import timedelta

from sqlalchemy import Text, and_, cast, delete, func, or_, select

from app.config import get_settings
from app.core import redis as r
from app.db.models import Inventory, Order, OrderEvent, OrderStatus, Outbox, Payment, Product
from app.db.session import get_sessionmaker
from app.services import settlement, stock_sync

logger = logging.getLogger(__name__)

ORPHAN_AGE_MS = 15_000
GIVE_BACK_WINDOW = timedelta(minutes=10)
REFUND_WINDOW = timedelta(hours=24)
STUCK_STARTED = timedelta(minutes=2)
STUCK_UNSTARTED = timedelta(minutes=5)
OUTBOX_KEEP = timedelta(days=7)
OUTBOX_DELETE_BATCH = 5000
DRIFT_RECHECK_S = 2.0
DRIFT_ALERT_S = 600


async def _product_ids() -> list[uuid.UUID]:
    async with get_sessionmaker()() as session:
        return list(await session.scalars(select(Product.id)))


# --- lost reservations ---


async def sweep_lost_reservations() -> None:
    """A reservation with no order after 15 s belongs to a request that died."""
    ids = await _product_ids()
    now = await r.redis_now()
    cutoff = int(now.timestamp() * 1000) - ORPHAN_AGE_MS
    async with r.get_redis().pipeline(transaction=False) as pipe:
        for pid in ids:
            pipe.zrangebyscore(r.reserving_key(pid), "-inf", cutoff, withscores=True)
        found = await pipe.execute()
    for pid, entries in zip(ids, found):
        for user_id, score in entries:
            await _settle_reservation(pid, user_id, int(score))


async def _settle_reservation(pid: uuid.UUID, user_id: str, seen_ms: int) -> None:
    key = await r.get_redis().hget(r.buyers_key(pid), user_id) or ""
    async with get_sessionmaker()() as session:
        order_id = await session.scalar(
            select(Order.id).where(
                Order.user_id == uuid.UUID(user_id),
                Order.idempotency_key == key,
                Order.product_id == pid,
            )
        )
    if order_id:
        await r.get_redis().zrem(r.reserving_key(pid), user_id)  # only the record was left
        return
    freed = await r.run_script(
        r.FREE_ORPHAN_LUA,
        [r.stock_key(pid), r.buyers_key(pid), r.reserving_key(pid)],
        [user_id, key, seen_ms],
    )
    if freed:
        logger.warning(
            "freed a lost reservation",
            extra={"event": "orphan_freed", "user_id": user_id, "product_id": str(pid)},
        )


# --- lost give-backs ---


async def sweep_give_backs() -> None:
    """The `released` set makes a repeat harmless: only a lost give-back does anything."""
    async with get_sessionmaker()() as session:
        orders = (
            await session.scalars(
                select(Order)
                .join(OrderEvent, OrderEvent.order_id == Order.id)
                .where(
                    OrderEvent.event_type == "order.failed",
                    OrderEvent.created_at > func.now() - GIVE_BACK_WINDOW,
                )
            )
        ).all()
    for order in orders:
        await settlement.give_back(order)


# --- expiry, refunds ---


def _created_event():
    return and_(
        Outbox.key == cast(Order.id, Text), Outbox.payload["type"].astext == "order.created"
    )


async def expire_pending_orders() -> None:
    """The clock starts at the payment start, so time waiting in Kafka never counts."""
    settings = get_settings()
    timeout = timedelta(seconds=settings.order_pending_timeout_s)
    queue_timeout = timedelta(seconds=settings.order_queue_timeout_s)
    async with get_sessionmaker()() as session:
        ids = (
            await session.scalars(
                select(Order.id)
                .outerjoin(Outbox, _created_event())
                .where(
                    Order.status == OrderStatus.pending,
                    or_(
                        Order.payment_started_at < func.now() - timeout,
                        Outbox.failed_at < func.now() - timeout,
                        and_(
                            Order.payment_started_at.is_(None),
                            Outbox.published_at < func.now() - queue_timeout,
                        ),
                    ),
                )
            )
        ).all()
    for order_id in set(ids):
        logger.warning("expiring order", extra={"event": "expired", "order_id": str(order_id)})
        await settlement.mark_failed(order_id, "expired")


async def sweep_refunds() -> None:
    """A charge whose order is failed and that no redelivery will fix."""
    async with get_sessionmaker()() as session:
        ids = (
            await session.scalars(
                select(Payment.order_id)
                .join(Order, Order.id == Payment.order_id)
                .where(
                    Payment.status == "succeeded",
                    Order.status == OrderStatus.failed,
                    Payment.created_at > func.now() - REFUND_WINDOW,
                )
            )
        ).all()
    for order_id in ids:
        await settlement.refund_failed_order(order_id)


# --- alerts and cleanup ---


async def count_stuck_orders() -> int:
    async with get_sessionmaker()() as session:
        return await session.scalar(
            select(func.count(func.distinct(Order.id)))
            .select_from(Order)
            .outerjoin(Outbox, _created_event())
            .where(
                Order.status == OrderStatus.pending,
                or_(
                    Order.payment_started_at < func.now() - STUCK_STARTED,
                    and_(
                        Order.payment_started_at.is_(None),
                        Outbox.published_at < func.now() - STUCK_UNSTARTED,
                    ),
                ),
            )
        )


async def alert_stuck_orders() -> None:
    if stuck := await count_stuck_orders():
        logger.error(
            "payment backlog or stuck orders",
            extra={"event": "alert_stuck_orders", "orders": stuck},
        )


_last_cleanup = float("-inf")


async def cleanup_outbox() -> None:
    """Once a day, in batches: published rows older than Kafka's retention."""
    global _last_cleanup
    if time.monotonic() - _last_cleanup < 86_400:
        return
    deleted = 0
    while True:
        async with get_sessionmaker()() as session, session.begin():
            batch = (
                select(Outbox.id)
                .where(Outbox.published_at < func.now() - OUTBOX_KEEP)
                .limit(OUTBOX_DELETE_BATCH)
            )
            result = await session.execute(delete(Outbox).where(Outbox.id.in_(batch)))
        deleted += result.rowcount
        if result.rowcount < OUTBOX_DELETE_BATCH:
            break
    _last_cleanup = time.monotonic()
    logger.info("outbox cleanup", extra={"event": "outbox_cleanup", "rows": deleted})


# --- reconciliation ---


async def _snapshot(ids: list[uuid.UUID]) -> dict[uuid.UUID, tuple[int, int, int, int, int]]:
    """Per loaded product: counter, DB quantity, buyers, active orders, reservations in flight."""
    async with r.get_redis().pipeline(transaction=False) as pipe:
        for pid in ids:
            pipe.get(r.stock_key(pid))
            pipe.hlen(r.buyers_key(pid))
            pipe.zcard(r.reserving_key(pid))
        values = await pipe.execute()
    async with get_sessionmaker()() as session:
        quantities = dict(
            (await session.execute(select(Inventory.product_id, Inventory.quantity))).all()
        )
        active = dict(
            (
                await session.execute(
                    select(Order.product_id, func.count())
                    .where(Order.status.in_([OrderStatus.pending, OrderStatus.paid]))
                    .group_by(Order.product_id)
                )
            ).all()
        )
    found = {}
    for index, pid in enumerate(ids):
        stock, buyers, reserving = values[3 * index : 3 * index + 3]
        if stock is not None and pid in quantities:
            found[pid] = (int(stock), quantities[pid], buyers, active.get(pid, 0), reserving)
    return found


def _drift(row: tuple[int, int, int, int, int]) -> tuple[int, int]:
    stock, quantity, buyers, orders, _ = row
    return stock - quantity, buyers - orders


_drifting_since: dict[uuid.UUID, float] = {}


async def reconcile() -> None:
    """Repairs only a stable drift. A busy product is never forced into a pausing sync."""
    ids = await _product_ids()
    first = {pid: row for pid, row in (await _snapshot(ids)).items() if _drift(row) != (0, 0)}
    for pid in list(_drifting_since):
        if pid not in first:
            del _drifting_since[pid]
    if not first:
        return
    await asyncio.sleep(DRIFT_RECHECK_S)
    second = await _snapshot(list(first))
    repair = []
    for pid, before in first.items():
        after = second.get(pid)
        if after is None or _drift(after) == (0, 0):
            _drifting_since.pop(pid, None)
        elif after == before and after[4] == 0:
            stock_drift, buyer_drift = _drift(after)
            logger.warning(
                "repairing drift",
                extra={
                    "event": "sync_repair",
                    "product_id": str(pid),
                    "stock_drift": stock_drift,
                    "buyer_drift": buyer_drift,
                },
            )
            repair.append(pid)
        elif time.monotonic() - _drifting_since.setdefault(pid, time.monotonic()) > DRIFT_ALERT_S:
            logger.error(
                "drift unresolved for 10 minutes",
                extra={"event": "alert_drift", "product_id": str(pid)},
            )
    if repair:
        await stock_sync.sync_products(repair)
