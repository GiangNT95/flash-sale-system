"""Order status changes after placement: paid, failed with compensation, refunded (spec §8).

Each is guarded by the current status, so repeating one is harmless.
"""

import asyncio
import logging
import uuid

from redis.exceptions import RedisError
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import redis as r
from app.core.kafka import ORDERS_TOPIC
from app.db.models import Inventory, Order, OrderEvent, OrderStatus, Outbox, Payment
from app.db.session import get_sessionmaker

logger = logging.getLogger(__name__)


def _add_event(session: AsyncSession, order: Order, event_type: str, **extra: str) -> None:
    payload = {
        "type": event_type,
        "order_id": str(order.id),
        "user_id": str(order.user_id),
        "product_id": str(order.product_id),
        "unit_price": f"{order.unit_price:.2f}",
    } | extra
    session.add(OrderEvent(order_id=order.id, event_type=event_type, payload=payload))
    session.add(Outbox(topic=ORDERS_TOPIC, key=str(order.id), payload=payload))


async def _move(
    session: AsyncSession, order_id: uuid.UUID, expected: OrderStatus, **values: object
) -> Order | None:
    """The order, only if this call moved it out of `expected`."""
    return await session.scalar(
        update(Order)
        .where(Order.id == order_id, Order.status == expected)
        .values(**values)
        .returning(Order)
    )


async def _refund(session: AsyncSession, order_id: uuid.UUID) -> bool:
    """Refund the recorded charge of a failed order, in the caller's transaction."""
    refunded = await session.scalar(
        update(Payment)
        .where(Payment.order_id == order_id, Payment.status == "succeeded")
        .values(status="refunded", refunded_at=func.now())
        .returning(Payment.order_id)
    )
    if refunded is None:
        return False
    if order := await _move(session, order_id, OrderStatus.failed, status=OrderStatus.refunded):
        _add_event(session, order, "order.refunded")
    return True


async def drop_status_copy(order_id: uuid.UUID) -> None:
    """Writers delete the copy and never write it; a lost delete is bounded by its TTL."""
    for attempt in range(1, 4):
        try:
            await r.get_redis().delete(r.order_key(order_id))
            return
        except RedisError as exc:
            if attempt == 3:
                logger.warning("status copy of %s not deleted: %r", order_id, exc)
            else:
                await asyncio.sleep(0.1 * attempt)


async def give_back(order: Order) -> None:
    """Unit and buyer entry, once per order (the `released` set)."""
    pid = order.product_id
    released = await r.run_script(
        r.RELEASE_LUA,
        [r.stock_key(pid), r.buyers_key(pid), r.released_key(pid), r.reserving_key(pid)],
        [str(order.user_id), order.idempotency_key, "both", str(order.id)],
    )
    if released:
        logger.info(
            "gave back",
            extra={"event": "give_back", "order_id": str(order.id), "product_id": str(pid)},
        )


async def mark_paid(order_id: uuid.UUID) -> None:
    async with get_sessionmaker()() as session, session.begin():
        order = await _move(session, order_id, OrderStatus.pending, status=OrderStatus.paid)
        if order:
            _add_event(session, order, "order.paid")
            changed = True
        else:
            # It expired while the charge was running: the buyer gets the money back.
            status = await session.scalar(select(Order.status).where(Order.id == order_id))
            changed = status == OrderStatus.failed and await _refund(session, order_id)
    if changed:
        await drop_status_copy(order_id)
        result = "paid" if order else "refunded"
        logger.info(
            "payment result",
            extra={"event": "payment_result", "order_id": str(order_id), "result": result},
        )


async def refund_failed_order(order_id: uuid.UUID) -> None:
    async with get_sessionmaker()() as session, session.begin():
        refunded = await _refund(session, order_id)
    if refunded:
        await drop_status_copy(order_id)
        logger.info("refunded", extra={"event": "refunded", "order_id": str(order_id)})


async def mark_failed(order_id: uuid.UUID, reason: str) -> None:
    """The compensating transaction, then the Redis give-back."""
    async with get_sessionmaker()() as session, session.begin():
        order = await _move(
            session,
            order_id,
            OrderStatus.pending,
            status=OrderStatus.failed,
            failure_reason=reason,
        )
        if order:
            _add_event(session, order, "order.failed", failure_reason=reason)
            await session.flush()
            await session.execute(
                update(Inventory)
                .where(Inventory.product_id == order.product_id)
                .values(quantity=Inventory.quantity + 1)
            )
    if order:
        logger.info(
            "payment result",
            extra={
                "event": "payment_result",
                "order_id": str(order_id),
                "result": "failed",
                "reason": reason,
            },
        )
        await drop_status_copy(order_id)
        await give_back(order)


async def finish_failed(order: Order) -> None:
    """Redelivery of an order that already failed: redo what a crash may have skipped."""
    await give_back(order)
    async with get_sessionmaker()() as session, session.begin():
        refunded = await _refund(session, order.id)
    await drop_status_copy(order.id)
    if refunded:
        logger.info("order %s refunded", order.id)
