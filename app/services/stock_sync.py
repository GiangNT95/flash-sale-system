"""The only code that writes stock counters absolutely (spec §8, Stock Sync)."""

import asyncio
import logging
import uuid
from datetime import datetime, timedelta

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.core import redis as r
from app.db.models import Inventory, Order, OrderEvent, OrderStatus, Product
from app.db.session import get_engine, get_sessionmaker
from app.services import catalog

logger = logging.getLogger(__name__)

BATCH_SIZE = 20
PAUSE_TTL_MS = 10_000
LOCK_TTL_MS = 30_000
RELEASED_WINDOW = timedelta(hours=24)
WARM_UP_AHEAD = timedelta(minutes=5)


def gate_value(is_active: bool, sale_starts_at: datetime) -> int:
    return int(sale_starts_at.timestamp() * 1000) if is_active else -1


async def _rebuild(session: AsyncSession, product_id: uuid.UUID) -> bool:
    row = (
        await session.execute(
            select(Inventory.quantity, Product.price, Product.is_active, Product.sale_starts_at)
            .join(Product, Product.id == Inventory.product_id)
            .where(Product.id == product_id)
        )
    ).one_or_none()
    if row is None:
        return False
    buyers = (
        await session.execute(
            select(Order.user_id, Order.idempotency_key).where(
                Order.product_id == product_id,
                Order.status.in_([OrderStatus.pending, OrderStatus.paid]),
            )
        )
    ).all()
    released = (
        await session.scalars(
            select(OrderEvent.order_id)
            .join(Order, Order.id == OrderEvent.order_id)
            .where(
                OrderEvent.event_type == "order.failed",
                OrderEvent.created_at > func.now() - RELEASED_WINDOW,
                Order.product_id == product_id,
            )
        )
    ).all()
    args: list[object] = [
        row.quantity,
        gate_value(row.is_active, row.sale_starts_at),
        f"{row.price:.2f}",
        len(buyers),
    ]
    for user_id, key in buyers:
        args += [str(user_id), key]
    args += [str(order_id) for order_id in released]
    keys = [
        r.pause_key(product_id),
        r.stock_key(product_id),
        r.sale_key(product_id),
        r.price_key(product_id),
        r.buyers_key(product_id),
        r.released_key(product_id),
        r.reserving_key(product_id),
    ]
    written = bool(await r.run_script(r.REBUILD_LUA, keys, args))
    if written:
        logger.info(
            "synced product %s: stock=%d buyers=%d", product_id, row.quantity, len(buyers)
        )
    else:
        logger.warning("sync of %s overran its pause; nothing written", product_id)
    return written


async def sync_products(product_ids: list[uuid.UUID]) -> None:
    """Pause, wait out every DB step in flight, rebuild from one snapshot."""
    for start in range(0, len(product_ids), BATCH_SIZE):
        batch = product_ids[start : start + BATCH_SIZE]
        async with r.redis_lock(r.LOCK_STOCK_SYNC, LOCK_TTL_MS) as acquired:
            if not acquired:
                return  # another sync or an admin write; the next warm-up or reload retries
            async with r.get_redis().pipeline(transaction=False) as pipe:
                for pid in batch:
                    pipe.set(r.pause_key(pid), "1", px=PAUSE_TTL_MS)
                await pipe.execute()
            await asyncio.sleep(get_settings().sync_wait_s)
            async with get_engine().connect() as connection:
                await connection.execution_options(isolation_level="REPEATABLE READ")
                async with AsyncSession(bind=connection) as session, session.begin():
                    await session.execute(text("SET TRANSACTION READ ONLY"))
                    for pid in batch:
                        await _rebuild(session, pid)


async def _on_sale_soon() -> list[uuid.UUID]:
    """Active products on sale or starting within 5 minutes."""
    async with get_sessionmaker()() as session:
        ids = (
            await session.scalars(
                select(Product.id).where(
                    Product.is_active, Product.sale_starts_at <= func.now() + WARM_UP_AHEAD
                )
            )
        ).all()
    return list(ids)


async def _without_stock(ids: list[uuid.UUID]) -> list[uuid.UUID]:
    """Those with a counter, gate or gate price missing."""
    if not ids:
        return []
    async with r.get_redis().pipeline(transaction=False) as pipe:
        for pid in ids:
            pipe.exists(r.stock_key(pid), r.sale_key(pid), r.price_key(pid))
        counts = await pipe.execute()
    return [pid for pid, count in zip(ids, counts) if count < 3]


async def find_unloaded() -> list[uuid.UUID]:
    return await _without_stock(await _on_sale_soon())


async def sync_unloaded() -> None:
    if missing := await find_unloaded():
        await sync_products(missing)


async def warm_up() -> None:
    await catalog.rebuild_missing_id_sets()
    soon = await _on_sale_soon()
    missing = await _without_stock(soon)
    # The entry is kept warm on its own: it can expire while the stock stays loaded.
    for pid in {*missing, *await catalog.entries_to_refill(soon)}:
        await catalog.rebuild_entry(pid)
    if missing:
        await sync_products(missing)
