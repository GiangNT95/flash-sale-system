"""After a load test: no oversell, one active order per user, all final, Redis = DB.

    docker compose exec api python scripts/verify_sale.py <product_id> <units>
"""

import asyncio
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sqlalchemy import func, select  # noqa: E402

from app.core import redis as r  # noqa: E402
from app.db.models import Inventory, Order, OrderStatus  # noqa: E402
from app.db.session import get_engine, get_sessionmaker  # noqa: E402

ACTIVE = [OrderStatus.pending, OrderStatus.paid]
FINAL_WITHIN_S = 30


async def by_status(product: uuid.UUID) -> dict[OrderStatus, int]:
    async with get_sessionmaker()() as session:
        rows = await session.execute(
            select(Order.status, func.count())
            .where(Order.product_id == product)
            .group_by(Order.status)
        )
        return dict(rows.all())


async def main(product: uuid.UUID, units: int) -> int:
    for _ in range(FINAL_WITHIN_S):
        counts = await by_status(product)
        if not counts.get(OrderStatus.pending):
            break
        await asyncio.sleep(1)
    active = sum(counts.get(s, 0) for s in ACTIVE)
    async with get_sessionmaker()() as session:
        quantity = await session.scalar(
            select(Inventory.quantity).where(Inventory.product_id == product)
        )
        doubles = (
            await session.execute(
                select(Order.user_id)
                .where(Order.product_id == product, Order.status.in_(ACTIVE))
                .group_by(Order.user_id)
                .having(func.count() > 1)
            )
        ).all()
    redis = r.get_redis()
    stock = await redis.get(r.stock_key(product))
    checks = {
        "no oversell": active <= units and quantity == units - active,
        "one active order per user": not doubles,
        f"every order final within {FINAL_WITHIN_S} s": not counts.get(OrderStatus.pending),
        "Redis counter = DB quantity": stock is not None and int(stock) == quantity,
        "buyer entries = active orders": await redis.hlen(r.buyers_key(product)) == active,
        "no reservation left": await redis.zcard(r.reserving_key(product)) == 0,
    }
    print("orders:", {status.value: n for status, n in counts.items()})
    print(f"units={units} db_quantity={quantity} redis_stock={stock}")
    for name, ok in checks.items():
        print(("PASS " if ok else "FAIL ") + name)
    await r.close_redis()
    await get_engine().dispose()
    return 0 if all(checks.values()) else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main(uuid.UUID(sys.argv[1]), int(sys.argv[2]))))
