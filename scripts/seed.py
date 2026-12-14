"""Demo user, 1,000 load-test users and 3 sample products. Safe to run repeatedly.

Existing rows are left as they are, so a second run does not move the upcoming sale.
"""

import asyncio
import sys
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from redis.exceptions import RedisError  # noqa: E402
from sqlalchemy.dialects.postgresql import insert  # noqa: E402

from app.core import redis as r  # noqa: E402

from app.core.ids import DEMO_USER_ID, LOADTEST_USERS, NAMESPACE, loadtest_user_id  # noqa: E402
from app.db.models import Inventory, Product, User  # noqa: E402
from app.db.session import get_engine, get_sessionmaker  # noqa: E402

# name, price, units, minutes from now until the sale starts
PRODUCTS = [
    ("race-demo", "Concert ticket — Front row (1 left)", "3000000.00", 1, 0),
    ("load-test", "Concert ticket — Zone A", "1500000.00", 100, 0),
    ("upcoming", "Concert ticket — Zone B", "900000.00", 100, 10),
]


def product_id(slug: str) -> uuid.UUID:
    return uuid.uuid5(NAMESPACE, f"product-{slug}")


async def seed() -> None:
    now = datetime.now(timezone.utc)
    users = [{"id": DEMO_USER_ID, "email": "demo@example.com"}] + [
        {"id": loadtest_user_id(i), "email": f"loadtest-{i}@example.com"}
        for i in range(LOADTEST_USERS)
    ]
    async with get_sessionmaker()() as session, session.begin():
        await session.execute(insert(User).on_conflict_do_nothing(), users)
        for slug, name, price, quantity, delay_min in PRODUCTS:
            pid = product_id(slug)
            await session.execute(
                insert(Product)
                .values(
                    id=pid,
                    name=name,
                    price=Decimal(price),
                    sale_starts_at=now + timedelta(minutes=delay_min),
                )
                .on_conflict_do_nothing()
            )
            await session.execute(
                insert(Inventory)
                .values(product_id=pid, quantity=quantity)
                .on_conflict_do_nothing()
            )
    # Show the new rows at once. A missing set is left to the scheduler, which builds it whole.
    try:
        ids = [str(user["id"]) for user in users]
        await r.run_script(r.SADD_IF_EXISTS_LUA, [r.USERS_KNOWN], ids)
        await r.run_script(
            r.SADD_IF_EXISTS_LUA, [r.ACTIVE_IDS], [str(product_id(p[0])) for p in PRODUCTS]
        )
    except RedisError as exc:
        print(f"Redis not updated ({exc}); the scheduler catches up within a minute")
    await r.close_redis()
    await get_engine().dispose()

    print(f"demo user: {DEMO_USER_ID}")
    print(f"load-test users: {LOADTEST_USERS}")
    for slug, name, *_ in PRODUCTS:
        print(f"product {slug}: {product_id(slug)}")


if __name__ == "__main__":
    asyncio.run(seed())
