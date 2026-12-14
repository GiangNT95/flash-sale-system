import os
import uuid
from datetime import datetime, timedelta, timezone

import httpx
import pytest

ADMIN_KEY = "test-admin-key"
os.environ["ADMIN_API_KEY"] = ADMIN_KEY
# Integration tests run only against a database and a Redis named for them: they create
# rows and FLUSHDB.
TEST_DATABASE_URL = os.environ.get("TEST_DATABASE_URL")
TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL")
if TEST_DATABASE_URL:
    os.environ["DATABASE_URL"] = TEST_DATABASE_URL
os.environ["REDIS_URL"] = TEST_REDIS_URL or "redis://127.0.0.1:1/0"
os.environ["CACHE_REDIS_URL"] = ""
os.environ["SYNC_WAIT_S"] = "0.05"
os.environ["DEMO_MODE"] = "true"

from app.core import background  # noqa: E402
from app.core import redis as r  # noqa: E402
from app.db.models import Inventory, Product, User  # noqa: E402
from app.db.session import get_engine, get_sessionmaker  # noqa: E402
from app.main import app  # noqa: E402
from app.services import catalog, stock_sync  # noqa: E402


@pytest.fixture
async def client():
    background.reset()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test/api/v1") as c:
        yield c
    # Each test has its own event loop, so it must not reuse pooled connections.
    await background.drain()
    await r.close_redis()
    await get_engine().dispose()
    get_engine.cache_clear()
    get_sessionmaker.cache_clear()


@pytest.fixture
async def db_client(client):
    if not (TEST_DATABASE_URL and TEST_REDIS_URL):
        pytest.skip("set TEST_DATABASE_URL (migrated) and TEST_REDIS_URL (will be flushed)")
    await r.get_redis().flushdb()
    yield client


class Shop:
    """Creates users and products, and loads Redis the way the scheduler would."""

    async def users(self, count: int) -> list[str]:
        ids = [uuid.uuid4() for _ in range(count)]
        async with get_sessionmaker()() as session, session.begin():
            session.add_all(User(id=i, email=f"{i}@test") for i in ids)
        await catalog.rebuild_known_users()
        return [str(i) for i in ids]

    async def product(
        self, quantity: int = 5, price: str = "10.00", starts_in: float = -60, load: bool = True
    ) -> str:
        product = Product(
            id=uuid.uuid4(),
            name="Ticket",
            price=price,
            sale_starts_at=datetime.now(timezone.utc) + timedelta(seconds=starts_in),
        )
        async with get_sessionmaker()() as session, session.begin():
            session.add(product)
            await session.flush()
            session.add(Inventory(product_id=product.id, quantity=quantity))
        await catalog.rebuild_active_ids()
        if load:
            await stock_sync.sync_products([product.id])
        return str(product.id)


@pytest.fixture
def shop(db_client) -> Shop:
    return Shop()
