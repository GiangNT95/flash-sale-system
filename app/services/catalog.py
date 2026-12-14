"""Catalog cache (stale-while-revalidate, single-flight) and the two id sets (spec §4, §9)."""

import asyncio
import json
import logging
import random
import time
import uuid
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from redis.exceptions import RedisError
from sqlalchemy import select

from app.core import background
from app.core import redis as r
from app.db.models import Product, User
from app.db.session import get_sessionmaker

logger = logging.getLogger(__name__)

SOFT_TTL_S = 60
SOFT_TTL_JITTER_S = 10
HARD_TTL_S = 600


@dataclass(frozen=True)
class ProductInfo:
    """What the cache holds: metadata only, never stock."""

    id: uuid.UUID
    name: str
    description: str | None
    price: Decimal
    sale_starts_at: datetime
    is_active: bool

    @classmethod
    def from_row(cls, row: Product) -> "ProductInfo":
        return cls(
            row.id, row.name, row.description, row.price, row.sale_starts_at, row.is_active
        )

    def dump(self) -> str:
        return json.dumps(
            {
                "id": str(self.id),
                "name": self.name,
                "description": self.description,
                "price": str(self.price),
                "sale_starts_at": self.sale_starts_at.isoformat(),
                "is_active": self.is_active,
                "fresh_until": time.time()
                + SOFT_TTL_S
                + random.uniform(-SOFT_TTL_JITTER_S, SOFT_TTL_JITTER_S),
            }
        )

    @classmethod
    def load(cls, raw: str) -> tuple["ProductInfo", bool]:
        data = json.loads(raw)
        info = cls(
            uuid.UUID(data["id"]),
            data["name"],
            data["description"],
            Decimal(data["price"]),
            datetime.fromisoformat(data["sale_starts_at"]),
            data["is_active"],
        )
        return info, time.time() < data["fresh_until"]


async def read_product(product_id: uuid.UUID) -> ProductInfo | None:
    async with get_sessionmaker()() as session:
        row = await session.get(Product, product_id)
        return ProductInfo.from_row(row) if row else None


async def rebuild_entry(product_id: uuid.UUID) -> ProductInfo | None:
    info = await read_product(product_id)
    if info is not None:
        await r.get_cache_redis().set(r.cache_key(product_id), info.dump(), ex=HARD_TTL_S)
    return info


async def _refresh(product_id: uuid.UUID) -> None:
    lock = r.cache_lock_key(product_id)
    async with r.redis_lock(lock, 3000, client=r.get_cache_redis()) as acquired:
        if acquired:
            await rebuild_entry(product_id)


async def _load_missing(product_id: uuid.UUID) -> ProductInfo | None:
    cache = r.get_cache_redis()
    for _ in range(3):
        lock = r.cache_lock_key(product_id)
        async with r.redis_lock(lock, 3000, client=cache) as acquired:
            if acquired:
                # Another request may have filled it between our miss and the lock.
                raw = await cache.get(r.cache_key(product_id))
                return ProductInfo.load(raw)[0] if raw else await rebuild_entry(product_id)
        await asyncio.sleep(0.05)
        if raw := await cache.get(r.cache_key(product_id)):
            return ProductInfo.load(raw)[0]
    return await read_product(product_id)


async def get_products(product_ids: list[uuid.UUID]) -> list[ProductInfo]:
    """Through the cache; unknown ids are left out. Raises RedisError if the cache is down."""
    if not product_ids:
        return []
    raws = await r.get_cache_redis().mget([r.cache_key(pid) for pid in product_ids])
    found: list[ProductInfo] = []
    missing: list[uuid.UUID] = []
    for pid, raw in zip(product_ids, raws):
        if raw is None:
            missing.append(pid)
            continue
        info, fresh = ProductInfo.load(raw)
        found.append(info)
        if not fresh:
            background.spawn(_refresh(pid), f"refresh:{pid}", min_interval_s=1)
    loaded = await asyncio.gather(*(_load_missing(pid) for pid in missing))
    return found + [info for info in loaded if info is not None]


async def get_product(product_id: uuid.UUID) -> ProductInfo | None:
    products = await get_products([product_id])
    return products[0] if products else None


async def invalidate(product_id: uuid.UUID) -> None:
    await r.get_cache_redis().delete(r.cache_key(product_id))


# --- users:known and catalog:active_ids ---


async def _replace_set(key: str, members: list[str]) -> None:
    """Build under a temporary key, then RENAME: the set is never seen empty."""
    redis = r.get_redis()
    temporary = f"{key}:tmp:{uuid.uuid4().hex}"
    members = [r.SET_SENTINEL, *members]
    for start in range(0, len(members), 1000):
        await redis.sadd(temporary, *members[start : start + 1000])
    await redis.rename(temporary, key)


async def rebuild_active_ids() -> None:
    async with get_sessionmaker()() as session:
        ids = await session.scalars(select(Product.id).where(Product.is_active))
        await _replace_set(r.ACTIVE_IDS, [str(i) for i in ids])


async def rebuild_known_users() -> None:
    async with get_sessionmaker()() as session:
        ids = await session.scalars(select(User.id))
        await _replace_set(r.USERS_KNOWN, [str(i) for i in ids])


async def rebuild_missing_id_sets() -> None:
    async with r.redis_lock(r.LOCK_CACHE_IDS, 10_000) as acquired:
        if not acquired:
            return
        if not await r.get_redis().exists(r.USERS_KNOWN):
            await rebuild_known_users()
        if not await r.get_redis().exists(r.ACTIVE_IDS):
            await rebuild_active_ids()


async def set_product_active(product_id: uuid.UUID, active: bool) -> None:
    """An admin write shows at once, without waiting for the 30 s rebuild."""
    if active:
        await r.run_script(r.SADD_IF_EXISTS_LUA, [r.ACTIVE_IDS], [str(product_id)])
    else:
        await r.get_redis().srem(r.ACTIVE_IDS, str(product_id))


async def try_after_commit(action, what: str) -> None:
    """For Redis steps the scheduler repairs on its own if they are lost."""
    try:
        await action
    except RedisError as exc:
        logger.warning("%s failed: %r", what, exc)
