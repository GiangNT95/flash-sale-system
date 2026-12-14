"""`ok` or `degraded`, always 200, so Docker restarts only an API that does not answer."""

import asyncio
import logging
import time
from collections.abc import Awaitable

from fastapi import APIRouter
from sqlalchemy import func, select

from app.core import redis as r
from app.db.models import Outbox
from app.db.session import get_sessionmaker
from app.services import heartbeat, sweeps

logger = logging.getLogger(__name__)
router = APIRouter(tags=["health"])

STARTED = time.monotonic()
MAX_OUTBOX_LAG_S = 60
MAX_REDIS_MEMORY = 0.70


async def _database() -> dict:
    async with get_sessionmaker()() as session:
        lag = await session.scalar(
            select(func.extract("epoch", func.now() - func.min(Outbox.created_at))).where(
                Outbox.published_at.is_(None), Outbox.failed_at.is_(None)
            )
        )
        failed = await session.scalar(
            select(func.count()).select_from(Outbox).where(Outbox.failed_at.is_not(None))
        )
    return {
        "outbox_lag_s": round(float(lag or 0), 1),
        "outbox_failed_rows": failed,
        "stuck_orders": await sweeps.count_stuck_orders(),
    }


async def _redis() -> dict:
    info = await r.get_redis().info("memory")
    limit = info.get("maxmemory") or 0
    return {
        "redis_memory_used": round(info["used_memory"] / limit, 3) if limit else 0.0,
        "stale_jobs": await heartbeat.stale_jobs(time.monotonic() - STARTED),
        "worker_stuck": bool(await r.get_redis().exists(heartbeat.WORKER_STUCK_KEY)),
    }


async def _checked(name: str, check: Awaitable[dict]) -> dict | None:
    try:
        return await asyncio.wait_for(check, timeout=2)
    except Exception as exc:
        logger.warning("health check %s failed: %r", name, exc)
        return None


@router.get("/health")
async def health() -> dict[str, object]:
    database, redis = await asyncio.gather(
        _checked("database", _database()), _checked("redis", _redis())
    )
    problems = []
    if database is None:
        problems.append("database")
    else:
        if database["outbox_lag_s"] > MAX_OUTBOX_LAG_S:
            problems.append("outbox_lag")
        if database["outbox_failed_rows"]:
            problems.append("outbox_failed_rows")
        if database["stuck_orders"]:
            problems.append("stuck_orders")
    if redis is None:
        problems.append("redis")
    else:
        if redis["redis_memory_used"] > MAX_REDIS_MEMORY:
            problems.append("redis_memory")
        if redis["stale_jobs"]:
            problems.append("scheduler")
        if redis["worker_stuck"]:
            problems.append("payment_worker")
    return {
        "status": "degraded" if problems else "ok",
        "problems": problems,
        "database": database is not None,
        "redis": redis is not None,
    } | (database or {}) | (redis or {})
