"""Background jobs, one task each. A second instance would be harmless (locks, row guards)."""

import asyncio
import logging
from collections.abc import Awaitable, Callable

from app.core.process import run_service
from app.core.redis import close_redis
from app.db.session import get_engine
from app.services import catalog, heartbeat, stock_sync, sweeps

logger = logging.getLogger("scheduler")

JOBS: dict[str, Callable[[], Awaitable[None]]] = {
    "warm-up": stock_sync.warm_up,
    "active-ids": catalog.rebuild_active_ids,
    "known-users": catalog.rebuild_known_users,
    "orphan-sweep": sweeps.sweep_lost_reservations,
    "give-back-sweep": sweeps.sweep_give_backs,
    "reconcile": sweeps.reconcile,
    "expiry": sweeps.expire_pending_orders,
    "refund-sweep": sweeps.sweep_refunds,
    "alerts": sweeps.alert_stuck_orders,
    "outbox-cleanup": sweeps.cleanup_outbox,
}


async def _every(name: str, job: Callable[[], Awaitable[None]]) -> None:
    while True:
        try:
            await job()
        except Exception:
            logger.exception("job %s failed", name)
        try:
            await heartbeat.beat(name)
        except Exception as exc:
            logger.warning("no heartbeat for %s: %r", name, exc)
        await asyncio.sleep(heartbeat.INTERVALS_S[name])


async def main() -> None:
    tasks = [asyncio.create_task(_every(name, job)) for name, job in JOBS.items()]
    logger.info("scheduler started: %s", ", ".join(JOBS))
    try:
        await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await close_redis()
        await get_engine().dispose()


if __name__ == "__main__":
    run_service(main)
