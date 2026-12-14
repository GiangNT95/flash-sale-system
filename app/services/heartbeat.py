"""Scheduler jobs and their intervals, so `/health` can see a job that stopped (spec §4)."""

import time

from app.core import redis as r

INTERVALS_S = {
    "warm-up": 10,
    "active-ids": 30,
    "known-users": 60,
    "orphan-sweep": 10,
    "give-back-sweep": 10,
    "reconcile": 30,
    "expiry": 30,
    "refund-sweep": 60,
    "alerts": 30,
    # ticks often, deletes once a day: the heartbeat lives only 10 minutes
    "outbox-cleanup": 60,
}
TTL_S = 600
STARTUP_GRACE_S = 120
WORKER_STUCK_KEY = "heartbeat:worker:stuck"


def key(job: str) -> str:
    return f"heartbeat:scheduler:{job}"


async def beat(job: str) -> None:
    await r.get_redis().set(key(job), int(time.time() * 1000), ex=TTL_S)


async def stale_jobs(uptime_s: float) -> list[str]:
    jobs = list(INTERVALS_S)
    values = await r.get_redis().mget([key(job) for job in jobs])
    now_ms = time.time() * 1000
    stale = []
    for job, value in zip(jobs, values):
        if value is None:
            if uptime_s > STARTUP_GRACE_S:  # Redis restarts empty
                stale.append(job)
        elif now_ms - int(value) > 3000 * INTERVALS_S[job]:
            stale.append(job)
    return stale
