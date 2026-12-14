"""Fire-and-forget tasks of one process, optionally at most once per interval."""

import asyncio
import logging
import time
from collections.abc import Coroutine

logger = logging.getLogger(__name__)

_tasks: set[asyncio.Task] = set()
_last_start: dict[str, float] = {}


def spawn(coroutine: Coroutine, name: str, min_interval_s: float = 0) -> None:
    now = time.monotonic()
    if min_interval_s and now - _last_start.get(name, float("-inf")) < min_interval_s:
        coroutine.close()
        return
    _last_start[name] = now
    task = asyncio.create_task(coroutine, name=name)
    _tasks.add(task)
    task.add_done_callback(_done)


def _done(task: asyncio.Task) -> None:
    _tasks.discard(task)
    if not task.cancelled() and task.exception() is not None:
        logger.warning("background task %s failed: %r", task.get_name(), task.exception())


async def drain() -> None:
    if _tasks:
        await asyncio.wait(_tasks, timeout=5)


def reset() -> None:
    _last_start.clear()
