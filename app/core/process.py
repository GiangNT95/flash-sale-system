"""Entry point shared by the long-running services: stop cleanly on SIGTERM."""

import asyncio
import signal
from collections.abc import Callable, Coroutine

from app.core.logs import configure_logging


def run_service(main: Callable[[], Coroutine]) -> None:
    """Runs `main` until it returns or the process is told to stop."""
    configure_logging()

    async def supervise() -> None:
        task = asyncio.create_task(main())
        loop = asyncio.get_running_loop()
        for signum in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(signum, task.cancel)
            except NotImplementedError:  # Windows: Ctrl+C still raises KeyboardInterrupt
                pass
        try:
            await task
        except asyncio.CancelledError:
            pass

    try:
        asyncio.run(supervise())
    except KeyboardInterrupt:
        pass
