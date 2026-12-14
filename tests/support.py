"""Shared tools for the spec §11 scenarios."""

import asyncio
import contextvars
from contextlib import asynccontextmanager
from urllib.parse import urlsplit, urlunsplit

from sqlalchemy import event, text

from app.config import get_settings
from app.core import redis as r
from app.db.session import get_engine, get_sessionmaker


async def clean_database() -> None:
    """Jobs such as the warm-up and the relay work on every row, so start from none."""
    async with get_sessionmaker()() as session, session.begin():
        await session.execute(
            text(
                "TRUNCATE payments, outbox, order_events, orders, inventory, products, users "
                "CASCADE"
            )
        )


async def execute(statement) -> None:
    async with get_sessionmaker()() as session, session.begin():
        await session.execute(statement)


async def gather_limited(limit: int, coroutines) -> list:
    semaphore = asyncio.Semaphore(limit)

    async def run(coroutine):
        async with semaphore:
            return await coroutine

    return await asyncio.gather(*(run(c) for c in coroutines))


_queries: contextvars.ContextVar[list | None] = contextvars.ContextVar("queries", default=None)


class QueriesPerRequest:
    """Counts SQL statements per task, so concurrent winners and losers are told apart."""

    def __enter__(self):
        event.listen(get_engine().sync_engine, "before_cursor_execute", self._on)
        return self

    def __exit__(self, *_):
        event.remove(get_engine().sync_engine, "before_cursor_execute", self._on)

    def _on(self, *_):
        if (bucket := _queries.get()) is not None:
            bucket.append(1)

    async def measure(self, coroutine) -> tuple:
        bucket: list = []
        token = _queries.set(bucket)
        try:
            return await coroutine, len(bucket)
        finally:
            _queries.reset(token)


class TcpProxy:
    """Stands between the app and a server, so the server can go "down" for this test only."""

    def __init__(self, url: str, default_port: int) -> None:
        self.url = urlsplit(url)
        self.target = (self.url.hostname, self.url.port or default_port)
        self.up = True
        self.writers: set[asyncio.StreamWriter] = set()

    async def __aenter__(self):
        self.server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *_):
        self.cut()
        self.server.close()

    @property
    def proxied_url(self) -> str:
        credentials = self.url.netloc.rpartition("@")[0]
        netloc = f"{credentials}@" if credentials else ""
        return urlunsplit(self.url._replace(netloc=f"{netloc}127.0.0.1:{self.port}"))

    def cut(self) -> None:
        self.up = False
        for writer in list(self.writers):
            writer.transport.abort()
        self.writers.clear()

    def restore(self) -> None:
        self.up = True

    async def _serve(self, reader, writer):
        if not self.up:
            writer.transport.abort()
            return
        try:
            upstream_reader, upstream_writer = await asyncio.open_connection(*self.target)
        except OSError:
            writer.transport.abort()
            return
        self.writers |= {writer, upstream_writer}

        async def pipe(source, sink):
            try:
                while data := await source.read(65536):
                    sink.write(data)
                    await sink.drain()
            except (OSError, ConnectionError):
                pass
            finally:
                sink.close()

        await asyncio.gather(pipe(reader, upstream_writer), pipe(upstream_reader, writer))


async def _drop_database_pool() -> None:
    await get_engine().dispose()
    get_engine.cache_clear()
    get_sessionmaker.cache_clear()


@asynccontextmanager
async def database_at(url: str, monkeypatch):
    with monkeypatch.context() as patch:
        patch.setattr(get_settings(), "database_url", url)
        await _drop_database_pool()
        try:
            yield
        finally:
            await _drop_database_pool()


@asynccontextmanager
async def redis_at(url: str, monkeypatch):
    with monkeypatch.context() as patch:
        patch.setattr(get_settings(), "redis_url", url)
        await r.close_redis()
        try:
            yield
        finally:
            await r.close_redis()
