from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import APIRouter, FastAPI

from app.api import health, orders, products
from app.api.errors import register_error_handlers
from app.core import background
from app.core.logs import configure_logging
from app.core.redis import close_redis
from app.db.session import get_engine

configure_logging()


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    yield
    await background.drain()
    await close_redis()
    await get_engine().dispose()


def create_app() -> FastAPI:
    app = FastAPI(title="Flash Sale", lifespan=lifespan)
    register_error_handlers(app)
    api = APIRouter(prefix="/api/v1")
    api.include_router(products.router)
    api.include_router(orders.router)
    api.include_router(health.router)
    app.include_router(api)
    return app


app = create_app()
