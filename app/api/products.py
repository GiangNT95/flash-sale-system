"""Product endpoints: metadata from the cache, `available` from the stock counter.

Product reads never fall back to the inventory table for stock (spec §4).
"""

import logging
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends
from redis.exceptions import RedisError
from sqlalchemy import select, update

from app.api.deps import require_admin
from app.api.errors import APIError, product_not_found, service_unavailable
from app.core import background
from app.core import redis as r
from app.db.models import Inventory, Product
from app.db.session import get_sessionmaker
from app.schemas.product import (
    ProductCreate,
    ProductList,
    ProductResponse,
    ProductUpdate,
    ProductView,
    Restock,
)
from app.services import catalog, stock_sync
from app.services.catalog import ProductInfo

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/products", tags=["products"])

GATE_FIELDS = {"is_active", "sale_starts_at", "price"}
LOCK_WAIT_S = 5


def _view(product: ProductInfo, now: datetime, available: int | None) -> ProductView:
    if available is not None:
        available = max(available, 0)
    if now < product.sale_starts_at:
        status = "upcoming"
    elif available == 0:
        status = "sold_out"
    else:
        status = "on_sale"
    return ProductView(
        id=product.id,
        name=product.name,
        description=product.description,
        price=product.price,
        sale_starts_at=product.sale_starts_at,
        status=status,
        available=available,
    )


async def _clock() -> datetime:
    try:
        return await r.redis_now()
    except RedisError:
        return datetime.now(timezone.utc)


async def _stock(ids: list[uuid.UUID]) -> list[int | None]:
    if not ids:
        return []
    try:
        values = await r.get_redis().mget([r.stock_key(i) for i in ids])
    except RedisError:
        return [None] * len(ids)
    return [None if v is None else int(v) for v in values]


async def _response(product: ProductInfo) -> ProductResponse:
    now = await _clock()
    (available,) = await _stock([product.id])
    return ProductResponse(**_view(product, now, available).model_dump(), server_time=now)


async def _all_active() -> list[ProductInfo]:
    async with get_sessionmaker()() as session:
        rows = await session.scalars(select(Product).where(Product.is_active))
        return [ProductInfo.from_row(row) for row in rows]


async def _list_from_cache() -> list[ProductInfo]:
    members = await r.get_redis().smembers(r.ACTIVE_IDS)
    if not members:  # a loaded set always holds the sentinel
        background.spawn(catalog.rebuild_missing_id_sets(), "reload-ids", min_interval_s=5)
        return await _all_active()
    ids = [uuid.UUID(m) for m in members if m != r.SET_SENTINEL]
    return [p for p in await catalog.get_products(ids) if p.is_active]


@router.get("", response_model=ProductList)
async def list_products() -> ProductList:
    try:
        products = await _list_from_cache()
    except RedisError:
        products = await _all_active()
    products.sort(key=lambda p: (p.sale_starts_at, p.id))
    now = await _clock()
    stock = await _stock([p.id for p in products])
    return ProductList(server_time=now, items=[_view(p, now, s) for p, s in zip(products, stock)])


@router.get("/{product_id}", response_model=ProductResponse)
async def get_product(product_id: uuid.UUID) -> ProductResponse:
    try:
        product = await catalog.get_product(product_id)
    except RedisError:
        product = await catalog.read_product(product_id)
    if product is None or not product.is_active:
        raise product_not_found()
    return await _response(product)


async def _publish_change(product: ProductInfo, write_gate: bool) -> None:
    """After the commit: the gate and price first, then the id set and the cache."""
    if write_gate:
        async with r.get_redis().pipeline() as pipe:
            pipe.set(
                r.sale_key(product.id),
                stock_sync.gate_value(product.is_active, product.sale_starts_at),
            )
            pipe.set(r.price_key(product.id), f"{product.price:.2f}")
            await pipe.execute()
    await catalog.set_product_active(product.id, product.is_active)
    await catalog.invalidate(product.id)


@router.post(
    "", status_code=201, response_model=ProductResponse, dependencies=[Depends(require_admin)]
)
async def create_product(body: ProductCreate) -> ProductResponse:
    product = Product(id=uuid.uuid4(), **body.model_dump(exclude={"quantity"}))
    async with get_sessionmaker()() as session, session.begin():
        session.add(product)
        await session.flush()  # no ORM relationship, so order the two inserts ourselves
        session.add(Inventory(product_id=product.id, quantity=body.quantity))
        await session.flush()
        await session.refresh(product)
    info = ProductInfo.from_row(product)
    await catalog.try_after_commit(_publish_change(info, write_gate=False), "publishing a product")
    return await _response(info)


async def _apply_update(product_id: uuid.UUID, changes: dict) -> ProductInfo:
    async with get_sessionmaker()() as session, session.begin():
        product = await session.get(Product, product_id)
        if product is None:
            raise product_not_found()
        for field, value in changes.items():
            setattr(product, field, value)
        await session.flush()
        await session.refresh(product)
    return ProductInfo.from_row(product)


@router.patch(
    "/{product_id}", response_model=ProductResponse, dependencies=[Depends(require_admin)]
)
async def update_product(product_id: uuid.UUID, body: ProductUpdate) -> ProductResponse:
    changes = body.model_dump(exclude_unset=True)
    if not GATE_FIELDS & changes.keys():
        info = await _apply_update(product_id, changes)
        await catalog.try_after_commit(catalog.invalidate(info.id), "deleting the cache entry")
        return await _response(info)
    # Under the sync lock, so a sync cannot overwrite the gate with an older value.
    async with r.redis_lock(r.LOCK_STOCK_SYNC, 30_000, wait_s=LOCK_WAIT_S) as acquired:
        if not acquired:
            raise service_unavailable()
        info = await _apply_update(product_id, changes)
        # A RedisError here is a 503: the change is committed and the PATCH is safe to repeat.
        await _publish_change(info, write_gate=True)
    return await _response(info)


@router.post(
    "/{product_id}/restock",
    response_model=ProductResponse,
    dependencies=[Depends(require_admin)],
)
async def restock(product_id: uuid.UUID, body: Restock) -> ProductResponse:
    async with r.redis_lock(r.LOCK_STOCK_SYNC, 30_000, wait_s=LOCK_WAIT_S) as acquired:
        if not acquired:
            raise service_unavailable()
        async with get_sessionmaker()() as session, session.begin():
            result = await session.execute(
                update(Inventory)
                .where(Inventory.product_id == product_id)
                .values(quantity=Inventory.quantity + body.quantity)
            )
            if result.rowcount == 0:
                raise product_not_found()
        try:
            await r.run_script(r.INCRBY_IF_EXISTS_LUA, [r.stock_key(product_id)], [body.quantity])
        except RedisError as exc:
            logger.error("restock of %s committed but INCRBY failed: %r", product_id, exc)
            raise APIError(
                503,
                "SERVICE_UNAVAILABLE",
                "The units were added but the counter was not updated. Do not resend.",
            ) from exc
    info = await catalog.read_product(product_id)
    return await _response(info)
