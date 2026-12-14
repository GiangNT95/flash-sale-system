"""Order placement (spec §8): Redis decides first, the DB only for winners and retries."""

import asyncio
import json
import logging
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from redis.exceptions import RedisError
from sqlalchemy import select, text, update
from sqlalchemy.exc import IntegrityError

from app.api.errors import APIError, product_not_found, service_unavailable, stock_not_ready
from app.config import get_settings
from app.core import background
from app.core import redis as r
from app.core.kafka import ORDERS_TOPIC
from app.db.models import Inventory, Order, OrderEvent, OrderStatus, Outbox, Product
from app.db.session import get_sessionmaker
from app.schemas.order import OrderView
from app.services import catalog, stock_sync

logger = logging.getLogger(__name__)

DB_STEP_S = 2.0
DB_STEP_MIN_S = 0.2
TAKE_OVER_AGE_MS = 5000
ACTIVE = (OrderStatus.pending, OrderStatus.paid)


@dataclass(frozen=True)
class Purchase:
    user_id: str  # canonical lowercase form
    product_id: uuid.UUID
    key: str
    price: Decimal
    simulate_payment: str | None = None


class _Refused(Exception):
    """The DB said no: roll back, give back `mode`, answer `error`."""

    def __init__(self, error: APIError, mode: str = "both") -> None:
        self.error = error
        self.mode = mode


def view_of(order: Order) -> OrderView:
    return OrderView(
        order_id=order.id,
        product_id=order.product_id,
        status=order.status,
        failure_reason=order.failure_reason,
        unit_price=order.unit_price,
        created_at=order.created_at,
    )


def _sale_not_started(starts_at: datetime, now: datetime) -> APIError:
    return APIError(
        422,
        "SALE_NOT_STARTED",
        "The sale has not started.",
        sale_starts_at=starts_at.isoformat().replace("+00:00", "Z"),
        server_time=now.isoformat().replace("+00:00", "Z"),
    )


def _price_changed(price: str) -> APIError:
    return APIError(409, "PRICE_CHANGED", "The price has changed.", price=price)


def _sold_out() -> APIError:
    return APIError(422, "SOLD_OUT", "This product is sold out.")


def _already_purchased() -> APIError:
    return APIError(409, "ALREADY_PURCHASED", "You already hold an order for this product.")


def _in_progress() -> APIError:
    return APIError(
        409,
        "REQUEST_IN_PROGRESS",
        "The same request is still running.",
        headers={"Retry-After": "1"},
    )


def _key_reused() -> APIError:
    return APIError(
        422, "IDEMPOTENCY_KEY_REUSED", "This Idempotency-Key was used for another product."
    )


def _unknown_user() -> APIError:
    return APIError(401, "UNKNOWN_USER", "Missing or unknown X-User-Id.")


async def _check_ids(purchase: Purchase) -> datetime:
    """Made-up ids are refused from Redis: no DB query, no unit held.

    Returns Redis's time, read in the same round trip.
    """
    async with r.get_redis().pipeline(transaction=False) as pipe:
        pipe.exists(r.USERS_KNOWN)
        pipe.sismember(r.USERS_KNOWN, purchase.user_id)
        pipe.exists(r.ACTIVE_IDS)
        pipe.sismember(r.ACTIVE_IDS, str(purchase.product_id))
        pipe.time()
        users_loaded, known, ids_loaded, active, (seconds, micros) = await pipe.execute()
    if not users_loaded or not ids_loaded:
        background.spawn(catalog.rebuild_missing_id_sets(), "reload-ids", min_interval_s=5)
        raise stock_not_ready()
    if not known:
        raise _unknown_user()
    if not active:
        raise product_not_found()
    return datetime.fromtimestamp(seconds + micros / 1_000_000, tz=timezone.utc)


async def place_order(purchase: Purchase) -> OrderView:
    now = await _check_ids(purchase)

    product = await catalog.get_product(purchase.product_id)
    if product is None or not product.is_active:
        raise product_not_found()
    if now < product.sale_starts_at:
        raise _sale_not_started(product.sale_starts_at, now)

    pid = purchase.product_id
    started = time.monotonic()
    code, detail = await r.run_script(
        r.RESERVE_LUA,
        [
            r.stock_key(pid),
            r.buyers_key(pid),
            r.pause_key(pid),
            r.sale_key(pid),
            r.reserving_key(pid),
            r.price_key(pid),
        ],
        [purchase.user_id, purchase.key, f"{purchase.price:.2f}"],
    )
    if code == 1:
        return await _db_step(purchase, started + DB_STEP_S)
    if code == -3:
        return await _retry(purchase, int(detail))
    if code == 0:
        raise _sold_out()
    if code == -1:
        background.spawn(stock_sync.sync_unloaded(), "reload-stock", min_interval_s=5)
        raise stock_not_ready()
    if code == -2:
        raise _already_purchased()
    if code == -4:
        raise product_not_found()
    if code == -5:
        starts_at = datetime.fromtimestamp(int(detail) / 1000, tz=timezone.utc)
        raise _sale_not_started(starts_at, await r.redis_now())
    if code == -6:
        raise _price_changed(str(detail))
    raise RuntimeError(f"unknown reserve.lua code {code}")


async def _order_by_key(purchase: Purchase) -> Order | None:
    async with get_sessionmaker()() as session:
        return await session.scalar(
            select(Order).where(
                Order.user_id == uuid.UUID(purchase.user_id),
                Order.idempotency_key == purchase.key,
            )
        )


async def _retry(purchase: Purchase, age_ms: int) -> OrderView:
    """Lua -3: this user and key are already in."""
    if order := await _order_by_key(purchase):
        if order.product_id != purchase.product_id:
            raise _key_reused()
        return view_of(order)
    if 0 <= age_ms < TAKE_OVER_AGE_MS:
        raise _in_progress()
    # The first request is gone: its DB step was cut off at 2 s.
    pid = purchase.product_id
    started = time.monotonic()
    claimed = await r.run_script(
        r.CLAIM_LUA,
        [r.buyers_key(pid), r.reserving_key(pid), r.pause_key(pid)],
        [purchase.user_id, purchase.key, TAKE_OVER_AGE_MS],
    )
    if claimed == -1:
        raise stock_not_ready()
    if claimed == 0:
        raise _in_progress()
    logger.info("took over reservation user=%s product=%s", purchase.user_id, pid)
    return await _db_step(purchase, started + DB_STEP_S, taken_over=True)


async def _write_order(
    purchase: Purchase, deadline: float, committing: asyncio.Event
) -> OrderView:
    """The order transaction. The inventory UPDATE stays last: the hot row is locked briefly.

    `committing` is set once nothing but the COMMIT is left.
    """

    async def set_timeouts(session) -> None:
        left_ms = max(int((deadline - time.monotonic()) * 1000), 1)
        await session.execute(
            text(
                "SELECT set_config('lock_timeout', :left, true), "
                "set_config('statement_timeout', :left, true), "
                "set_config('idle_in_transaction_session_timeout', '2000', true)"
            ),
            {"left": str(left_ms)},
        )

    async with get_sessionmaker()() as session, session.begin():
        await set_timeouts(session)
        product = (
            await session.execute(
                text("SELECT price, is_active, sale_starts_at, now() AS db_now "
                     "FROM products WHERE id = :id"),
                {"id": purchase.product_id},
            )
        ).one_or_none()
        if product is None or not product.is_active:
            raise _Refused(product_not_found())
        skew = timedelta(milliseconds=get_settings().sale_clock_skew_ms)
        if product.db_now < product.sale_starts_at - skew:
            raise _Refused(_sale_not_started(product.sale_starts_at, product.db_now))
        if product.price != purchase.price:
            raise _Refused(_price_changed(f"{product.price:.2f}"))

        order = Order(
            id=uuid.uuid4(),
            user_id=uuid.UUID(purchase.user_id),
            product_id=purchase.product_id,
            quantity=1,
            unit_price=product.price,
            status=OrderStatus.pending,
            idempotency_key=purchase.key,
        )
        session.add(order)
        await session.flush()
        await session.refresh(order, ["created_at"])

        event = {
            "type": "order.created",
            "order_id": str(order.id),
            "user_id": purchase.user_id,
            "product_id": str(purchase.product_id),
            "unit_price": f"{product.price:.2f}",
        }
        if purchase.simulate_payment:
            event["simulate_payment"] = purchase.simulate_payment
        session.add(OrderEvent(order_id=order.id, event_type="order.created", payload=event))
        session.add(Outbox(topic=ORDERS_TOPIC, key=str(order.id), payload=event))
        await session.flush()

        await set_timeouts(session)
        result = await session.execute(
            update(Inventory)
            .where(Inventory.product_id == purchase.product_id, Inventory.quantity >= 1)
            .values(quantity=Inventory.quantity - 1)
        )
        if result.rowcount == 0:
            # Redis was above the DB: its decrement stays as the correction.
            raise _Refused(_sold_out(), mode="buyer")
        if time.monotonic() >= deadline:
            raise TimeoutError("DB step overran before COMMIT")
        view = view_of(order)
        committing.set()
    return view


async def _db_step(purchase: Purchase, deadline: float, taken_over: bool = False) -> OrderView:
    committing = asyncio.Event()
    try:
        left = deadline - time.monotonic()
        if left < DB_STEP_MIN_S:
            raise TimeoutError("no time left for the DB step")
        async with asyncio.timeout(left):
            view = await _write_order(purchase, deadline, committing)
    except _Refused as refused:
        await _give_back(purchase, refused.mode)
        raise refused.error from None
    except IntegrityError as exc:
        return await _on_integrity_error(purchase, exc, taken_over)
    except Exception as exc:
        if committing.is_set():
            # The order may exist. Keep the reservation: the retry finds the order by its
            # key even when sold out, and the sweep frees the unit if there is none.
            logger.warning("COMMIT outcome unknown: %r", exc)
        else:
            logger.warning("order transaction failed: %r", exc)
            await _give_back(purchase, "both")
        raise service_unavailable() from exc
    await _settle(purchase)
    logger.info(
        "reserved",
        extra={
            "event": "reserved",
            "order_id": str(view.order_id),
            "user_id": purchase.user_id,
            "product_id": str(purchase.product_id),
        },
    )
    return view


async def _on_integrity_error(
    purchase: Purchase, exc: IntegrityError, taken_over: bool
) -> OrderView:
    sqlstate = getattr(exc.orig, "sqlstate", None)
    if sqlstate == "23503" and "orders_user_id_fkey" in str(exc.orig):
        await _give_back(purchase, "both")
        raise _unknown_user()
    if sqlstate != "23505":
        logger.error("order transaction broke a constraint", exc_info=exc)
        await _give_back(purchase, "both")
        raise service_unavailable()

    try:
        async with asyncio.timeout(DB_STEP_S):
            by_key = await _order_by_key(purchase)
            other = None if by_key else await _active_order(purchase)
    except Exception as error:
        logger.warning("lookup after a unique violation failed: %r", error)
        await _give_back(purchase, "both")
        raise service_unavailable() from error

    if by_key is not None:
        if by_key.product_id != purchase.product_id:
            await _give_back(purchase, "both")
            raise _key_reused()
        if taken_over:
            await _settle(purchase)  # the first request did commit: nothing goes back
        else:
            await _give_back(purchase, "stock" if by_key.status in ACTIVE else "both")
        return view_of(by_key)
    if other is not None:
        await _give_back(purchase, "stock")
        await catalog.try_after_commit(
            r.run_script(
                r.REPOINT_BUYER_LUA,
                [r.buyers_key(purchase.product_id)],
                [purchase.user_id, purchase.key, other.idempotency_key],
            ),
            "repointing the buyer entry",
        )
        raise _already_purchased()
    await _give_back(purchase, "both")
    raise service_unavailable()


async def _active_order(purchase: Purchase) -> Order | None:
    async with get_sessionmaker()() as session:
        return await session.scalar(
            select(Order).where(
                Order.user_id == uuid.UUID(purchase.user_id),
                Order.product_id == purchase.product_id,
                Order.status.in_(ACTIVE),
            )
        )


async def _give_back(purchase: Purchase, mode: str) -> None:
    pid = purchase.product_id
    try:
        await r.run_script(
            r.RELEASE_LUA,
            [r.stock_key(pid), r.buyers_key(pid), r.released_key(pid), r.reserving_key(pid)],
            [purchase.user_id, purchase.key, mode, ""],
        )
        logger.info(
            "gave back",
            extra={
                "event": "give_back",
                "mode": mode,
                "user_id": purchase.user_id,
                "product_id": str(pid),
            },
        )
    except RedisError as exc:
        # The `reserving` record stays, so a retry takes the reservation over.
        logger.error("give-back lost user=%s product=%s: %r", purchase.user_id, pid, exc)


async def _settle(purchase: Purchase) -> None:
    """The reservation is now an order."""
    try:
        await r.get_redis().zrem(r.reserving_key(purchase.product_id), purchase.user_id)
    except RedisError as exc:
        logger.warning("could not clear the reserving record: %r", exc)


# --- reads ---

STATUS_TTL_S = {
    OrderStatus.pending: 5,
    OrderStatus.failed: 30,
    OrderStatus.paid: 3600,
    OrderStatus.refunded: 3600,
}


async def get_order(order_id: uuid.UUID, user_id: str) -> OrderView:
    """From the Redis copy, which is for display only; only this read fills it."""
    not_found = APIError(404, "ORDER_NOT_FOUND", "No such order.")
    redis = r.get_redis()
    try:
        raw = await redis.get(r.order_key(order_id))
    except RedisError:
        raw = None
    if raw:
        data = json.loads(raw)
        if data.pop("user_id") != user_id:
            raise not_found
        return OrderView.model_validate(data)

    async with get_sessionmaker()() as session:
        order = await session.get(Order, order_id)
    if order is None:
        raise not_found
    view = view_of(order)
    copy = view.model_dump(mode="json") | {"user_id": str(order.user_id)}
    await catalog.try_after_commit(
        redis.set(r.order_key(order_id), json.dumps(copy), ex=STATUS_TTL_S[order.status]),
        "storing the order copy",
    )
    if str(order.user_id) != user_id:
        raise not_found
    return view


async def list_orders(user_id: str) -> list[OrderView]:
    async with get_sessionmaker()() as session:
        orders = await session.scalars(
            select(Order)
            .where(Order.user_id == uuid.UUID(user_id))
            .order_by(Order.created_at.desc(), Order.id)
        )
        return [view_of(order) for order in orders]
