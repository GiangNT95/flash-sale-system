"""A stand-in payment provider. `payments` is its idempotency store and our ledger (spec §9)."""

import asyncio
import random
import uuid
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert

from app.config import get_settings
from app.db.models import Payment
from app.db.session import get_sessionmaker


class PaymentTimeout(Exception):
    """No answer. Never recorded, so a retry gets a fresh attempt."""


async def recorded_result(order_id: uuid.UUID) -> str | None:
    async with get_sessionmaker()() as session:
        return await session.scalar(select(Payment.status).where(Payment.order_id == order_id))


async def _record(order_id: uuid.UUID, amount: Decimal, status: str) -> str:
    """The first final result wins."""
    async with get_sessionmaker()() as session, session.begin():
        inserted = await session.scalar(
            insert(Payment)
            .values(order_id=order_id, amount=amount, status=status)
            .on_conflict_do_nothing(index_elements=[Payment.order_id])
            .returning(Payment.status)
        )
    return inserted or await recorded_result(order_id)


def _result(status: str) -> str:
    return "declined" if status == "declined" else "succeeded"


def _random_outcome() -> str:
    settings = get_settings()
    draw = random.random()
    if draw < settings.payment_decline_rate:
        return "decline"
    if draw < settings.payment_decline_rate + settings.payment_timeout_rate:
        return "timeout"
    return "success"


async def charge(order_id: uuid.UUID, amount: Decimal, forced: str | None = None) -> str:
    """Returns 'succeeded' or 'declined', or raises PaymentTimeout. Idempotent per order."""
    settings = get_settings()
    if status := await recorded_result(order_id):
        await asyncio.sleep(settings.payment_latency_ms / 1000)
        return _result(status)

    outcome = forced or _random_outcome()
    if outcome in ("timeout", "timeout_after_charge"):
        if outcome == "timeout_after_charge":
            await _record(order_id, amount, "succeeded")  # charged, then the response is lost
        await asyncio.sleep(settings.payment_timeout_ms / 1000)
        raise PaymentTimeout

    await asyncio.sleep(settings.payment_latency_ms / 1000)
    status = "declined" if outcome == "decline" else "succeeded"
    return _result(await _record(order_id, amount, status))
