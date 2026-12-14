import uuid
from decimal import Decimal

from pydantic import AwareDatetime, BaseModel, ConfigDict

from app.db.models import OrderStatus
from app.schemas.product import Price


class OrderCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    product_id: uuid.UUID
    expected_price: Price


class OrderView(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    order_id: uuid.UUID
    product_id: uuid.UUID
    status: OrderStatus
    failure_reason: str | None
    unit_price: Decimal
    created_at: AwareDatetime


class OrderList(BaseModel):
    items: list[OrderView]
