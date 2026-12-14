import uuid

from fastapi import APIRouter, Depends, Header, Response

from app.api.deps import get_user_id
from app.config import get_settings
from app.db.models import OrderStatus
from app.schemas.order import OrderCreate, OrderList, OrderView
from app.services import order_service

router = APIRouter(prefix="/orders", tags=["orders"])


@router.post("", status_code=202, response_model=OrderView)
async def place_order(
    body: OrderCreate,
    response: Response,
    user_id: str = Depends(get_user_id),
    idempotency_key: str = Header(min_length=1, max_length=128),
    x_simulate_payment: str | None = Header(default=None),
) -> OrderView:
    simulate = None
    if get_settings().demo_mode and x_simulate_payment:
        if x_simulate_payment in ("decline", "timeout", "timeout_after_charge"):
            simulate = x_simulate_payment
    order = await order_service.place_order(
        order_service.Purchase(
            user_id, body.product_id, idempotency_key, body.expected_price, simulate
        )
    )
    if order.status == OrderStatus.pending:
        response.headers["Location"] = f"/api/v1/orders/{order.order_id}"
        response.headers["Retry-After"] = "1"
    else:
        response.status_code = 200
    return order


@router.get("/{order_id}", response_model=OrderView)
async def get_order(
    order_id: uuid.UUID, response: Response, user_id: str = Depends(get_user_id)
) -> OrderView:
    order = await order_service.get_order(order_id, user_id)
    if order.status == OrderStatus.pending:
        response.headers["Retry-After"] = "1"
    return order


@router.get("", response_model=OrderList)
async def list_orders(user_id: str = Depends(get_user_id)) -> OrderList:
    return OrderList(items=await order_service.list_orders(user_id))
