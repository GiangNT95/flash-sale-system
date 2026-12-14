"""Order placement against real Postgres and Redis."""

import asyncio
import uuid

import pytest
from sqlalchemy import event, func, select, text

from app.core import background
from app.core import redis as r
from app.db.models import Inventory, Order, Outbox, Product
from app.db.session import get_engine, get_sessionmaker
from app.services import order_service, stock_sync
from tests.conftest import ADMIN_KEY

ADMIN = {"X-Admin-Key": ADMIN_KEY}


async def buy(client, user, product, key=None, price="10.00", **headers):
    return await client.post(
        "/orders",
        json={"product_id": product, "expected_price": price},
        headers={"X-User-Id": user, "Idempotency-Key": key or str(uuid.uuid4())} | headers,
    )


async def counter(product):
    value = await r.get_redis().get(r.stock_key(product))
    return None if value is None else int(value)


async def scalar(query):
    async with get_sessionmaker()() as session:
        return await session.scalar(query)


async def quantity(product):
    return await scalar(select(Inventory.quantity).where(Inventory.product_id == product))


async def order_count(product):
    return await scalar(select(func.count()).select_from(Order).where(Order.product_id == product))


class Statements:
    """Counts the SQL statements sent to Postgres."""

    def __enter__(self):
        self.count = 0
        event.listen(get_engine().sync_engine, "before_cursor_execute", self._on)
        return self

    def __exit__(self, *_):
        event.remove(get_engine().sync_engine, "before_cursor_execute", self._on)

    def _on(self, *_):
        self.count += 1


async def test_place_order_and_read_it(db_client, shop):
    (user, other), product = await shop.users(2), await shop.product()
    response = await buy(db_client, user.upper(), product)
    assert response.status_code == 202, response.text
    order = response.json()
    url = f"/orders/{order['order_id']}"
    assert response.headers["location"] == f"/api/v1{url}"
    assert (await counter(product), await quantity(product)) == (4, 4)
    assert await r.get_redis().zcard(r.reserving_key(product)) == 0
    assert await scalar(select(Outbox.topic).where(Outbox.key == order["order_id"])) == "orders"

    read = await db_client.get(url, headers={"X-User-Id": user})
    assert read.json()["status"] == "pending" and read.headers["retry-after"] == "1"
    with Statements() as sql:
        cached = await db_client.get(url, headers={"X-User-Id": user})
        stranger = await db_client.get(url, headers={"X-User-Id": other})
    assert cached.status_code == 200 and stranger.status_code == 404
    assert sql.count == 0
    listed = (await db_client.get("/orders", headers={"X-User-Id": user})).json()
    assert [o["order_id"] for o in listed["items"]] == [order["order_id"]]


async def test_race_for_one_unit(db_client, shop):
    users, product = await shop.users(100), await shop.product(quantity=1)
    responses = await asyncio.gather(*(buy(db_client, u, product) for u in users))
    assert sorted(x.status_code for x in responses) == [202] + [422] * 99
    assert (await counter(product), await quantity(product)) == (0, 0)
    assert await order_count(product) == 1


async def test_losing_buyers_cost_no_query(db_client, shop):
    users, product = await shop.users(200), await shop.product(quantity=10)
    winners = await asyncio.gather(*(buy(db_client, u, product) for u in users[:10]))
    assert {x.status_code for x in winners} == {202}
    with Statements() as sql:
        losers = await asyncio.gather(*(buy(db_client, u, product) for u in users[10:]))
        fake_user = await buy(db_client, str(uuid.uuid4()), product)
        fake_product = await buy(db_client, users[0], str(uuid.uuid4()))
        wrong_price = await buy(db_client, users[20], product, price="9.99")
        second = await buy(db_client, users[0], product)
    assert {x.json()["code"] for x in losers} == {"SOLD_OUT"}
    assert fake_user.json()["code"] == "UNKNOWN_USER"
    assert fake_product.json()["code"] == "PRODUCT_NOT_FOUND"
    assert wrong_price.json()["code"] == "PRICE_CHANGED" and wrong_price.json()["price"] == "10.00"
    assert second.json()["code"] == "ALREADY_PURCHASED"
    assert sql.count == 0


async def test_one_user_many_keys(db_client, shop):
    (user,), product = await shop.users(1), await shop.product()
    responses = await asyncio.gather(*(buy(db_client, user, product) for _ in range(10)))
    assert sorted(x.status_code for x in responses) == [202] + [409] * 9
    assert await counter(product) == 4


async def test_idempotency(db_client, shop):
    (user, other), product = await shop.users(2), await shop.product()
    first = await buy(db_client, user, product, key="k1")
    again = await buy(db_client, user, product, key="k1")
    assert again.status_code == 202 and again.json()["order_id"] == first.json()["order_id"]
    theirs = await buy(db_client, other, product, key="k1")
    assert theirs.json()["order_id"] != first.json()["order_id"]

    second = await shop.product()
    reused = await buy(db_client, user, second, key="k1")
    assert reused.json()["code"] == "IDEMPOTENCY_KEY_REUSED"
    assert (await counter(second), await r.get_redis().hlen(r.buyers_key(second))) == (5, 0)


async def test_lost_buyer_entry_is_caught_by_the_db(db_client, shop):
    (user,), product = await shop.users(1), await shop.product()
    await buy(db_client, user, product, key="first")
    await r.get_redis().delete(r.buyers_key(product))
    response = await buy(db_client, user, product, key="second")
    assert response.json()["code"] == "ALREADY_PURCHASED"
    assert await counter(product) == 4
    assert await r.get_redis().hget(r.buyers_key(product), user) == "first"


async def test_sale_window_and_stopping(db_client, shop):
    (user,) = await shop.users(1)
    upcoming = await shop.product(starts_in=3600)
    early = await buy(db_client, user, upcoming)
    assert early.json()["code"] == "SALE_NOT_STARTED" and "server_time" in early.json()

    product = await shop.product()
    patched = await db_client.patch(
        f"/products/{product}", json={"is_active": False}, headers=ADMIN
    )
    assert patched.status_code == 200
    assert (await buy(db_client, user, product)).status_code == 404
    assert await counter(product) == 5


async def test_admin_price_change_and_restock(db_client, shop):
    (user,), product = await shop.users(1), await shop.product(quantity=1)
    url = f"/products/{product}"
    await db_client.patch(url, json={"price": "12"}, headers=ADMIN)
    old = await buy(db_client, user, product)
    assert old.json()["code"] == "PRICE_CHANGED" and old.json()["price"] == "12.00"
    restocked = await db_client.post(f"{url}/restock", json={"quantity": 4}, headers=ADMIN)
    assert restocked.json()["available"] == 5
    assert (await counter(product), await quantity(product)) == (5, 5)


@pytest.mark.parametrize(
    ("sql", "status", "code", "left"),
    [
        ("UPDATE products SET price = 11", 409, "PRICE_CHANGED", 5),
        ("UPDATE products SET is_active = false", 404, "PRODUCT_NOT_FOUND", 5),
        ("UPDATE inventory SET quantity = 0", 422, "SOLD_OUT", 4),  # decrement stays
    ],
)
async def test_db_recheck_gives_back(db_client, shop, sql, status, code, left):
    """The DB changes behind the back of the gate and the cache."""
    (user,), product = await shop.users(1), await shop.product()
    column = "product_id" if "inventory" in sql else "id"
    async with get_sessionmaker()() as session, session.begin():
        await session.execute(text(f"{sql} WHERE {column} = :id"), {"id": product})
    response = await buy(db_client, user, product)
    assert (response.status_code, response.json()["code"]) == (status, code)
    assert await counter(product) == left
    assert await r.get_redis().hlen(r.buyers_key(product)) == 0
    assert await order_count(product) == 0


async def test_slow_transaction_is_cut_off(db_client, shop):
    (user,), product = await shop.users(1), await shop.product()
    async with get_sessionmaker()() as blocker, blocker.begin():
        await blocker.execute(
            select(Inventory).where(Inventory.product_id == product).with_for_update()
        )
        response = await buy(db_client, user, product)
    assert response.status_code == 503 and response.json()["code"] == "SERVICE_UNAVAILABLE"
    assert await counter(product) == 5
    await asyncio.sleep(0.2)
    assert await order_count(product) == 0


async def test_take_over_of_a_dead_request(db_client, shop, monkeypatch):
    (user,), product = await shop.users(1), await shop.product()

    async def die(*_args, **_kwargs):
        raise KeyboardInterrupt  # not an Exception: no give-back runs, like a killed process

    with monkeypatch.context() as patch:
        patch.setattr(order_service, "_db_step", die)
        with pytest.raises(KeyboardInterrupt):
            await order_service.place_order(
                order_service.Purchase(user, uuid.UUID(product), "k", 10)
            )
    assert await counter(product) == 4

    early = await buy(db_client, user, product, key="k")
    assert early.json()["code"] == "REQUEST_IN_PROGRESS"
    await r.get_redis().zadd(r.reserving_key(product), {user: 0})  # make it old
    await r.get_redis().set(r.pause_key(product), "1")
    paused = await buy(db_client, user, product, key="k")
    assert paused.json()["code"] == "STOCK_NOT_READY"
    await r.get_redis().delete(r.pause_key(product))

    two = await asyncio.gather(*(buy(db_client, user, product, key="k") for _ in range(2)))
    assert 202 in [x.status_code for x in two]
    assert (await counter(product), await quantity(product)) == (4, 4)
    assert await order_count(product) == 1


async def test_reload_after_redis_restart(db_client, shop):
    (user, other), product = await shop.users(2), await shop.product()
    await buy(db_client, user, product, key="k")
    await r.get_redis().flushdb()

    lost = await buy(db_client, other, product)
    assert lost.json()["code"] == "STOCK_NOT_READY" and "retry-after" in lost.headers
    await background.drain()
    await stock_sync.warm_up()  # also syncs other products of this database
    assert (await counter(product), await r.get_redis().hget(r.buyers_key(product), user)) == (
        4,
        "k",
    )
    assert (await buy(db_client, user, product)).json()["code"] == "ALREADY_PURCHASED"
    assert (await buy(db_client, other, product)).status_code == 202


async def test_sync_that_overran_its_pause_writes_nothing(db_client, shop, monkeypatch):
    product = await shop.product()
    await r.get_redis().set(r.stock_key(product), 99)
    monkeypatch.setattr(stock_sync, "PAUSE_TTL_MS", 1)
    await stock_sync.sync_products([uuid.UUID(product)])
    assert await counter(product) == 99


async def test_bad_request(db_client, shop):
    (user,), product = await shop.users(1), await shop.product()
    response = await db_client.post(
        "/orders",
        json={"product_id": product, "expected_price": "10"},
        headers={"X-User-Id": user},
    )
    assert response.status_code == 400 and response.json()["code"] == "VALIDATION_ERROR"
    assert await scalar(select(Product.price).where(Product.id == product)) == 10
