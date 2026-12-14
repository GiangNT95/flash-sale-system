"""Catalog cache and the two id sets (spec §11)."""

import asyncio
import json
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal

from sqlalchemy import update

from app.core import background
from app.core import redis as r
from app.db.models import Product
from app.services import catalog, stock_sync
from app.services.catalog import ProductInfo
from tests.conftest import ADMIN_KEY
from tests.support import clean_database, execute
from tests.test_orders import Statements, buy, counter

ADMIN = {"X-Admin-Key": ADMIN_KEY}


async def make_stale(product):
    key = r.cache_key(product)
    data = json.loads(await r.get_redis().get(key))
    await r.get_redis().set(key, json.dumps(data | {"fresh_until": 0}), ex=600)


def test_soft_ttl_is_between_50_and_70_seconds():
    info = ProductInfo(
        uuid.uuid4(), "x", None, Decimal("1.00"), datetime.now(timezone.utc), True
    )
    ttls = [json.loads(info.dump())["fresh_until"] - time.time() for _ in range(500)]
    assert 49.9 < min(ttls) < 52 and 68 < max(ttls) <= 70


async def test_fresh_entry_costs_no_query_and_stale_is_refreshed_behind(db_client, shop):
    product = await shop.product()
    url = f"/products/{product}"
    await db_client.get(url)
    await execute(update(Product).where(Product.id == product).values(name="Renamed"))
    with Statements() as sql:
        fresh = await db_client.get(url)
    assert (fresh.json()["name"], sql.count) == ("Ticket", 0)

    await make_stale(product)
    stale = await db_client.get(url)
    assert stale.json()["name"] == "Ticket"  # served at once
    await background.drain()
    assert (await db_client.get(url)).json()["name"] == "Renamed"


async def test_stale_entry_does_not_wait_for_a_slow_database(db_client, shop, monkeypatch):
    product = await shop.product()
    url = f"/products/{product}"
    await db_client.get(url)
    await make_stale(product)
    read = catalog.read_product

    async def slow(product_id):
        await asyncio.sleep(2)
        return await read(product_id)

    monkeypatch.setattr(catalog, "read_product", slow)
    started = time.monotonic()
    responses = await asyncio.gather(*(db_client.get(url) for _ in range(20)))
    assert time.monotonic() - started < 1
    assert {x.status_code for x in responses} == {200}
    await background.drain()


async def test_1000_reads_of_a_missing_entry_cost_one_query(db_client, shop, monkeypatch):
    monkeypatch.setattr(catalog, "LOAD_WAIT_S", 30)
    product = await shop.product(load=False)
    with Statements() as sql:
        found = await asyncio.gather(
            *(catalog.get_product(uuid.UUID(product)) for _ in range(1000))
        )
    assert all(info is not None for info in found)
    assert sql.count == 1


async def test_status_sold_out_and_unloaded_counter(db_client, shop):
    product = await shop.product(quantity=0)
    url = f"/products/{product}"
    sold_out = (await db_client.get(url)).json()
    assert (sold_out["status"], sold_out["available"]) == ("sold_out", 0)
    await r.get_redis().delete(r.stock_key(product))
    with Statements() as sql:
        unloaded = (await db_client.get(url)).json()
    assert (unloaded["status"], unloaded["available"], sql.count) == ("on_sale", None, 0)


async def test_an_empty_catalog_answers_404_not_503(db_client, shop):
    await clean_database()
    (user,) = await shop.users(1)
    await catalog.rebuild_active_ids()
    assert await r.get_redis().smembers(r.ACTIVE_IDS) == {r.SET_SENTINEL}
    response = await buy(db_client, user, str(uuid.uuid4()))
    assert response.json()["code"] == "PRODUCT_NOT_FOUND"


async def test_missing_sets_are_503_and_the_warm_up_rebuilds_them(db_client, shop):
    await clean_database()
    (user,), product = await shop.users(1), await shop.product()
    for key in (r.USERS_KNOWN, r.ACTIVE_IDS):
        await r.get_redis().delete(key)
        response = await buy(db_client, user, product)
        assert response.json()["code"] == "STOCK_NOT_READY"
        assert await counter(product) == 5
        await background.drain()
        await r.get_redis().delete(key)
        await stock_sync.warm_up()
        assert await r.get_redis().exists(key) == 1
    assert (await buy(db_client, user, product)).status_code == 202


async def test_a_set_is_never_seen_empty_while_rebuilt(db_client, shop):
    await clean_database()
    await shop.users(1500)  # more than one SADD chunk
    seen: list[int] = []

    async def watch():
        for _ in range(200):
            seen.append(await r.get_redis().scard(r.USERS_KNOWN))

    await asyncio.gather(watch(), *(catalog.rebuild_known_users() for _ in range(5)))
    assert set(seen) == {1501}


async def test_admin_writes_update_the_id_set_at_once(db_client, shop):
    await catalog.rebuild_active_ids()
    body = {
        "name": "New",
        "price": "1.00",
        "sale_starts_at": datetime.now(timezone.utc).isoformat(),
        "quantity": 1,
    }
    product = (await db_client.post("/products", json=body, headers=ADMIN)).json()["id"]
    assert await r.get_redis().sismember(r.ACTIVE_IDS, product)
    await db_client.patch(f"/products/{product}", json={"is_active": False}, headers=ADMIN)
    assert not await r.get_redis().sismember(r.ACTIVE_IDS, product)


async def test_a_slow_database_still_gets_one_query(db_client, shop, monkeypatch):
    product = await shop.product(load=False)
    monkeypatch.setattr(catalog, "LOAD_WAIT_S", 30)
    read = catalog.read_product

    async def slow(product_id):
        await asyncio.sleep(0.5)
        return await read(product_id)

    monkeypatch.setattr(catalog, "read_product", slow)
    with Statements() as sql:
        found = await asyncio.gather(
            *(catalog.get_product(uuid.UUID(product)) for _ in range(1000))
        )
    assert all(info is not None for info in found)
    assert sql.count == 1


async def test_an_admin_write_leaves_the_new_entry_in_the_cache(db_client, shop):
    product = await shop.product()
    url = f"/products/{product}"
    await db_client.patch(url, json={"name": "Renamed"}, headers=ADMIN)
    with Statements() as sql:
        response = await db_client.get(url)
    assert (response.json()["name"], sql.count) == ("Renamed", 0)


async def test_the_warm_up_refills_the_entry_of_a_loaded_product(db_client, shop):
    await clean_database()
    product = await shop.product()  # counter, gate and price are all there
    await r.get_redis().delete(r.cache_key(product))
    await stock_sync.warm_up()
    assert await r.get_redis().exists(r.cache_key(product)) == 1


async def test_a_waiting_request_gives_up_but_the_load_still_fills_the_cache(
    db_client, shop, monkeypatch
):
    product = await shop.product(load=False)
    monkeypatch.setattr(catalog, "LOAD_WAIT_S", 0.1)
    read = catalog.read_product

    async def slow(product_id):
        await asyncio.sleep(0.5)
        return await read(product_id)

    monkeypatch.setattr(catalog, "read_product", slow)
    response = await db_client.get(f"/products/{product}")
    assert (response.status_code, response.json()["code"]) == (503, "SERVICE_UNAVAILABLE")
    assert "Retry-After" in response.headers
    await asyncio.sleep(0.8)
    assert await r.get_redis().exists(r.cache_key(product)) == 1


async def test_a_load_that_never_ends_is_dropped(db_client, shop, monkeypatch):
    product = await shop.product(load=False)
    monkeypatch.setattr(catalog, "LOAD_TIMEOUT_S", 0.2)
    read = catalog.read_product

    async def hang(product_id):
        await asyncio.sleep(60)

    monkeypatch.setattr(catalog, "read_product", hang)
    assert (await db_client.get(f"/products/{product}")).status_code == 503
    monkeypatch.setattr(catalog, "read_product", read)
    assert (await db_client.get(f"/products/{product}")).status_code == 200


async def test_missing_entries_of_many_products_share_two_connections(
    db_client, shop, monkeypatch
):
    products = [uuid.UUID(await shop.product(load=False)) for _ in range(8)]
    monkeypatch.setattr(catalog, "LOAD_WAIT_S", 30)
    read = catalog.read_product
    running, peak = 0, 0

    async def counted(product_id):
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0.05)
        running -= 1
        return await read(product_id)

    monkeypatch.setattr(catalog, "read_product", counted)
    assert len(await catalog.get_products(products)) == 8
    assert peak == 2


async def test_a_load_from_before_an_admin_write_does_not_overwrite_it(
    db_client, shop, monkeypatch
):
    product = await shop.product(load=False)
    read = catalog.read_product
    was_read, resume = asyncio.Event(), asyncio.Event()

    async def held(product_id):
        info = await read(product_id)
        was_read.set()
        await resume.wait()
        return info

    monkeypatch.setattr(catalog, "read_product", held)
    early = asyncio.create_task(catalog.get_product(uuid.UUID(product)))
    await was_read.wait()
    monkeypatch.setattr(catalog, "read_product", read)
    await db_client.patch(f"/products/{product}", json={"name": "Renamed"}, headers=ADMIN)
    resume.set()
    await early
    assert (await db_client.get(f"/products/{product}")).json()["name"] == "Renamed"
