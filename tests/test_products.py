"""Product endpoints against a real Postgres (TEST_DATABASE_URL)."""

import uuid
from datetime import datetime, timedelta, timezone

from app.services import stock_sync
from tests.conftest import ADMIN_KEY

ADMIN = {"X-Admin-Key": ADMIN_KEY}


def product(**changes):
    start = datetime.now(timezone.utc) - timedelta(minutes=1)
    return {
        "name": "Ticket",
        "price": "1500000",
        "sale_starts_at": start.isoformat(),
        "quantity": 5,
    } | changes


async def test_create_read_list(db_client):
    response = await db_client.post("/products", json=product(), headers=ADMIN)
    assert response.status_code == 201
    created = response.json()
    assert created["price"] == "1500000.00"
    assert created["status"] == "on_sale"
    assert created["available"] is None  # no stock counter yet, and no DB fallback
    await stock_sync.sync_products([uuid.UUID(created["id"])])
    loaded = (await db_client.get(f"/products/{created['id']}")).json()
    assert loaded["available"] == 5
    assert created["server_time"].endswith("Z")

    one = await db_client.get(f"/products/{created['id']}")
    assert one.status_code == 200
    assert one.json()["name"] == "Ticket"

    listed = (await db_client.get("/products")).json()
    assert created["id"] in [item["id"] for item in listed["items"]]


async def test_upcoming_and_stopped(db_client):
    later = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
    created = (
        await db_client.post("/products", json=product(sale_starts_at=later), headers=ADMIN)
    ).json()
    assert created["status"] == "upcoming"

    url = f"/products/{created['id']}"
    patched = await db_client.patch(url, json={"price": "2.5", "is_active": False}, headers=ADMIN)
    assert patched.status_code == 200
    assert patched.json()["price"] == "2.50"

    assert (await db_client.get(url)).json()["code"] == "PRODUCT_NOT_FOUND"
    listed = (await db_client.get("/products")).json()
    assert created["id"] not in [item["id"] for item in listed["items"]]


async def test_missing_product(db_client):
    url = f"/products/{uuid.uuid4()}"
    assert (await db_client.get(url)).status_code == 404
    response = await db_client.patch(url, json={"name": "x"}, headers=ADMIN)
    assert response.status_code == 404
