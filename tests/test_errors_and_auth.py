"""No database needed: every request here is refused before the first query."""

import pytest

from app.api.deps import get_user_id
from app.api.errors import APIError
from tests.conftest import ADMIN_KEY

ADMIN = {"X-Admin-Key": ADMIN_KEY}
PRODUCT = {
    "name": "Ticket",
    "price": "10.00",
    "sale_starts_at": "2026-12-20T12:00:00Z",
    "quantity": 5,
}


def test_user_id_is_normalised_to_lowercase():
    upper = "3FA85F64-5717-4562-B3FC-2C963F66AFA6"
    assert get_user_id(upper) == upper.lower()


@pytest.mark.parametrize(
    ("header", "status", "code"),
    [(None, 401, "UNKNOWN_USER"), ("", 401, "UNKNOWN_USER"), ("abc", 400, "VALIDATION_ERROR")],
)
def test_bad_user_id(header, status, code):
    with pytest.raises(APIError) as error:
        get_user_id(header)
    assert (error.value.status_code, error.value.code) == (status, code)


@pytest.mark.parametrize(
    "headers", [{}, {"X-Admin-Key": "wrong"}, {"X-Admin-Key": "khóa".encode("latin-1")}]
)
async def test_admin_key_required(client, headers):
    response = await client.post("/products", json=PRODUCT, headers=headers)
    assert response.status_code == 401
    assert response.json()["code"] == "INVALID_ADMIN_KEY"


@pytest.mark.parametrize(
    "change",
    [
        {"price": "-1"},
        {"price": "1.005"},
        {"quantity": -1},
        {"name": "  "},
        {"sale_starts_at": "2026-12-20T12:00:00"},  # no time zone
        {"unknown": 1},
    ],
)
async def test_validation_errors_are_400(client, change):
    response = await client.post("/products", json=PRODUCT | change, headers=ADMIN)
    assert response.status_code == 400
    assert response.json()["code"] == "VALIDATION_ERROR"


async def test_patch_rejects_null(client):
    response = await client.patch(
        "/products/9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d", json={"price": None}, headers=ADMIN
    )
    assert response.status_code == 400


async def test_unknown_route_has_a_code(client):
    response = await client.get("/nope")
    assert response.status_code == 404
    assert response.json()["code"] == "NOT_FOUND"
