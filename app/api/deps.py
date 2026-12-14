import hmac
import uuid

from fastapi import Header

from app.api.errors import APIError
from app.config import get_settings


def get_user_id(x_user_id: str | None = Header(default=None)) -> str:
    """The canonical lowercase form, used everywhere from here on (spec §7).

    Whether the user exists is checked against `users:known` on the order path (week 2).
    """
    if not x_user_id:
        raise APIError(401, "UNKNOWN_USER", "Missing or unknown X-User-Id.")
    try:
        return str(uuid.UUID(x_user_id))
    except ValueError:
        raise APIError(400, "VALIDATION_ERROR", "X-User-Id must be a UUID.") from None


def require_admin(x_admin_key: str | None = Header(default=None)) -> None:
    expected = get_settings().admin_api_key
    # Bytes: compare_digest refuses non-ASCII strings.
    given = (x_admin_key or "").encode()
    if not hmac.compare_digest(given, expected.encode()) or not expected:
        raise APIError(401, "INVALID_ADMIN_KEY", "Missing or wrong X-Admin-Key.")
