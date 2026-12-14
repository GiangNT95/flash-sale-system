"""Every error is `{ "code", "message", ... }` (spec §7). Validation errors are 400."""

import logging
import random

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from redis.exceptions import RedisError
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from starlette.exceptions import HTTPException

logger = logging.getLogger(__name__)


class APIError(Exception):
    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        headers: dict[str, str] | None = None,
        **extra: object,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.headers = headers
        self.extra = extra


def product_not_found() -> APIError:
    return APIError(404, "PRODUCT_NOT_FOUND", "No such product.")


def _retry_after() -> dict[str, str]:
    return {"Retry-After": str(random.randint(1, 3))}  # randomised so retries spread out


def service_unavailable() -> APIError:
    return APIError(
        503,
        "SERVICE_UNAVAILABLE",
        "The service is temporarily unavailable. Retry the same request.",
        headers=_retry_after(),
    )


def stock_not_ready() -> APIError:
    return APIError(
        503,
        "STOCK_NOT_READY",
        "Stock is loading. Retry the same request.",
        headers=_retry_after(),
    )


def error_response(
    status_code: int,
    code: str,
    message: str,
    headers: dict[str, str] | None = None,
    **extra: object,
) -> JSONResponse:
    body = {"code": code, "message": message, **extra}
    return JSONResponse(jsonable_encoder(body), status_code=status_code, headers=headers)


def _service_unavailable() -> JSONResponse:
    error = service_unavailable()
    return error_response(error.status_code, error.code, error.message, error.headers)


async def _redis_error(_: Request, exc: RedisError) -> JSONResponse:
    logger.warning("redis unavailable: %r", exc)
    return _service_unavailable()


async def _api_error(_: Request, exc: APIError) -> JSONResponse:
    return error_response(exc.status_code, exc.code, exc.message, exc.headers, **exc.extra)


async def _validation_error(_: Request, exc: RequestValidationError) -> JSONResponse:
    errors = [
        {"field": ".".join(str(part) for part in error["loc"]), "message": error["msg"]}
        for error in exc.errors()
    ]
    return error_response(400, "VALIDATION_ERROR", "The request is not valid.", errors=errors)


async def _http_error(_: Request, exc: HTTPException) -> JSONResponse:
    codes = {400: "VALIDATION_ERROR", 404: "NOT_FOUND", 405: "METHOD_NOT_ALLOWED"}
    return error_response(
        exc.status_code, codes.get(exc.status_code, "HTTP_ERROR"), str(exc.detail), exc.headers
    )


async def _db_unavailable(_: Request, exc: Exception) -> JSONResponse:
    logger.warning("database unavailable: %r", exc)
    return _service_unavailable()


async def _db_error(_: Request, exc: DBAPIError) -> JSONResponse:
    if exc.connection_invalidated:
        return await _db_unavailable(_, exc)
    logger.error("database error", exc_info=exc)
    return error_response(500, "INTERNAL_ERROR", "Unexpected error.")


def register_error_handlers(app: FastAPI) -> None:
    app.add_exception_handler(APIError, _api_error)
    # Includes OOM from `noeviction`: refused before anything is reserved.
    app.add_exception_handler(RedisError, _redis_error)
    app.add_exception_handler(RequestValidationError, _validation_error)
    app.add_exception_handler(HTTPException, _http_error)
    app.add_exception_handler(PoolTimeoutError, _db_unavailable)
    app.add_exception_handler(OperationalError, _db_unavailable)
    app.add_exception_handler(InterfaceError, _db_unavailable)
    # asyncpg raises a plain OSError when the server cannot be reached at all.
    app.add_exception_handler(OSError, _db_unavailable)
    app.add_exception_handler(DBAPIError, _db_error)
