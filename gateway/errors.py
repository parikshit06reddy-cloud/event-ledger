"""Standard error envelope and FastAPI exception handlers.

Every non-2xx response (4xx / 5xx) returned by the gateway shares this shape:

    {
      "error": {
        "code":    "STABLE_MACHINE_CODE",
        "message": "Human readable description.",
        "details": { ... optional structured context ... }
      },
      "traceId": "<X-Trace-ID from the request>"
    }

Clients can rely on `error.code` for branching, `error.message` for display,
`error.details` for field-level information (validation errors etc.), and
`traceId` for support tickets.
"""
from __future__ import annotations

from typing import Any, Optional

import structlog
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

logger = structlog.get_logger()


def _trace_id(request: Request) -> str:
    return getattr(request.state, "trace_id", "") or ""


def build_error(
    *,
    status_code: int,
    code: str,
    message: str,
    trace_id: str,
    details: Optional[dict[str, Any]] = None,
    headers: Optional[dict[str, str]] = None,
) -> JSONResponse:
    """Construct the standard error response."""
    error: dict[str, Any] = {"code": code, "message": message}
    if details is not None:
        error["details"] = details
    body: dict[str, Any] = {"error": error, "traceId": trace_id}
    return JSONResponse(status_code=status_code, content=body, headers=headers)


# Domain-specific error codes. Centralized so client integrations can pin a
# stable enum.
class ErrorCode:
    VALIDATION_ERROR = "VALIDATION_ERROR"
    NOT_FOUND = "NOT_FOUND"
    ACCOUNT_SERVICE_UNAVAILABLE = "ACCOUNT_SERVICE_UNAVAILABLE"
    RATE_LIMIT_EXCEEDED = "RATE_LIMIT_EXCEEDED"
    INTERNAL_ERROR = "INTERNAL_ERROR"


def install_exception_handlers(app: FastAPI) -> None:
    """Register handlers so HTTPExceptions, validation errors, and uncaught
    exceptions all surface using the standard envelope."""

    @app.exception_handler(RequestValidationError)
    async def _validation_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
        errors = [
            {
                "field": ".".join(str(p) for p in err.get("loc", ())),
                "message": err.get("msg", ""),
                "type": err.get("type", ""),
            }
            for err in exc.errors()
        ]
        # HTTP 400 per the assessment spec — the request body is syntactically
        # well-formed JSON but fails our domain validation. (FastAPI's default
        # is 422; we override it for spec compliance.)
        return build_error(
            status_code=400,
            code=ErrorCode.VALIDATION_ERROR,
            message="One or more fields failed validation.",
            trace_id=_trace_id(request),
            details={"errors": errors},
        )

    @app.exception_handler(StarletteHTTPException)
    async def _http_handler(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        code_map = {404: ErrorCode.NOT_FOUND}
        code = code_map.get(exc.status_code, f"HTTP_{exc.status_code}")
        return build_error(
            status_code=exc.status_code,
            code=code,
            message=str(exc.detail) if exc.detail else "",
            trace_id=_trace_id(request),
            headers=exc.headers,
        )

    @app.exception_handler(Exception)
    async def _unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
        # Log the full stack trace internally; clients see only the standard
        # envelope with a generic code + the trace id so they can file tickets.
        logger.exception("unhandled_exception", path=request.url.path, error=str(exc))
        return build_error(
            status_code=500,
            code=ErrorCode.INTERNAL_ERROR,
            message="An unexpected internal error occurred.",
            trace_id=_trace_id(request),
        )
