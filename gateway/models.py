"""Pydantic v2 request/response schemas for the Event Gateway.

Money is stored and computed as `decimal.Decimal` end-to-end — never `float`.
On the wire we serialize Decimal as a JSON string so 0.10 + 0.20 cannot round to
0.30000000000000004 the moment a parser touches the value. This is the
industry-standard approach for financial ledgers (Stripe, AWS billing, etc.).
"""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Optional

from pydantic import BaseModel, ConfigDict, Field, field_serializer, field_validator


VALID_EVENT_TYPES: frozenset[str] = frozenset({"CREDIT", "DEBIT"})


class EventCreate(BaseModel):
    # `extra="ignore"` keeps the API tolerant to unknown fields from upstream batch
    # producers; we validate the fields we care about explicitly below.
    model_config = ConfigDict(extra="ignore")

    eventId: str = Field(..., min_length=1)
    accountId: str = Field(..., min_length=1)
    type: str
    # Accept JSON number OR string — both coerce to Decimal losslessly when the
    # input is JSON. Decimal(float) is forbidden by the validator below to prevent
    # accidental binary-float precision loss.
    amount: Decimal
    currency: str = Field(..., min_length=1)
    eventTimestamp: str
    metadata: Optional[dict[str, Any]] = None

    @field_validator("type")
    @classmethod
    def _validate_type(cls, v: str) -> str:
        # Error message matches the spec verbatim so clients see a stable contract.
        if v not in VALID_EVENT_TYPES:
            raise ValueError("type must be CREDIT or DEBIT")
        return v

    @field_validator("amount", mode="before")
    @classmethod
    def _coerce_amount(cls, v: Any) -> Decimal:
        # Reject inf / NaN explicitly — Decimal accepts them otherwise.
        try:
            if isinstance(v, float):
                # JSON numbers always arrive as float — we route through `str` so
                # the binary-float artefacts don't sneak into the Decimal.
                d = Decimal(str(v))
            else:
                d = Decimal(v)
        except (InvalidOperation, ValueError, TypeError):
            raise ValueError("amount must be greater than 0")
        if not d.is_finite():
            raise ValueError("amount must be greater than 0")
        return d

    @field_validator("amount")
    @classmethod
    def _validate_amount(cls, v: Decimal) -> Decimal:
        if v <= 0:
            raise ValueError("amount must be greater than 0")
        return v

    @field_validator("eventTimestamp")
    @classmethod
    def _validate_timestamp(cls, v: str) -> str:
        # Accept the trailing-Z form ("2026-05-15T14:02:11Z") which fromisoformat
        # only handles natively from 3.11+; explicit replace keeps the error message
        # consistent across minor versions.
        try:
            datetime.fromisoformat(v.replace("Z", "+00:00"))
        except (ValueError, TypeError):
            raise ValueError("eventTimestamp must be a valid ISO 8601 datetime")
        return v

    @field_serializer("amount")
    def _serialize_amount(self, v: Decimal) -> str:
        # JSON string — never lossy. Clients reparse with their own arbitrary-precision
        # library (Decimal in Python, BigDecimal in Java, decimal.js in JS).
        return format(v, "f")


class EventResponse(BaseModel):
    eventId: str
    accountId: str
    type: str
    amount: Decimal
    currency: str
    eventTimestamp: str
    metadata: Optional[dict[str, Any]] = None

    @field_serializer("amount")
    def _serialize_amount(self, v: Decimal) -> str:
        return format(v, "f")


class BalanceResponse(BaseModel):
    accountId: str
    balance: Decimal
    currency: Optional[str] = None

    @field_serializer("balance")
    def _serialize_balance(self, v: Decimal) -> str:
        return format(v, "f")


class HealthResponse(BaseModel):
    status: str
    service: str
    timestamp: str
    checks: dict[str, str]
