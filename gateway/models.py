"""Pydantic v2 request/response schemas for the Event Gateway.

Money is `decimal.Decimal` end-to-end. JSON-serialized as a string so
parsers that decode numbers as IEEE 754 cannot silently corrupt the value.
This is the standard approach in fintech APIs (Stripe, AWS billing, etc.).
"""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Optional

from pydantic import BaseModel, ConfigDict, Field, field_serializer, field_validator

VALID_EVENT_TYPES: frozenset[str] = frozenset({"CREDIT", "DEBIT"})


class EventCreate(BaseModel):
    # `extra="ignore"` keeps the API tolerant to unknown fields from upstream
    # batch producers; we validate the fields we care about explicitly below.
    model_config = ConfigDict(extra="ignore")

    eventId: str = Field(..., min_length=1)
    accountId: str = Field(..., min_length=1)
    type: str
    amount: Decimal
    currency: str = Field(..., min_length=1)
    eventTimestamp: str
    metadata: Optional[dict[str, Any]] = None

    @field_validator("type")
    @classmethod
    def _validate_type(cls, v: str) -> str:
        # Message matches the spec verbatim so clients see a stable contract.
        if v not in VALID_EVENT_TYPES:
            raise ValueError("type must be CREDIT or DEBIT")
        return v

    @field_validator("amount", mode="before")
    @classmethod
    def _coerce_amount(cls, v: Any) -> Decimal:
        # Route JSON-floats through str() so the binary-float repr (e.g.
        # 0.1 → 0.10000000000000000555) cannot sneak into the Decimal.
        # Explicitly reject NaN / Inf — some non-strict parsers emit them.
        try:
            d = Decimal(str(v)) if isinstance(v, float) else Decimal(v)
        except (InvalidOperation, ValueError, TypeError):
            raise ValueError("amount must be greater than 0")
        if not d.is_finite():
            raise ValueError("amount must be greater than 0")
        if d <= 0:
            raise ValueError("amount must be greater than 0")
        return d

    @field_validator("eventTimestamp")
    @classmethod
    def _validate_timestamp(cls, v: str) -> str:
        # `fromisoformat` accepts the trailing-Z form natively on 3.11+ but
        # the explicit replace keeps the error path consistent across versions.
        try:
            datetime.fromisoformat(v.replace("Z", "+00:00"))
        except (ValueError, TypeError):
            raise ValueError("eventTimestamp must be a valid ISO 8601 datetime")
        return v

    @field_serializer("amount")
    def _serialize_amount(self, v: Decimal) -> str:
        return format(v, "f")
