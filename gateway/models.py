"""Pydantic v2 request/response schemas for the Event Gateway.

Money is `decimal.Decimal`, serialized as a JSON string so IEEE-754 parsers
can't silently corrupt it. This is the common approach for money APIs.
"""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Optional

from pydantic import BaseModel, ConfigDict, Field, field_serializer, field_validator

VALID_EVENT_TYPES: frozenset[str] = frozenset({"CREDIT", "DEBIT"})


class EventCreate(BaseModel):
    # extra="ignore": tolerate unknown fields from upstream batch producers.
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
        if v not in VALID_EVENT_TYPES:
            raise ValueError("type must be CREDIT or DEBIT")
        return v

    @field_validator("amount", mode="before")
    @classmethod
    def _coerce_amount(cls, v: Any) -> Decimal:
        # Route JSON floats through str() so binary-float artifacts can't enter
        # the Decimal; reject NaN/Inf, which some non-strict parsers emit.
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
