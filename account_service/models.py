"""Pydantic v2 schemas for the Account Service.

Money is `decimal.Decimal` end-to-end; serialized as a JSON string. Same
contract as the Gateway — defense in depth, not duplication.
"""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Optional

from pydantic import BaseModel, ConfigDict, Field, field_serializer, field_validator


VALID_EVENT_TYPES: frozenset[str] = frozenset({"CREDIT", "DEBIT"})


class TransactionCreate(BaseModel):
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
        try:
            if isinstance(v, float):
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
        try:
            datetime.fromisoformat(v.replace("Z", "+00:00"))
        except (ValueError, TypeError):
            raise ValueError("eventTimestamp must be a valid ISO 8601 datetime")
        return v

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
