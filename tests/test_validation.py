"""Pydantic v2 validation contract — 422 with field-level messages.

Money is `Decimal` end-to-end; JSON-serialized as a string. These tests pin
the exact wire format so any drift surfaces immediately.
"""
from __future__ import annotations

import pytest


VALID_EVENT = {
    "eventId": "evt-valid-1",
    "accountId": "acct-1",
    "type": "CREDIT",
    "amount": 10.0,
    "currency": "USD",
    "eventTimestamp": "2026-05-15T14:02:11Z",
}


def _has_message(detail: list[dict], substring: str) -> bool:
    return any(substring in d.get("msg", "") for d in detail)


@pytest.mark.asyncio
async def test_missing_required_fields(gateway_client):
    resp = await gateway_client.post("/events", json={})
    assert resp.status_code == 422
    body = resp.json()
    missing = {tuple(e["loc"][-1:]) for e in body["detail"] if e["type"].startswith("missing")}
    assert ("eventId",) in missing
    assert ("accountId",) in missing
    assert ("type",) in missing
    assert ("amount",) in missing
    assert ("currency",) in missing
    assert ("eventTimestamp",) in missing


@pytest.mark.asyncio
async def test_amount_zero_rejected(gateway_client):
    body = {**VALID_EVENT, "amount": 0}
    resp = await gateway_client.post("/events", json=body)
    assert resp.status_code == 422
    assert _has_message(resp.json()["detail"], "amount must be greater than 0")


@pytest.mark.asyncio
async def test_amount_negative_rejected(gateway_client):
    body = {**VALID_EVENT, "amount": -5}
    resp = await gateway_client.post("/events", json=body)
    assert resp.status_code == 422
    assert _has_message(resp.json()["detail"], "amount must be greater than 0")


@pytest.mark.asyncio
async def test_unknown_type_rejected(gateway_client):
    body = {**VALID_EVENT, "type": "TRANSFER"}
    resp = await gateway_client.post("/events", json=body)
    assert resp.status_code == 422
    assert _has_message(resp.json()["detail"], "type must be CREDIT or DEBIT")


@pytest.mark.asyncio
async def test_bad_timestamp_rejected(gateway_client):
    body = {**VALID_EVENT, "eventTimestamp": "not-a-timestamp"}
    resp = await gateway_client.post("/events", json=body)
    assert resp.status_code == 422
    assert _has_message(
        resp.json()["detail"], "eventTimestamp must be a valid ISO 8601 datetime"
    )


@pytest.mark.asyncio
async def test_valid_event_accepted(gateway_client):
    resp = await gateway_client.post("/events", json=VALID_EVENT)
    assert resp.status_code == 201
    body = resp.json()
    assert body["eventId"] == "evt-valid-1"
    # Decimal-as-string on the wire — `10.0` arrived as float, stored exactly.
    assert body["amount"] == "10.0"


@pytest.mark.asyncio
async def test_amount_accepts_string_input(gateway_client):
    """Accept string-encoded amounts so producers can avoid JSON-float lossiness."""
    body = {**VALID_EVENT, "eventId": "evt-string-amt", "amount": "0.10"}
    resp = await gateway_client.post("/events", json=body)
    assert resp.status_code == 201
    # Exact precision survives: "0.10" → Decimal("0.10") → "0.10" on the wire.
    assert resp.json()["amount"] == "0.10"


@pytest.mark.asyncio
async def test_amount_rejects_nan_and_inf(gateway_client):
    # JSON spec doesn't allow NaN/Inf, but some non-strict parsers emit them.
    # Our validator rejects either way.
    for bad in ("NaN", "Infinity", "-Infinity"):
        body = {**VALID_EVENT, "eventId": f"evt-bad-{bad}", "amount": bad}
        resp = await gateway_client.post("/events", json=body)
        assert resp.status_code == 422, f"should reject amount={bad!r}"
