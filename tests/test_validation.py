"""Pydantic v2 validation contract.

All errors share the standard envelope:

    {
      "error":   {"code": "VALIDATION_ERROR", "message": "...",
                  "details": {"errors": [{"field": "...", "message": "...", "type": "..."}]}},
      "traceId": "..."
    }

Validation failures return HTTP 400 per the assessment spec.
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


def _field_errors(body: dict) -> list[dict]:
    return body["error"]["details"]["errors"]


def _has_message(errors: list[dict], substring: str) -> bool:
    return any(substring in e.get("message", "") for e in errors)


def _has_field_missing(errors: list[dict], field: str) -> bool:
    return any(
        e.get("type", "").startswith("missing") and e.get("field", "").endswith(field)
        for e in errors
    )


@pytest.mark.asyncio
async def test_missing_required_fields(gateway_client):
    resp = await gateway_client.post("/events", json={})
    assert resp.status_code == 400
    body = resp.json()
    assert body["error"]["code"] == "VALIDATION_ERROR"
    assert body["traceId"]
    errors = _field_errors(body)
    for field in ("eventId", "accountId", "type", "amount", "currency", "eventTimestamp"):
        assert _has_field_missing(errors, field), f"missing should be reported for {field}"


# Per-field omission matrix. Catches regressions where one field's `missing`
# error path breaks while the bulk `{}` test still passes.
@pytest.mark.parametrize(
    "omit",
    ["eventId", "accountId", "type", "amount", "currency", "eventTimestamp"],
)
@pytest.mark.asyncio
async def test_each_required_field_missing_individually(gateway_client, omit):
    payload = {k: v for k, v in VALID_EVENT.items() if k != omit}
    resp = await gateway_client.post("/events", json=payload)
    assert resp.status_code == 400
    body = resp.json()
    assert body["error"]["code"] == "VALIDATION_ERROR"
    assert _has_field_missing(_field_errors(body), omit), (
        f"missing-field error for '{omit}' not surfaced; errors={_field_errors(body)}"
    )


@pytest.mark.asyncio
async def test_amount_zero_rejected(gateway_client):
    resp = await gateway_client.post("/events", json={**VALID_EVENT, "amount": 0})
    assert resp.status_code == 400
    assert _has_message(_field_errors(resp.json()), "amount must be greater than 0")


@pytest.mark.asyncio
async def test_amount_negative_rejected(gateway_client):
    resp = await gateway_client.post("/events", json={**VALID_EVENT, "amount": -5})
    assert resp.status_code == 400
    assert _has_message(_field_errors(resp.json()), "amount must be greater than 0")


@pytest.mark.asyncio
async def test_unknown_type_rejected(gateway_client):
    resp = await gateway_client.post("/events", json={**VALID_EVENT, "type": "TRANSFER"})
    assert resp.status_code == 400
    assert _has_message(_field_errors(resp.json()), "type must be CREDIT or DEBIT")


@pytest.mark.asyncio
async def test_bad_timestamp_rejected(gateway_client):
    resp = await gateway_client.post(
        "/events", json={**VALID_EVENT, "eventTimestamp": "not-a-timestamp"},
    )
    assert resp.status_code == 400
    assert _has_message(
        _field_errors(resp.json()),
        "eventTimestamp must be a valid ISO 8601 datetime",
    )


@pytest.mark.asyncio
async def test_valid_event_accepted(gateway_client):
    resp = await gateway_client.post("/events", json=VALID_EVENT)
    assert resp.status_code == 201
    body = resp.json()
    assert body["eventId"] == "evt-valid-1"
    # Decimal-as-string wire format — `10.0` arrived as float, stored exactly.
    assert body["amount"] == "10.0"


@pytest.mark.asyncio
async def test_amount_accepts_string_input(gateway_client):
    """Accept string-encoded amounts so producers can avoid JSON-float lossiness."""
    resp = await gateway_client.post(
        "/events",
        json={**VALID_EVENT, "eventId": "evt-string-amt", "amount": "0.10"},
    )
    assert resp.status_code == 201
    assert resp.json()["amount"] == "0.10"


@pytest.mark.asyncio
async def test_amount_rejects_nan_and_inf(gateway_client):
    # JSON does not allow NaN / Inf; some non-strict parsers emit them anyway.
    for bad in ("NaN", "Infinity", "-Infinity"):
        resp = await gateway_client.post(
            "/events", json={**VALID_EVENT, "eventId": f"evt-bad-{bad}", "amount": bad},
        )
        assert resp.status_code == 400, f"should reject amount={bad!r}"


@pytest.mark.asyncio
async def test_404_uses_standard_envelope(gateway_client):
    resp = await gateway_client.get("/events/does-not-exist")
    assert resp.status_code == 404
    body = resp.json()
    assert body["error"]["code"] == "NOT_FOUND"
    assert body["error"]["message"] == "event not found"
    assert body["traceId"]
