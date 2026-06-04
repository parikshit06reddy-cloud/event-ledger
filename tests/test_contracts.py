"""Consumer-driven contract tests between gateway (consumer) and account-service (provider).

Light-weight Pact-flavored contract: a single JSON document declares the
endpoints the gateway depends on, the request shape it sends, and the
response shape it expects. Both sides validate against it.

Why not real Pact? The dependency footprint of `pact-python` is heavy for a
take-home, and the value here is the *idea* of versioned contracts on the
wire — not the specific Pact tooling.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

CONTRACT_PATH = Path(__file__).parent / "contracts" / "account_service.contract.json"


def _load_contract() -> dict[str, Any]:
    return json.loads(CONTRACT_PATH.read_text())


def _matches_required(obj: dict[str, Any], required: list[str]) -> bool:
    return all(field in obj for field in required)


VALID_TX = {
    "eventId": "evt-contract-1",
    "accountId": "acct-contract",
    "type": "CREDIT",
    "amount": "150.00",
    "currency": "USD",
    "eventTimestamp": "2026-05-15T14:02:11Z",
}


@pytest.mark.contract
@pytest.mark.asyncio
async def test_apply_transaction_response_matches_contract(account_client):
    """Provider side: account-service's 201 response shape conforms to the contract."""
    contract = _load_contract()
    schema = contract["endpoints"]["applyTransaction"]["responses"]["201"]

    resp = await account_client.post(
        f"/accounts/{VALID_TX['accountId']}/transactions", json=VALID_TX
    )
    assert resp.status_code == 201
    body = resp.json()
    assert _matches_required(body, schema["required"]), (
        f"missing required fields: have {sorted(body)}, want {sorted(schema['required'])}"
    )
    # `amount` MUST be a string per the contract (Decimal-as-string).
    assert isinstance(body["amount"], str), (
        f"contract violation: amount must be string, got {type(body['amount']).__name__}"
    )
    # And it MUST round-trip cleanly as Decimal.
    from decimal import Decimal

    assert Decimal(body["amount"]) == Decimal("150.00")


@pytest.mark.contract
@pytest.mark.asyncio
async def test_get_balance_response_matches_contract(account_client):
    contract = _load_contract()
    schema = contract["endpoints"]["getBalance"]["responses"]["200"]

    # Seed a transaction so balance is non-zero.
    await account_client.post(
        f"/accounts/{VALID_TX['accountId']}/transactions",
        json={**VALID_TX, "eventId": "evt-contract-bal-seed"},
    )
    resp = await account_client.get(f"/accounts/{VALID_TX['accountId']}/balance")
    assert resp.status_code == 200
    body = resp.json()
    assert _matches_required(body, schema["required"])
    assert isinstance(body["balance"], str), "balance must be Decimal-as-string"


@pytest.mark.contract
@pytest.mark.asyncio
async def test_account_id_mismatch_returns_standard_envelope(account_client):
    """Provider hardening: a body whose `accountId` disagrees with the URL
    path returns the standard error envelope with a stable, machine-readable code."""
    resp = await account_client.post(
        "/accounts/acct-from-url/transactions",
        json={**VALID_TX, "accountId": "acct-from-body"},
    )
    assert resp.status_code == 422
    body = resp.json()
    assert body["error"]["code"] == "ACCOUNT_ID_MISMATCH"
    assert body["traceId"]


@pytest.mark.contract
@pytest.mark.asyncio
async def test_consumer_sends_request_matching_contract(gateway_client, account_client):
    """Consumer side: the gateway sends an Account Service request whose body
    conforms to the contract's `requestBody` schema. We check by submitting via
    the gateway and inspecting the resulting transaction on the account side."""
    contract = _load_contract()
    request_schema = contract["endpoints"]["applyTransaction"]["requestBody"]

    await gateway_client.post(
        "/events",
        json={
            "eventId": "evt-contract-consumer-1",
            "accountId": "acct-contract-consumer",
            "type": "DEBIT",
            "amount": "5.25",
            "currency": "USD",
            "eventTimestamp": "2026-05-15T14:02:11Z",
        },
    )
    # Fetch what the account-service actually stored.
    acct = await account_client.get("/accounts/acct-contract-consumer")
    assert acct.status_code == 200
    body = acct.json()
    tx = body["recentTransactions"][0]
    # The stored transaction has every field the contract requires of the *request*.
    for field in request_schema["required"]:
        assert field in tx, f"contract violation: missing {field}"
