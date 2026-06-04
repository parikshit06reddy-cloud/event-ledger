"""Health endpoints — exact shape, healthy=200, degraded=503."""
from __future__ import annotations

from datetime import datetime

import pytest


REQUIRED_KEYS = {"status", "service", "timestamp", "checks"}


@pytest.mark.asyncio
async def test_gateway_health_healthy(gateway_client):
    resp = await gateway_client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert REQUIRED_KEYS.issubset(body.keys())
    assert body["service"] == "event-gateway"
    assert body["status"] == "healthy"
    assert body["checks"]["database"] == "ok"
    datetime.fromisoformat(body["timestamp"].replace("Z", "+00:00"))


@pytest.mark.asyncio
async def test_account_service_health_healthy(account_client):
    resp = await account_client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert REQUIRED_KEYS.issubset(body.keys())
    assert body["service"] == "account-service"
    assert body["status"] == "healthy"
    assert body["checks"]["database"] == "ok"


@pytest.mark.asyncio
async def test_gateway_health_degraded_returns_503(gateway_client, gateway_app, monkeypatch):
    """When the DB check fails, /health MUST return HTTP 503 so Docker / k8s
    probes detect the failure. Returning 200 with `"status": "degraded"` in the
    body would defeat the purpose of having a health endpoint at all."""

    async def broken_check() -> str:
        return "error: simulated database outage"

    monkeypatch.setattr(gateway_app.state.db, "health_check", broken_check)
    resp = await gateway_client.get("/health")
    assert resp.status_code == 503
    body = resp.json()
    assert body["status"] == "degraded"
    assert "simulated database outage" in body["checks"]["database"]


@pytest.mark.asyncio
async def test_account_health_degraded_returns_503(account_client, account_app, monkeypatch):
    async def broken_check() -> str:
        return "error: simulated"

    monkeypatch.setattr(account_app.state.db, "health_check", broken_check)
    resp = await account_client.get("/health")
    assert resp.status_code == 503
    assert resp.json()["status"] == "degraded"
