# Event Ledger

Two Python microservices that ingest financial transaction events from upstream
systems that are not perfectly synchronized, so events can arrive **out of
order** and **more than once**. The system handles both correctly, computes
account balances, degrades gracefully when a service is unavailable, and ships
with distributed tracing, metrics, structured logs, and health checks.

[![CI](https://github.com/parikshit06reddy-cloud/event-ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/parikshit06reddy-cloud/event-ledger/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Tests](https://img.shields.io/badge/tests-58%20passing-brightgreen.svg)](#testing)

## Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Screenshots](#screenshots)
- [Quickstart](#quickstart)
- [API](#api)
- [Testing](#testing)
- [Design decisions and trade-offs](#design-decisions-and-trade-offs)
- [Observability](#observability)
- [Project layout](#project-layout)
- [AI use statement](#ai-use-statement)
- [License](#license)
- [Author](#author)

## Overview

A public **Event Gateway** validates and records events, then synchronously
forwards each one to an internal **Account Service** that keeps per-account
balances. The two services are independent processes with their own SQLite
database and no shared code; they communicate only over HTTP.

Correctness rests on database-enforced idempotency (`PRIMARY KEY(event_id)`) and
`decimal.Decimal` money handling. Resilience rests on a layered timeout, retry,
and circuit-breaker client. Observability comes from OpenTelemetry (W3C
`traceparent`), Prometheus metrics, structured JSON logs, and health probes.

**Stack:** Python 3.11, FastAPI, Pydantic v2, `aiosqlite` (SQLite WAL), `httpx`,
`tenacity`, OpenTelemetry, `prometheus-client`, `structlog`.

**Capabilities:**

- Idempotent ingestion: a duplicate `eventId` returns the original record (HTTP 200), enforced by the DB primary key.
- Out-of-order handling: events are returned and processed in `eventTimestamp` order, normalized to UTC so mixed offsets still sort correctly.
- Balance: CREDIT minus DEBIT, materialized per write so reads are O(1).
- Two services with separate storage and no cross-imports.
- Distributed tracing: W3C `traceparent` propagated across the hop, plus a legacy `X-Trace-ID` correlation header.
- Observability: JSON logs with trace IDs, `/health` (200/503), and `/metrics` (JSON) plus `/prometheus` (text).
- Graceful degradation: a clean 503 (or an opt-in 202 with outbox replay) when the downstream is unavailable; reads keep working.

## Architecture

```mermaid
flowchart TD
    Client -->|"HTTP (X-Trace-ID)"| Gateway["Event Gateway :8000"]
    Gateway -->|"events + outbox"| GatewayDB[("gateway.db (SQLite WAL)")]
    Gateway -->|"HTTP: timeout, retry, circuit breaker, traceparent"| AccountService["Account Service :8001"]
    AccountService -->|"transactions + accounts"| AccountDB[("account.db (SQLite WAL)")]
    Gateway -.->|"OTLP spans (optional)"| Jaeger[("Jaeger UI :16686")]
    AccountService -.->|"OTLP spans (optional)"| Jaeger
```

The only synchronous dependency is Gateway to Account Service: `POST
/accounts/{id}/transactions` on a write and `GET /accounts/{id}/balance` on the
balance proxy. Each service stores data locally in WAL-mode SQLite. There is no
shared database and no shared Python package.

## Screenshots

Passing test suite:

![Test suite passing](assets/tests.png)

Event Gateway API (Swagger UI):

![Gateway Swagger UI](assets/swagger-gateway.png)

A CREDIT then DEBIT, then the resulting balance through the gateway proxy:

![Demo flow and balance](assets/demo.png)

Distributed trace in Jaeger, showing one request spanning both services:

![Jaeger distributed trace](assets/jaeger-trace.png)

Prometheus metrics from the gateway:

![Prometheus metrics](assets/prometheus.png)

## Quickstart

### Prerequisites

- Docker and Docker Compose (recommended), or Python 3.11+ for local runs.

### Run with Docker

```bash
docker compose up --build
```

The gateway starts only after the account-service reports healthy
(`depends_on: condition: service_healthy`). Submit a credit:

```bash
curl -s -X POST http://localhost:8000/events \
  -H "Content-Type: application/json" \
  -H "X-Trace-ID: demo-trace-1" \
  -d '{
    "eventId": "evt-001",
    "accountId": "acct-123",
    "type": "CREDIT",
    "amount": "150.00",
    "currency": "USD",
    "eventTimestamp": "2026-05-15T14:02:11Z",
    "metadata": {"source": "mainframe-batch", "batchId": "B-9042"}
  }' | jq .
```

Submit a debit, then read the balance through the public gateway:

```bash
curl -s -X POST http://localhost:8000/events \
  -H "Content-Type: application/json" \
  -d '{"eventId":"evt-002","accountId":"acct-123","type":"DEBIT","amount":"30.00","currency":"USD","eventTimestamp":"2026-05-15T15:10:00Z"}' | jq .

curl -s http://localhost:8000/accounts/acct-123/balance | jq .
# {"accountId":"acct-123","balance":"120.00"}
```

List events (always chronological, even after out-of-order ingest):

```bash
curl -s "http://localhost:8000/events?account=acct-123" | jq .
```

### Run with Jaeger (trace visualization)

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4318 \
  docker compose --profile tracing up --build
```

Open <http://localhost:16686>, pick service `event-gateway`, and view a trace
that crosses both services.

### Run with the async-fallback outbox

```bash
OUTBOX_FALLBACK_ENABLED=true docker compose up --build
```

When the Account Service is down, `POST /events` returns **202 Accepted** and a
background worker replays the queued event once the breaker closes.

### Run locally (no Docker)

```bash
python -m venv .venv && source .venv/bin/activate

# Account Service
pip install -r account_service/requirements.txt
DATABASE_PATH=./account.db uvicorn account_service.main:app --port 8001

# Event Gateway (separate terminal)
pip install -r gateway/requirements.txt
DATABASE_PATH=./gateway.db ACCOUNT_SERVICE_URL=http://localhost:8001 \
  uvicorn gateway.main:app --port 8000
```

## API

### Event Gateway (port 8000)

| Method | Path | Description |
|---|---|---|
| POST | `/events` | Ingest an event (idempotent); forwards to the Account Service. |
| GET | `/events/{event_id}` | Fetch one stored event (gateway-local). |
| GET | `/events?account=...` | List an account's events in chronological order. |
| GET | `/accounts/{id}/balance` | Balance proxy through the resilience stack. |
| GET | `/health` | 200 healthy / 503 degraded. |
| GET | `/metrics`, `/prometheus` | JSON and Prometheus metrics. |

### Account Service (port 8001)

| Method | Path | Description |
|---|---|---|
| POST | `/accounts/{id}/transactions` | Apply a transaction (idempotent) and update the balance. |
| GET | `/accounts/{id}/balance` | Materialized balance (O(1)). |
| GET | `/accounts/{id}` | Balance plus recent transactions. |
| GET | `/health`, `/metrics`, `/prometheus` | Probes and metrics. |

Every non-2xx response uses one envelope:

```json
{
  "error": {"code": "STABLE_MACHINE_CODE", "message": "Human-readable.", "details": {}},
  "traceId": "the X-Trace-ID for this request"
}
```

Stable codes: `VALIDATION_ERROR` (400), `NOT_FOUND` (404), `ACCOUNT_ID_MISMATCH`
(400), `RATE_LIMIT_EXCEEDED` (429), `ACCOUNT_SERVICE_UNAVAILABLE` (503),
`INTERNAL_ERROR` (500).

## Testing

```bash
pip install -r gateway/requirements.txt   # includes pytest + asgi-lifespan
pytest tests/ -v                           # 58 passing
```

Tests boot both apps in-process and link them over an ASGI transport, so real
HTTP semantics are exercised without Docker or port binding. Pluggable transports
simulate outages, timeouts, and 4xx responses. Coverage includes idempotency
(including concurrent duplicates), out-of-order ordering across mixed timezone
offsets, balance correctness and Decimal precision, the breaker state machine,
the no-retry-on-4xx guarantee, rate limiting and memory bounds, the outbox and
its dead-letter path, trace propagation, and a consumer-driven contract.

```bash
pytest tests/ -v -m "not integration"   # skip the slowest end-to-end test
ruff check gateway/ account_service/ tests/
```

## Design decisions and trade-offs

- **Money is `decimal.Decimal`, serialized as a JSON string.** Floats cannot represent values like 0.10 exactly, so storing money as float in a ledger is a bug. Input accepts a JSON number or string (floats are routed through `str()` so binary-float artifacts cannot leak in), values persist as TEXT, arithmetic is done in Python Decimal, and the wire form is a string.
- **Idempotency is anchored in the database.** Both services use `PRIMARY KEY(event_id)` and catch `IntegrityError`. The application-level precheck is a fast path; the guarantee comes from the DB, which also covers two concurrent duplicates.
- **Call downstream, then persist locally.** The gateway inserts an event only after the Account Service accepts it, so a failure leaves the gateway DB clean and the client can safely resubmit the same `eventId`.
- **Balance is materialized.** The Account Service keeps a running `accounts.balance` updated inside the same `BEGIN IMMEDIATE` transaction as the insert, so reads are O(1) and concurrent inserters cannot interleave the read-modify-write. `recompute_balance` provides an O(n) reconciliation path.
- **Ordering uses a normalized UTC key.** Producers may send mixed timezone offsets, so each row stores a normalized UTC sort key and listings order by it; the raw client timestamp is still echoed verbatim.
- **`/health` returns 503 when degraded** so Docker and k8s probes can act on it.
- **No cross-service Python imports.** Shared concerns (error envelope, observability, metrics, models) are duplicated on purpose so each service is independently deployable.
- **Rate limiting on writes only**, backed by an in-memory token bucket with bounded memory; a multi-replica deployment would swap the store for Redis with the same middleware contract.
- **Outbox is opt-in.** The default matches the spec (503 on outage); enabling it makes the gateway an eventually-consistent receiver (202, persist, replay).

### Why timeout, retry, and circuit breaker together

The gateway has one synchronous dependency, and no single resilience pattern
covers every failure. A **timeout** stops the gateway from hanging on a slow
dependency. **Retry with backoff and jitter** smooths over transient blips
without synchronizing a thundering herd, but retry alone turns a real outage into
a gateway outage as every request burns its full budget. The **circuit breaker**
fixes that: after a few consecutive failures it stops calling for a cool-down and
fails fast, then allows a single probe to decide whether to recover.

The three are layered with the breaker outermost (it decides whether to call at
all), then retry, then a per-attempt timeout. Retries are restricted to transport
errors, so a downstream 4xx fails fast instead of being amplified (pinned by
[tests/test_no_retry_on_4xx.py](tests/test_no_retry_on_4xx.py)). Because the
Account Service is idempotent on `eventId`, a retry-induced double call can never
double-apply a debit.

## Observability

| Concern | Implementation |
|---|---|
| Tracing | OpenTelemetry with FastAPI and httpx auto-instrumentation. `traceparent` propagates per W3C Trace Context; the legacy `X-Trace-ID` is honored and attached to each span. OTLP/HTTP export is configurable via `OTEL_EXPORTER_OTLP_ENDPOINT`. |
| Logs | `structlog` JSON on every line, carrying `service_name`, `log_level`, `timestamp`, `trace_id`, and `otel_trace_id`. Bound per-request via token-based contextvars so nested in-process calls keep the right service context. |
| Health | `GET /health` returns 200 when the local DB is reachable, 503 otherwise. |
| Metrics | `GET /metrics` (JSON) and `GET /prometheus` (text): request and error counts, a latency histogram, plus circuit-breaker state, retry attempts, idempotency hits, and outbox gauges. |

## Project layout

```
.
├── gateway/                 # Event Gateway service
│   ├── main.py              # FastAPI app, routes, lifespan, wiring
│   ├── models.py            # Pydantic schemas (Decimal money)
│   ├── database.py          # aiosqlite (events + outbox)
│   ├── account_client.py    # timeout + retry + circuit breaker
│   ├── outbox.py            # async-fallback replay worker
│   ├── rate_limit.py        # bounded token-bucket middleware
│   ├── observability.py     # OTel + structlog + middleware
│   ├── metrics.py           # JSON + Prometheus exposers
│   ├── errors.py            # standard error envelope
│   └── Dockerfile
├── account_service/         # Account Service (mirrors the shared modules)
│   ├── main.py              # routes + lifespan
│   ├── database.py          # transactions + materialized balance
│   └── ...
├── tests/                   # in-process two-service test suite
├── docker-compose.yml
├── pyproject.toml           # ruff + pytest config
├── AI_USAGE.md
└── LICENSE
```

## AI use statement

This project was built with AI-assisted development tools (Cursor with Anthropic
Claude) used for scaffolding, tests, refactoring, and documentation. I directed
the architecture and all design decisions, reviewed and validated every line, and
take full responsibility for the result. Full statement: [AI_USAGE.md](AI_USAGE.md).

## License

[MIT](LICENSE).

## Author

Parikshit Reddy
