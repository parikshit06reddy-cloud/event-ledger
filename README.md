# Event Ledger

Two Python microservices that ingest financial transaction events from
upstream systems which are not perfectly synchronized — so events may arrive
**out of order** and may be **delivered more than once**. The system handles
both correctly, degrades gracefully when either service is unavailable, and
ships with production-grade observability (OpenTelemetry, Prometheus,
structured JSON logs).

---

## Architecture

```
                        ┌──────────────────────────────────┐
                        │   Event Gateway (port 8000)      │ public
   Client ──HTTP──▶     │   POST /events                   │
                        │   GET  /events/{id}              │
                        │   GET  /events?account=...       │
                        │   GET  /accounts/{id}/balance    │   ←── proxy
                        │   GET  /health   (200 / 503)     │
                        │   GET  /metrics  (JSON)          │
                        │   GET  /prometheus (text)        │
                        │   Rate-limit: 120 rpm (POST)     │
                        │   Outbox replay worker (opt-in)  │
                        └────────────┬─────────────────────┘
                                     │  HTTP (sync)
                                     │  Timeout 3s
                                     │  Retry x3 + jitter
                                     │  Circuit Breaker
                                     │  W3C traceparent + X-Trace-ID
                                     ▼
                        ┌──────────────────────────────────┐
                        │  Account Service (port 8001)     │ internal
                        │  POST /accounts/.../transactions │
                        │  GET  /accounts/.../balance      │
                        │  GET  /accounts/{id}             │
                        │  GET  /health   (200 / 503)      │
                        │  GET  /metrics  (JSON)           │
                        │  GET  /prometheus (text)         │
                        └──────────────────────────────────┘

   gateway.db  (SQLite + WAL, gateway-local)   account.db  (SQLite + WAL, account-local)
   ─ events ─────────────────────────────       ─ transactions ──────────────────────
   ─ outbox (pending replay queue) ──────       
                                     │
                                     │  spans via OTLP/HTTP (optional)
                                     ▼
                        ┌──────────────────────────────────┐
                        │   Jaeger (compose profile)       │
                        │   http://localhost:16686         │
                        └──────────────────────────────────┘
```

Two independently runnable Python processes, each with its own SQLite file in
WAL mode. Zero shared state, zero shared DB, zero cross-imports between the
service packages.

---

## Prerequisites

- Docker + Docker Compose (recommended), OR
- Python 3.11+ for local development.

---

## Quick start

### Plain (just the two services)

```bash
docker compose up --build
```

The gateway boots only after the account-service `/health` reports healthy
(via `depends_on: condition: service_healthy`). Submit a credit:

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

Submit a debit:

```bash
curl -s -X POST http://localhost:8000/events \
  -H "Content-Type: application/json" \
  -d '{
    "eventId": "evt-002",
    "accountId": "acct-123",
    "type": "DEBIT",
    "amount": "30.00",
    "currency": "USD",
    "eventTimestamp": "2026-05-15T15:10:00Z"
  }' | jq .
```

Query the balance through the **public** gateway (recommended):

```bash
curl -s http://localhost:8000/accounts/acct-123/balance | jq .
# → {"accountId":"acct-123","balance":"120.00"}
```

List events (always chronological, even after out-of-order ingest):

```bash
curl -s "http://localhost:8000/events?account=acct-123" | jq .
```

### With Jaeger (distributed-trace visualization)

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4318 \
  docker compose --profile tracing up --build
```

Then open <http://localhost:16686> and pick service `event-gateway` to see
spans crossing both services.

### With async-fallback outbox enabled

```bash
OUTBOX_FALLBACK_ENABLED=true docker compose up --build
```

Now, when the Account Service is down, `POST /events` returns **HTTP 202
Accepted** (instead of 503) and a background worker replays the queued event
once the breaker closes again.

---

## Manual setup (no Docker)

```bash
# Terminal 1 — Account Service
python -m venv .venv && source .venv/bin/activate
pip install -r account_service/requirements.txt
DATABASE_PATH=./account.db \
  uvicorn account_service.main:app --host 0.0.0.0 --port 8001

# Terminal 2 — Event Gateway
pip install -r gateway/requirements.txt
DATABASE_PATH=./gateway.db \
ACCOUNT_SERVICE_URL=http://localhost:8001 \
  uvicorn gateway.main:app --host 0.0.0.0 --port 8000
```

---

## Running the tests

```bash
pip install -r gateway/requirements.txt   # includes pytest + asgi-lifespan
pytest tests/ -v
```

The default run includes every test, including the `@pytest.mark.integration`
end-to-end test and `@pytest.mark.contract` contract tests. To skip the
slowest classes:

```bash
pytest tests/ -v -m "not integration"
pytest tests/ -v -m "contract"          # only run consumer contract checks
```

---

## Why Timeout + Retry + Circuit Breaker?

The Gateway has a single synchronous internal dependency — the Account
Service — and any production system that synchronously calls a downstream
faces three distinct failure modes that **no single resiliency pattern
covers**.

**Timeout** alone prevents the Gateway from hanging on a slow dependency,
but it doesn't help with transient blips. **Retry with exponential backoff
+ jitter** smooths over those transient blips (a TCP reset, a brief
container restart) without amplifying load — the jitter keeps a thundering
herd from synchronizing on the same retry instant. But retry alone is
dangerous when the dependency is genuinely down: every incoming request
would burn its full retry budget before failing, exhausting the Gateway's
request workers and turning a downstream outage into a Gateway outage.

That's the role of the **circuit breaker**: after three consecutive failed
calls, it stops issuing requests entirely for 30 seconds and returns 503
immediately. The cost of a downstream outage to the Gateway then drops from
"every request times out three times" to "every request fails in
microseconds". After the cool-down a single probe is allowed through —
half-open — and based on its result the breaker either closes (resume) or
re-opens (try again later).

The three patterns are layered with the **breaker outermost**: the breaker
decides whether to attempt the call at all, then tenacity drives the retry
loop, and each individual attempt has its own 3-second httpx timeout. If
retries were outermost, an OPEN breaker would still consume retry budget on
every request, defeating its purpose. And because tenacity is configured
with `retry_if_exception_type` strictly limited to
`(TimeoutException, ConnectError)`, an HTTP-level 4xx from the Account
Service bubbles up *immediately* without consuming retries — bad input
should fail fast, not slowly. (This guarantee is pinned by
[`tests/test_no_retry_on_4xx.py`](tests/test_no_retry_on_4xx.py).)

Finally, the Account Service is **idempotent on eventId** (UNIQUE
constraint, duplicates return the original transaction with 200). This is
what makes the entire retry strategy safe: a retry-induced double-call can
never produce a double-debit.

---

## Observability stack

| Concern | Implementation |
|---|---|
| **Distributed tracing** | OpenTelemetry SDK with FastAPI + httpx auto-instrumentation. `traceparent` propagates between services per W3C Trace Context. Legacy `X-Trace-ID` is honored *alongside* and attached to every OTel span as a searchable attribute. OTLP/HTTP exporter is configurable via `OTEL_EXPORTER_OTLP_ENDPOINT`. |
| **Structured logs** | `structlog` JSON renderer on every log line. Every line carries `service_name`, `log_level`, `timestamp`, `trace_id` (legacy), `otel_trace_id` (W3C), plus any structured kwargs bound at the call site. `trace_id` and `service_name` are bound per-request via token-based `bind_contextvars` / `reset_contextvars`, so a nested in-process ASGI call (gateway -> account-service) properly restores the outer service's context on exit. uvicorn's plaintext access log is silenced; an `AccessLogMiddleware` emits one structured request line per HTTP transaction. |
| **Health endpoints** | `GET /health` on both services. Returns **HTTP 200** with `"status": "healthy"` when the local DB is reachable, **HTTP 503** with `"status": "degraded"` otherwise — so Docker / k8s probes actually detect failures (the original common bug was returning 200 with a "degraded" body). |
| **Metrics — JSON** | `GET /metrics` returns the simple `{request_count, error_count}` snapshot the spec asks for. |
| **Metrics — Prometheus** | `GET /prometheus` returns text exposition format with `gateway_requests_total`, `gateway_request_duration_seconds` (histogram), `gateway_circuit_breaker_state` (gauge — 0/1/2 = CLOSED/HALF_OPEN/OPEN), `gateway_retry_attempts_total`, `gateway_idempotency_hits_total`, `gateway_outbox_pending`. |

---

## Design Decisions & Trade-offs

- **Money is `decimal.Decimal` end-to-end, serialized as a JSON string.** IEEE 754 cannot exactly represent 0.10; storing money as float in a ledger is the canonical fintech anti-pattern. We accept JSON number *or* string on input (route the float through `str()` so binary-float artifacts can't sneak into the Decimal), persist as TEXT, sum with Python Decimal arithmetic, and emit Decimal-as-string on the wire. Clients reparse with their own arbitrary-precision library (Python `Decimal`, Java `BigDecimal`, JS `decimal.js`).
- **Idempotency anchored in the DB, not the app.** Both services have a `PRIMARY KEY(event_id)` and catch `IntegrityError`. The application-level precheck is a fast-path optimization; the correctness guarantee comes from SQLite. This rules out races between two concurrent duplicates (verified by `test_concurrent_duplicate_submissions_safe`).
- **Validate → check duplicate → call downstream → persist locally.** Inserting only *after* the Account Service succeeds means a 503 from the downstream leaves the Gateway DB clean. The client can safely resubmit the same eventId without orphaned state.
- **Balance is materialized in an `accounts` row**, updated atomically inside the same `BEGIN IMMEDIATE` transaction as the matching `INSERT INTO transactions`. Reads are O(1) — a single indexed lookup — and the read-modify-write of `balance` cannot race against a concurrent inserter on the same account. Decimal arithmetic in Python avoids SQLite's `SUM` coercing TEXT through float. `Database.recompute_balance(account_id)` exists as the reconciliation path (O(n) scan of the transaction log) and is exercised in [tests/test_reconciliation.py](tests/test_reconciliation.py).
- **`/health` returns 503 when degraded** so Docker's HEALTHCHECK and k8s probes can act on it. A 200 response with `"degraded"` in the body is operationally useless.
- **No cross-service Python imports.** The two service packages share zero code; observability and tracing modules are deliberately duplicated. The rule of "independently runnable processes" is treated literally so either service can be deployed without touching the other.
- **In-memory rate limiter on POST only.** Reads and probes (`/health`, `/metrics`) must stay available even under POST limits. Production multi-replica deploys would back this with Redis (algorithm unchanged, state store swapped).
- **Outbox is opt-in.** Default behavior matches the spec (503 on outage). Enabling `OUTBOX_FALLBACK_ENABLED=true` turns the gateway into an eventually-consistent receiver: events are accepted (202), persisted locally, and replayed by a background worker.
- **Consumer-driven contract test in repo.** `tests/contracts/account_service.contract.json` is a JSON contract both sides validate against. Lightweight, no Pact dependency — proves the *idea*.

---

## What I Would Do With More Time

- **Switch to PostgreSQL** with `asyncpg`. SQLite + WAL handles the take-home scope well, but a multi-replica gateway needs row-level locks and real connection pooling. The schema and async driver port cleanly.
- **Per-tenant rate limiting backed by Redis.** Replace the in-memory token bucket with `INCR` + `PEXPIRE` on a sliding-window Redis key so the limit is enforced *across* gateway replicas. The middleware contract stays identical.
- **Grafana dashboards** auto-provisioned from `observability/`. Panels for breaker state, p95 latency, retry rate, outbox depth, idempotency-hit rate.
- **Saga / compensating transactions** for multi-account transfers. The single-account event model is intentionally simple; cross-account moves would need either a 2-phase saga or an outbox-driven choreography pattern.
- **Real Pact** with a broker. The in-repo JSON contract proves the concept; pact-broker integration enables independent service deploys with confidence.

---

## Repository layout

```
new/
├── gateway/
│   ├── requirements.txt
│   ├── models.py             # Pydantic v2 schemas (Decimal money)
│   ├── database.py           # aiosqlite + WAL, events + outbox tables
│   ├── observability.py      # OTel + structlog + access-log middleware
│   ├── metrics.py            # JSON + Prometheus exposers
│   ├── errors.py             # Standard error envelope + FastAPI handlers
│   ├── account_client.py     # Timeout + Retry + Circuit Breaker
│   ├── rate_limit.py         # Bounded token-bucket middleware (LRU + TTL)
│   ├── outbox.py             # Async-fallback replay worker (with DLQ)
│   ├── main.py               # FastAPI app, routes, lifespan
│   └── Dockerfile
├── account_service/
│   ├── requirements.txt
│   ├── models.py             # Pydantic v2 schemas (Decimal money)
│   ├── database.py           # aiosqlite + WAL, materialized balance
│   ├── observability.py      # OTel + structlog + access-log middleware
│   ├── metrics.py            # JSON + Prometheus exposers
│   ├── errors.py             # Standard error envelope + FastAPI handlers
│   ├── main.py               # FastAPI app, routes, lifespan
│   └── Dockerfile
├── tests/
│   ├── conftest.py
│   ├── contracts/account_service.contract.json
│   ├── test_validation.py            (+ standard error envelope)
│   ├── test_idempotency.py           (+ concurrent dupes + metric)
│   ├── test_out_of_order.py
│   ├── test_health.py                (+ degraded 503)
│   ├── test_tracing.py               (+ W3C traceparent)
│   ├── test_resiliency.py            (breaker state machine)
│   ├── test_resiliency_timeout.py    (timeout path)
│   ├── test_no_retry_on_4xx.py
│   ├── test_balance_proxy.py
│   ├── test_rate_limit.py
│   ├── test_rate_limit_eviction.py   (LRU + TTL bounded memory)
│   ├── test_outbox.py
│   ├── test_outbox_dead_letter.py    (max_attempts → DLQ + metric)
│   ├── test_prometheus.py
│   ├── test_contracts.py
│   └── test_integration.py           (+ Decimal precision)
├── docker-compose.yml
├── pyproject.toml                    # pytest + ruff config
├── .gitignore
└── README.md
```

## Error envelope

Every 4xx / 5xx response from either service uses the same shape so clients
can rely on a single error-handling code path:

```json
{
  "error": {
    "code":    "STABLE_MACHINE_CODE",
    "message": "Human-readable description.",
    "details": { "...": "optional structured context" }
  },
  "traceId": "the X-Trace-ID for this request"
}
```

Stable codes: `VALIDATION_ERROR` (HTTP 400), `NOT_FOUND` (404),
`ACCOUNT_ID_MISMATCH` (400), `RATE_LIMIT_EXCEEDED` (429),
`ACCOUNT_SERVICE_UNAVAILABLE` (503), `INTERNAL_ERROR` (500).

## Lint & test

```bash
pip install -r gateway/requirements.txt ruff
ruff check gateway/ account_service/ tests/    # zero issues expected
pytest tests/ -v                                # 48 passing
```
