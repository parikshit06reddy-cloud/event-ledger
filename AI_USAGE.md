# AI Use Statement

This take-home was built with the help of AI-assisted development tools. I am
disclosing that use here in the interest of transparency.

## Tools used

- **Cursor** (AI-assisted IDE) with **Anthropic Claude** models.

## How they were used

I used these tools as a pair-programming assistant to speed up routine work:

- Scaffolding boilerplate (FastAPI app wiring, Pydantic models, Dockerfiles).
- Drafting and expanding the test suite.
- Refactoring and tightening comments and documentation, including this README.
- Rubber-ducking design trade-offs (for example, the layering of timeout, retry,
  and circuit breaker).

## What is my own work

I directed the architecture and every design decision: the two-service split,
DB-enforced idempotency, the materialized-balance approach, the resilience
strategy, and the observability stack. I reviewed, ran, and validated all
generated code and tests, made my own edits where needed, and I take full
responsibility for the correctness and the choices in this repository.

The test suite (`pytest tests/`) and linter (`ruff`) both pass, and I can
explain and defend any part of the implementation on request.

Parikshit Reddy
