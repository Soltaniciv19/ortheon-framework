# Distributed execution — Traces

Verified on Linux on 2026-11-11 with the Phase 4 working tree as the baseline.

## Executed checks

| Check | Observed |
|---|---|
| Original suite after extracting deferred admission | 154 passed on Python 3.15.2 |
| `python -m pytest -q` on Python 3.14.4 and 3.15.2 | 161 passed and 4 service tests skipped on each interpreter |
| Ruff 0.17.4 lint and format | Passed. |
| `uv lock --check --offline` | Passed. 36 packages resolved. |
| Base SDK import | Passed with FastAPI, psycopg, and aio-pika absent. |
| In-memory and SQLite examples | Both produced output 42. SQLite reopened a completed run at revision 10. |
| Locked all-extras sync | Blocked by the uncached aio-pika wheel and unavailable package registry. |
| `python -m mypy` | Blocked because mypy is absent in the available environment. |
| `uv build --offline` | Blocked because Hatchling is absent from the package cache. |

The test runs used the source tree and the Linux asyncio wakeup harness
described in the [Phase 2 traces](../execution/Traces.md#phase-2-verification).
The Python 3.14.4 run used system Pydantic 2.12.5. The Python 3.15.2 run used
Pydantic 2.14.3.

## Behavior evidence

- [Local dispatch tests](../../../../tests/features/distributed/test_dispatch.py)
  exercised deferred admission, duplicate identity rejection, queued
  cancellation, duplicate delivery, lease loss, worker shutdown, workflow
  mismatch, and publication retry after lost confirmation.
- [Service acceptance tests](../../../../tests/features/distributed/test_services.py)
  exercise transactional rollback, competing claims and relay reservations,
  stale worker fencing, a remote cancellation race, and RabbitMQ recovery
  after killing a worker process. The process tests cover pure replay,
  uncertain external effects, and duplicate deliveries.

The service tests and [distributed example](../../../../examples/distributed_workflow.py)
were unverified locally because the environment lacks PostgreSQL and RabbitMQ
access and cannot reach the Docker daemon. The [CI workflow](../../../../.github/workflows/ci.yml)
configures PostgreSQL 17 and RabbitMQ 4 for these tests. CI was not run remotely.

To run the service tests against a development database and broker, set
`ORTHEON_TEST_POSTGRES` and `ORTHEON_TEST_RABBITMQ`, install the system
PostgreSQL client library, and run:

```sh
uv sync --locked --all-extras
uv run --no-sync pytest -q tests/features/distributed
```

The database role needs schema creation permission. The process tests create
and remove unique test schemas and RabbitMQ queues.
