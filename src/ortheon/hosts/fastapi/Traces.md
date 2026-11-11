# FastAPI host — Traces

Verified on Linux on 2026-11-11 with the Phase 3 working tree as baseline.

## Executed checks

| Check | Observed |
|---|---|
| `python -m pytest -q` on Python 3.14.4, Pydantic 2.12.5 | 154 passed |
| `python -m pytest -q` on Python 3.15.2, Pydantic 2.14.3 | 154 passed |
| Ruff 0.17.4 lint and format checks | Passed |
| `uv lock --check --offline` | Passed |
| Locked runtime dependency sync with and without `--extra fastapi` | Passed on Python 3.15.2, skipping project and dev packages |
| Base SDK import in the runtime-only environment | Passed with FastAPI absent |
| FastAPI example through HTTPX ASGI transport | Created a SQLite run, replayed SSE, and inspected output 42 |
| Full locked dev sync and mypy | Blocked by the uncached mypy wheel and unavailable registry access |
| `uv build --offline` | Blocked by uncached Hatchling |

The test and example runs used the source tree and the sandbox-specific
asyncio wakeup harness described in the
[Phase 2 traces](../../features/execution/Traces.md#phase-2-verification).
The HTTP tests used FastAPI 0.162.2, Starlette 1.10.0, and HTTPX 0.28.1.
The example was exercised through ASGI in-process. The Uvicorn quickstart
requires a server that can listen on a local socket.

## Observed example

```text
Create: 202; status: completed; output: 42
Replayed IDs: 3, 4, 5, 6, 7
Final event: run_completed
```

The request created a run with input 21, opened the stream with
`Last-Event-ID: 2`, and inspected the committed result.

## Behavior evidence

- [HTTP host tests](../../../../tests/hosts/test_fastapi.py) exercise every
  route's authorization, bounded JSON input, run capacity, duplicate IDs,
  admission failure, safe errors, checkpoint metadata, and cursor replay.
- The tests disconnect an active SSE request at the ASGI boundary and
  verify that the workflow stays active. A separate cancellation request
  persists intent and the reconnected stream sees cancellation complete.
- Shutdown tests verify that the router joins cancellation before returning.
  SQLite tests reopen an existing checkpoint, resume it over HTTP, and page
  the resulting event history from a fresh runtime.
