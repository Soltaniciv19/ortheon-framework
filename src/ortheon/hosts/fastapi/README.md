# FastAPI host

Status: Phase 4 implemented.\
Owner: Ortheon maintainers.

Install the `fastapi` extra to add HTTP commands and server-sent events to a
FastAPI app. The app registers the workflow definitions clients may run and
supplies a FastAPI authorization dependency. The dependency must raise an
HTTP error to deny access. It can inspect the request method and path
parameters to apply operation and run-level rules.

## Quickstart

The [runnable example](../../../../examples/fastapi_workflow.py) mounts a
SQLite runtime and serves a workflow that doubles an integer. Run it from
the repository root.

```sh
export ORTHEON_API_TOKEN=local-demo-token
uv run --extra fastapi --with uvicorn uvicorn examples.fastapi_workflow:app \
  --timeout-graceful-shutdown 10
```

```sh
curl -sS http://127.0.0.1:8000/ortheon/runs \
  -H "Authorization: Bearer $ORTHEON_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"workflow_id":"double","input":21}'

RUN_ID='<run_id from the response>'
curl -sS "http://127.0.0.1:8000/ortheon/runs/$RUN_ID" \
  -H "Authorization: Bearer $ORTHEON_API_TOKEN"
curl -NsS "http://127.0.0.1:8000/ortheon/runs/$RUN_ID/events" \
  -H "Authorization: Bearer $ORTHEON_API_TOKEN" -H 'Last-Event-ID: 2'
```

Call `mount_ortheon(app, runtime, workflows, authorize=authorize)` during app
setup. Pass an existing runtime owned by the app, or pass a context such as
`sqlite_runtime("ortheon.db")` for the router lifespan to open and close.
Enable ASGI lifespan when serving the app. A SQLite database file has one
runtime owner, so serve it from one worker process. With the memory store,
run IDs and event history belong to that process.

## Routes

Paths below are relative to the configurable prefix, which defaults to
`/ortheon`.

| Method and path | Committed data or command result |
|---|---|
| `POST /runs` | Accepts JSON with `workflow_id`, `input`, and optional UUID `run_id`. Returns `202` and `run_id` after creation commits. |
| `GET /runs/{run_id}` | Returns workflow ID/version, status, revision, committed output, and failure code. Status distinguishes a completed JSON `null` from absent output. |
| `GET /runs/{run_id}/checkpoints` | Returns revision, last event sequence, schema version, and timestamp for the latest checkpoint. |
| `POST /runs/{run_id}/cancel` | Returns `cancel_requested`. Inspect the run or listen for `run_cancelled` to see when cancellation finishes. |
| `POST /runs/{run_id}/resume` | Returns `202` after the runtime loads an eligible SQLite checkpoint with the registered workflow. Watch run status for recovery classification and outcome. |
| `GET /runs/{run_id}/events` | Streams committed lifecycle events as SSE. Each frame includes the event kind and per-run sequence ID. |

A duplicate UUID or ineligible resume returns `409`. Use a client-generated UUID
when the caller needs to inspect the same run after an ambiguous network failure.
A successful submission can continue after its HTTP client disconnects. Creation
accepts up to 1 MiB by default, and the router admits up to 32 concurrent
create/resume commands. Configure these with `max_body_bytes` and
`max_active_runs`. When capacity is exhausted, the router returns `503`.

SSE begins at sequence one by default. Reconnect to the same run with
`Last-Event-ID` set to the last processed ID to receive the remaining events.
Invalid or ahead-of-history cursors return `400`. The server ends the stream
after a terminal or paused run's final event. Reconnecting with that last ID
returns `204`. The stream includes event metadata. Run output is available
to callers authorized for inspection, so apply the app's access rules there.

[Map](Map.md) · [Traces](Traces.md) · [FastAPI ADR](../../../../__Docs__/adr/0004-fastapi-host.md)
