# Ortheon runtime contract

Status: Adopted for the initial implementation scope; maintainer review pending.  
Author: Codex, implementing the requested Phase 0/1 slice.  
Date: 2026-11-11.  
Owner: Execution feature maintainers.

This document defines the first in-memory runtime. [ARCHITECTURE.md](../ARCHITECTURE.md)
describes the larger target; features outside this contract are not implemented.
See [ADR 0001](adr/0001-initial-runtime.md) for scope decisions and
[execution evidence](../src/ortheon/features/execution/Traces.md) for verification.

## 1. Scope and authority

Python 3.14 or newer is required. One execution engine drives asynchronous,
sequential workflows and conditional routes that choose exactly one successor.
Core defines immutable records and transition guards. The engine validates inputs,
executes handlers, selects routes, and proposes transitions. The store checks
revision and aggregate invariants and atomically publishes the proposal; it never
schedules work or decides a route.

Only `Effect.PURE` handlers are supported. This is the author's declaration, not
a sandbox or a proof of purity. Handlers must cooperate with cancellation and must
not block the event loop. External side effects, retries, suspended runs, durable
recovery, agent loops, parallel nodes, and cycles are outside this slice.

## 2. Definitions and data

`Workflow` and `Node` definitions are frozen. A workflow has an ID, an explicit
version, one entry, explicit terminals, and a finite set of nodes. A node declares
its async handler, input and output schemas, successors, optional router, optional
nonnegative finite timeout, preconditions, postconditions, and writable state keys.

Supported schema classes are `int`, `float`, `str`, `bool`, `NoneType`, and Pydantic
`BaseModel` subclasses. Use model fields for nested structured values. Validation
is strict; a schema annotation alone is not evidence that a value is valid. Values
must also serialize to JSON without nonfinite numbers. Workflow and node input
are validated before a handler may execute; handler output and postconditions
must pass before completion can commit.

The compiler rejects duplicate or missing IDs, invalid or duplicate edges,
unreachable nodes, cycles, implicit terminals, successors from a terminal, and
multiple successors without a router. Workflow input and entry input schemas
must be the same class; each source output and successor input schema must be
the same class. This conservative rule avoids speculative coercion or binding
rules. A selected successor receives its predecessor's entire validated output.
Alternative branches may converge; they never execute in parallel. A router must
return exactly one declared successor. Authors must make routers deterministic.

State begins as an empty JSON object. Each node declares `state_keys`; a
`NodeResult` may replace only those top-level keys. Replacements take effect in
the same commit as successful output and routing. Context state and handler
inputs are isolated from committed records. Mutating context state does not write
state. Persisted values use immutable JSON bytes, and decoding creates separate
objects, so retained application references cannot rewrite history.

The graph fingerprint covers the declared graph, schemas, and policies. It does
not hash Python callable implementations. Authors must change `Workflow.version`
when code changes. This metadata is not a durable compatibility guarantee.

## 3. Runtime interfaces

`local_runtime()` composes the SDK, execution feature, local executor, and memory
store. The SDK exposes workflow execution, inspection, cancellation, and resource
cleanup. It does not write lifecycle state independently of the engine.

`RunStore.commit(snapshot, expected_revision=..., events=...)` is the single
write boundary. Creation uses no expected revision and revision zero; updates
require the current revision and increment it by one. A stale writer gets a
revision conflict, with no partial records or events published. `get(run_id)`
returns a coherent aggregate, latest checkpoint, and complete lifecycle event
history. Unknown run IDs fail explicitly.

The returned result is derived from committed terminal state. Handler and
validation failures remain failures even if a handler returned a plausible
value. Persistence errors propagate; the engine must not manufacture a terminal
failure or success after a rejected commit.

`run(workflow, input=..., run_id=...)` returns `RunResult` on success and raises
`RunExecutionError` with its original cause after a committed node failure.
Invalid workflow input raises `InputValidationError` without creating a run.
`inspect(run_id)` returns `StoredRun`. `cancel(run_id)` returns whether cancellation
was requested, and `close()` cancels and joins owned runs. Runtime instances are
bound to one event loop; injected stores remain caller-owned. There is no implicit
retention limit on the memory store's runs or event histories.
Calling `close()` from an owned handler is rejected to prevent self-join deadlock;
handlers may request cancellation instead.

## 4. State machines and guards

Unlisted transitions are forbidden. An unchanged status is permitted only as
part of an otherwise valid aggregate update. Terminal runs and terminal attempt
records are immutable.

| Record | From | Allowed next states |
|---|---|---|
| Run | `CREATED` | `RUNNING`, `CANCELLING` |
| Run | `RUNNING` | `COMPLETED`, `FAILED`, `CANCELLING` |
| Run | `CANCELLING` | `CANCELLED` |
| Node | `PENDING` | `READY`, `SKIPPED`, `CANCELLED` |
| Node | `READY` | `RUNNING`, `CANCELLED` |
| Node | `RUNNING` | `VALIDATING`, `FAILED`, `CANCELLED` |
| Node | `VALIDATING` | `COMPLETED`, `FAILED`, `CANCELLED` |
| Attempt | `RUNNING` | `VALIDATING`, `FAILED`, `CANCELLED` |
| Attempt | `VALIDATING` | `SUCCEEDED`, `FAILED`, `CANCELLED` |

Run terminals are `COMPLETED`, `FAILED`, and `CANCELLED`. Node terminals are
`COMPLETED`, `FAILED`, `SKIPPED`, and `CANCELLED`. Attempt terminals are
`SUCCEEDED`, `FAILED`, and `CANCELLED`. This slice starts at most one attempt per
node. Future retries must append new attempts instead of reopening old ones.

A successful node has a succeeded attempt and a committed output. JSON `null`
is a valid output, distinct from an absent output. A running or validating node
has exactly one corresponding active attempt. Failed or cancelled runs cannot
report successful run output. Completion, successor readiness, selected cursor,
and state replacements commit together. Nodes on unselected paths are skipped
when the run completes.

## 5. Checkpoint boundaries and atomicity

Every successful commit publishes one immutable aggregate, its new revision,
the latest checkpoint, and the required lifecycle events together. Attempts,
candidate results, final results, failure categories, and cancellation intent
are fields in that aggregate, not independently writable stores.

| Boundary | Authoritative changes |
|---|---|
| Creation | Run identity, input, initial node states, empty state |
| Start/schedule | Run running; selected node ready |
| Attempt start | Node running; new running attempt |
| Handler return | Node and attempt validating; serialized provisional candidate |
| Success | Validated output, succeeded attempt, completed node, state replacements, successor or terminal result |
| Failure | Classified failure, failed active attempt/node, failed run |
| Cancellation intent | Cancellation flag and cancelling run |
| Cancellation completion | Cancelled active work and cancelled run |

Events have stable identities, run/node/attempt correlation, revision, ordered
per-run sequence numbers, and timestamps. Event metadata contains no handler
exception text or payload copies. Checkpoints include the complete snapshot,
schema version, last event sequence, and creation time. Only the latest checkpoint
is retained; the full lifecycle event history remains available.

The memory store serializes competing commits in one process. It makes no
cross-process or restart guarantee. A rejected revision, invalid transition,
serialization failure, or other failed commit must leave the previous aggregate,
checkpoint, and event history intact.

## 6. Recovery and effect boundaries

There is no resume API in this slice. A failed commit can leave the last snapshot
active or validating; inspection must show that uncertainty instead of declaring
completion. A fresh run is a separate invocation. The application must not infer
an external action from a returned model message or from an in-memory checkpoint.

Phase 2 must define persisted format compatibility, process ownership,
interrupted-attempt classification, safe replay, confirmed completion/failure,
and uncertain external effects before enabling recovery. There is no general
exactly-once external side-effect guarantee.

## 7. Cancellation, timeouts, and failures

Cancellation is cooperative. `cancel(run_id)` commits intent before signalling
the active handler. The engine never accepts a returned output after cancellation
has won the revision race. Direct cancellation of the caller's execution task
also records intent before forwarding cancellation to the protected handler,
performs cleanup, and re-raises `asyncio.CancelledError`.

If persistence rejects the cancellation-intent commit, cleanup still signals and
joins owned work to avoid leaking tasks. That exceptional path propagates the
persistence error, keeps the previous snapshot, and forbids later success; it
cannot claim that cancellation intent was persisted. Failure during final
cancellation publication likewise leaves the last committed boundary visible.

A configured node timeout covers awaited handler execution. It cancels and joins
the handler, records timeout failure, and never marks the node complete. Synchronous
validators, conditions, and routers must be short and nonblocking; handler timeout
does not bound their execution. Cooperative cancellation cannot forcibly stop code
that blocks the event loop or deliberately suppresses cancellation.

Failure records use fixed categories rather than potentially sensitive exception
messages. Input validation, output validation, conditions, routing, state updates,
handler errors, and timeouts remain distinguishable. Errors preserve Python
exception context at the API boundary where applicable. User code and workflow
payloads may contain sensitive data; storing payloads for execution is separate
from logging them.

Pydantic validation runs at input/output boundaries, including reconstruction of
JSON values. Custom schema validators and serializers must be deterministic and
support their JSON representation. Conditions and routers receive independent
copies of the validated object; these copies do not rerun schema validators.

## 8. Verification

The execution feature's `Traces.md` records commands actually run and known gaps.
Tests must cover successful sequential and conditional paths, invalid graphs,
strict validation, failed gates, legal and illegal transitions, immutable terminal
records, atomic rejection, revision races, cancellation, timeout, and failure
before completion commit. Import checks enforce the documented dependency
boundaries. Durable recovery tests belong to the next phase, not this one.
