# Execution — Map

The optional [FastAPI host](../../hosts/fastapi/Map.md) uses the runtime's
admission signal and paged committed event reads. The engine owns the same
transitions for Python and HTTP callers.

```text
ortheon public exports
  -> hosts/sdk/composition.local_runtime or sqlite_runtime
     -> service.OrtheonRuntime
        -> compiler.compile_workflow: immutable definitions -> checked graph
        -> scheduler: committed cursor and remaining attempt budget
        -> parallel: ordered join input and state reduction
        -> injected Executor: LocalExecutor invokes the async handler with a deadline
        -> Core guards + injected RunStore: InMemoryRunStore or SQLiteRunStore
```

Core owns shared definitions, schema/JSON boundaries, immutable run/node/attempt
records, checkpoint/event types, transition guards, and the `RunStore` protocol.
Feature policies import the executor protocol, never concrete connectors. Hosts
perform composition; there is no second lifecycle controller or event write port.

`run` validates workflow input, allocates a run, and drives the compiled graph.
Each attempt commits RUNNING before invocation, VALIDATING with a detached
candidate after return, then SUCCEEDED with the node result, state replacements,
and next cursor. Terminal success skips unselected pending nodes. Failure marks
the attempt, node, and run failed and skips remaining pending nodes atomically.
The scheduler always reads a committed snapshot.

The compiler expands a loop's back edge into distinct invocation IDs. The
runtime maps router choices to those IDs. Choosing to repeat at the limit fails
with `LOOP_LIMIT`. Completed iterations retain their attempts and outputs.

A fork completion records the branch set and pending join cursor. The driver
executes ready branches in bounded batches. Candidate and completion commits
are bound to an attempt ID. The last branch atomically makes the join ready.
The join reconstructs branch outputs and updates in declaration order and
publishes merged state only when its own output and gates pass. An exhausted
attempt budget fails the run before dispatching additional work.

Agent nodes receive an attempt-bound evidence callback in `ExecutionContext`.
The runtime serializes journal appends with lifecycle transitions. Core checks
the ordered journal and requires each append to publish its corresponding event
without changing workflow state or lifecycle status.

The local connectors check the revision and build the checkpoint and events through
`commit_records.prepare_commit`. The memory connector publishes with one
dictionary replacement under a lock. The SQLite connector runs one transaction
per commit off the event loop. It stores the latest checkpoint in `runs` and
appends lifecycle rows to `run_events`. The SDK context retains the exclusive
connection until the runtime has joined owned work. Both stores return immutable
records and retain the full lifecycle history.

The optional PostgreSQL connector uses the same commit preparation. The worker
supplies a lease-bound store for recovery. Remote submission reuses the workflow
validation and creation boundary, and remote cancellation reuses the guarded
intent transition. See the [distributed map](../distributed/Map.md).

The runtime shields its driver from caller cancellation. A per-run lock serializes
driver and branch commits with cancellation intent. Intent commits before handler
cancellation. The guards reject later completions. Cleanup tolerates repeated
caller cancellation and joins the active handlers and branch tasks. Timeout
expiry is distinguished from a handler's own `TimeoutError`.

If persistence rejects a cancellation intent, the runtime still stops owned work
to avoid leaking tasks, propagates the persistence error, and prevents successful
completion. Failed commits leave the previous boundary visible for inspection.

`resume` reserves the run locally, checks workflow compatibility, and loads the
latest checkpoint into the same driver. A ready cursor follows normal dispatch.
A saved candidate enters normal validation. An interrupted pure attempt becomes
immutable and the node returns to READY before a new attempt starts. Interrupted
external or journaled work suspends its node and pauses the run. In a parallel
group, recovery preserves committed siblings and validates saved candidates
before dispatching ready branches. Recorded cancellation finishes before dispatch.

Tests: [compiler and runtime](../../../../tests/features/execution/),
[state guards](../../../../tests/core/test_state_machine.py),
[import boundaries](../../../../tests/contracts/test_import_boundaries.py).
