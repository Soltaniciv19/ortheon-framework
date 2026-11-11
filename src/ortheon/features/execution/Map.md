# Execution — Map

```text
ortheon public exports
  -> hosts/sdk/composition.local_runtime or sqlite_runtime
     -> service.OrtheonRuntime
        -> compiler.compile_workflow: immutable definitions -> checked graph
        -> scheduler.next_node: committed ready cursor -> selected node
        -> injected Executor: LocalExecutor invokes the async handler with a deadline
        -> Core guards + injected RunStore: InMemoryRunStore or SQLiteRunStore
```

Core owns shared definitions, schema/JSON boundaries, immutable run/node/attempt
records, checkpoint/event types, transition guards, and the `RunStore` protocol.
Feature policies import the executor protocol, never concrete connectors. Hosts
perform composition; there is no second lifecycle controller or event write port.

`run` validates workflow input, allocates a run, and drives one selected path.
Each attempt commits RUNNING before invocation, VALIDATING with a detached
candidate after return, then SUCCEEDED with the node result, state replacements,
and next cursor. Terminal success skips unselected pending nodes. Failure marks
the attempt, node, and run failed and skips remaining pending nodes atomically.
The scheduler always reads a committed snapshot.

Both connectors check the revision and build the checkpoint and events through
`commit_records.prepare_commit`. The memory connector publishes with one
dictionary replacement under a lock. The SQLite connector runs one transaction
per commit off the event loop. It stores the latest checkpoint in `runs` and
appends lifecycle rows to `run_events`. The SDK context retains the exclusive
connection until the runtime has joined owned work. Both stores return immutable
records and retain the full lifecycle history.

The runtime shields its driver from caller cancellation. A per-run lock serializes
driver commits with cancellation intent. Intent commits before handler cancellation;
subsequent completion is forbidden even if the handler returns after cancellation.
Cleanup tolerates repeated caller cancellation and joins the handler. Timeout
expiry is distinguished from a handler's own `TimeoutError`.

If persistence rejects a cancellation intent, the runtime still stops owned work
to avoid leaking tasks, propagates the persistence error, and prevents successful
completion. Failed commits leave the previous boundary visible for inspection.

`resume` reserves the run locally, checks workflow compatibility, and loads the
latest checkpoint into the same driver. A ready cursor follows normal dispatch.
A saved candidate enters normal validation. An interrupted pure attempt becomes
immutable and the node returns to READY before a new attempt starts. Interrupted
external work commits a suspended node and paused run. Recorded cancellation
finishes before any dispatch.

Tests: [compiler and runtime](../../../../tests/features/execution/),
[state guards](../../../../tests/core/test_state_machine.py),
[import boundaries](../../../../tests/contracts/test_import_boundaries.py).
