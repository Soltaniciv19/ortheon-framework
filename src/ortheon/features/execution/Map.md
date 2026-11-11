# Execution — Map

```text
ortheon public exports
  -> hosts/sdk/composition.local_runtime
     -> service.OrtheonRuntime
        -> compiler.compile_workflow: immutable definitions -> checked graph
        -> scheduler.next_node: committed ready cursor -> selected node
        -> injected Executor: LocalExecutor invokes the async handler with a deadline
        -> Core guards + injected RunStore: InMemoryRunStore publishes atomic records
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

The memory connector compares revisions while holding one process-local lock.
It validates the entire proposal, builds its checkpoint/events, then publishes
with a single dictionary replacement. Immutable byte payloads and frozen records
prevent mutation through returned references. No callbacks run while it holds
the lock. Complete event history and the latest checkpoint are retained.

The runtime shields its driver from caller cancellation. A per-run lock serializes
driver commits with cancellation intent. Intent commits before handler cancellation;
subsequent completion is forbidden even if the handler returns after cancellation.
Cleanup tolerates repeated caller cancellation and joins the handler. Timeout
expiry is distinguished from a handler's own `TimeoutError`.

If persistence rejects a cancellation intent, the runtime still stops owned work
to avoid leaking tasks, propagates the persistence error, and prevents successful
completion. The last committed snapshot remains unchanged. If any other commit
fails, the runtime reports the error and leaves the last committed boundary for
inspection; there is no recovery API in this slice.

Tests: [compiler and runtime](../../../../tests/features/execution/),
[state guards](../../../../tests/core/test_state_machine.py),
[import boundaries](../../../../tests/contracts/test_import_boundaries.py).
