# Execution

Status: Implemented through Phase 2.\
Owner: Ortheon maintainers.  
Public entrypoints: `Workflow`, `Node`, `NodeResult`, `compile_workflow`,
`local_runtime`, `sqlite_runtime`, `OrtheonRuntime.run/resume/inspect/cancel/close`.

This feature compiles and executes typed async workflows locally. It owns
scheduling, handler invocation, validation, routing, and proposed lifecycle
transitions. Core guards and a single atomic `RunStore` protect authoritative
records. The SDK host supplies the concrete executor and store.

A node completes only after valid output, passing postconditions, valid routing
and declared state replacements, and a successful atomic commit. Handler return
alone is provisional. Failed commits propagate without inventing outcomes.

Supported graphs are sequential DAGs with one selected conditional successor;
alternative branches may converge. The [example](../../../../examples/basic_workflow.py)
demonstrates typed models, routing, state replacement, and committed event inspection.

The [SQLite example](../../../../examples/sqlite_workflow.py) shows durable
inspection after reopen. Use `sqlite_runtime(path)` to resume from a ready cursor
or a saved validation candidate. An interrupted pure handler replays in a new
attempt. An interrupted `Effect.EXTERNAL` handler without a saved candidate
pauses for application reconciliation.

Cancellation and deadlines are cooperative. Handlers and synchronous validation
callbacks must keep the event loop responsive. Runtime instances own their tasks
and belong to one event loop.

Related: [Map](Map.md), [Traces](Traces.md),
[runtime contract](../../../../__Docs__/runtime-contract.md),
[SQLite ADR](../../../../__Docs__/adr/0002-sqlite-recovery.md).
