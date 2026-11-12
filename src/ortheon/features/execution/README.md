# Execution

Status: Local and distributed execution through Phase 6.\
Owner: Ortheon maintainers.  
Public entrypoints: `Workflow`, `Node`, `NodeResult`, `Loop`, `ParallelGroup`,
`RunLimits`, `compile_workflow`,
`local_runtime`, `sqlite_runtime`, `OrtheonRuntime.run/resume/inspect/cancel/close`.

This feature compiles and executes typed async workflows locally. It owns
scheduling, handler invocation, validation, routing, and proposed lifecycle
transitions. Core guards and a single atomic `RunStore` protect authoritative
records. The SDK host supplies the concrete executor and store.

A node completes only after valid output, passing postconditions, valid routing
and declared state replacements, and a successful atomic commit. Handler return
alone is provisional. Failed commits propagate without inventing outcomes.

The compiler supports sequential paths, single-choice routes, explicitly bounded
loops, and structured parallel groups. Parallel branches receive isolated
inputs and state. The join reduces outputs in branch order and publishes merged
state when it completes. Run limits can bound attempt starts and branch concurrency.
See the [typed workflow](../../../../examples/basic_workflow.py) and
[parallel reviewers](../../../../examples/parallel_agents.py) examples.

The [SQLite example](../../../../examples/sqlite_workflow.py) shows durable
inspection after reopen. Use `sqlite_runtime(path)` to resume from a ready cursor
or a saved validation candidate. An interrupted pure handler replays in a new
attempt. An interrupted `Effect.EXTERNAL` handler without a saved candidate
pauses for application reconciliation.

The engine also publishes evidence for [agent nodes](../agents/README.md).
Model turns, tool intent, and tool outcomes append to the active attempt
through the same atomic store. Evidence stays available for failed, cancelled,
and paused runs.

Pass the inspected terminal run to `evaluate_run` to check its committed
output, node states, or tool receipts. [Evaluation guide](../evaluation/README.md)

Cancellation and deadlines are cooperative. Handlers and synchronous validation
callbacks must keep the event loop responsive. Runtime instances own their tasks
and belong to one event loop.

Related documents include the [Map](Map.md), [Traces](Traces.md),
[runtime contract](../../../../__Docs__/runtime-contract.md),
[SQLite ADR](../../../../__Docs__/adr/0002-sqlite-recovery.md), and
[advanced graph ADR](../../../../__Docs__/adr/0006-bounded-workflow-graphs.md).
