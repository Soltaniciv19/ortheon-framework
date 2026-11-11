# Execution

Status: Implemented for the initial Phase 1 scope.  
Owner: Ortheon maintainers.  
Public entrypoints: `Workflow`, `Node`, `NodeResult`, `compile_workflow`,
`local_runtime`, `OrtheonRuntime.run/inspect/cancel/close`.

This feature compiles and executes typed, pure async workflows locally. It owns
scheduling, handler invocation, validation, routing, and proposed lifecycle
transitions. Core guards and a single atomic `RunStore` protect authoritative
records. The SDK host supplies the concrete executor and store.

A node completes only after valid output, passing postconditions, valid routing
and declared state replacements, and a successful atomic commit. Handler return
alone is provisional. Failed commits propagate without inventing outcomes.

Supported graphs are sequential DAGs with one selected conditional successor;
alternative branches may converge. The [example](../../../../examples/basic_workflow.py)
demonstrates typed models, routing, state replacement, and committed event inspection.

Scope excludes retries, external effects, agents, restart durability, resume,
parallel nodes, and infrastructure integrations. Cancellation and deadlines are
cooperative; handlers and synchronous validation callbacks must not block the
event loop. Runtime instances own their tasks and belong to one event loop.

Related: [Map](Map.md), [Traces](Traces.md),
[runtime contract](../../../../__Docs__/runtime-contract.md),
[scope ADR](../../../../__Docs__/adr/0001-initial-runtime.md).
