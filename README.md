# Ortheon

Python 3.14+ typed workflows with guarded execution and atomic in-memory state.
The initial implementation covers Phase 0 and a complete Phase 1 execution slice.
No network services or model credentials are needed.

## Install and run

From the repository root, with [uv](https://docs.astral.sh/uv/) installed:

```sh
uv sync --locked --python 3.14
uv run python examples/basic_workflow.py
```

Or install the runtime with an existing Python 3.14+ interpreter:

```sh
python3.14 -m venv .venv
.venv/bin/python -m pip install -e .
.venv/bin/python examples/basic_workflow.py
```

The package distribution is `ortheon-framework`; the import package is `ortheon`.
The [branching example](examples/basic_workflow.py) returns `Result — large: 42`.

## Public API

```python
import asyncio

from ortheon import ExecutionContext, Node, NodeResult, Workflow, local_runtime


async def double(value: int, context: ExecutionContext) -> NodeResult[int]:
    return NodeResult(value * 2)


workflow = Workflow(
    id="double",
    nodes=(Node("double", double, int, int),),
    entry="double",
    terminals=frozenset({"double"}),
    input_schema=int,
)


async def main() -> None:
    async with local_runtime() as runtime:
        result = await runtime.run(workflow, input=21)
        assert result.output == 42
        stored = await runtime.inspect(result.run_id)
        assert stored.snapshot == stored.checkpoint.snapshot


asyncio.run(main())
```

Nodes have typed async handlers and strict scalar or Pydantic model schemas.
Sequential edges pass the entire validated output to the next node; adjacent
schema classes must match. Multiple successors require a synchronous router that
selects one declared node. Cycles, parallel fan-out, and unreachable nodes fail
compilation. `compile_workflow(workflow)` validates definitions without executing.

Optional `preconditions`, `postconditions`, `timeout`, and declared `state_keys`
control execution. `NodeResult(output, state_updates={...})` proposes top-level
state replacements. The result, replacements, successor readiness, checkpoint,
revision, and lifecycle events commit atomically. Only a committed successful
transition completes a node. Context and decoded outputs cannot mutate history.

`run` raises `RunExecutionError` after committing a node failure, preserving the
original exception as its cause. Invalid workflow input raises
`InputValidationError` before creating a run. Persistence errors propagate with
the prior committed state available for inspection. Failure records and events
contain categories, not potentially sensitive exception messages.

For cancellation, supply a known `run_id` to `run`, then call
`await runtime.cancel(run_id)`. It commits intent before signaling the handler;
await the original run task to join cleanup. Cancelling the caller task also
cleans up owned work and re-raises `asyncio.CancelledError`. `close()` cancels and
joins active runs and prevents new work. Handlers must cooperate with cancellation.

## Verify

```sh
uv run pytest -q
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv build
```

The checked-in lockfile records the tested dependency versions. The same checks
are configured in [CI](.github/workflows/ci.yml). Actual local results and
dependency versions are recorded in [execution traces](src/ortheon/features/execution/Traces.md).

## Repository structure

```text
src/ortheon/
├── __init__.py                 public SDK exports
├── py.typed
├── core/
│   ├── contracts/              definitions, immutable records, JSON boundaries
│   ├── errors.py
│   ├── state_machine.py        pure transition and aggregate guards
│   └── ports/run_store.py      sole atomic write boundary
├── features/execution/
│   ├── compiler.py
│   ├── scheduler.py
│   ├── service.py              execution and lifecycle authority
│   ├── _ports/executor.py
│   ├── _connectors/            local executor and in-memory store
│   └── README.md, Map.md, Traces.md
└── hosts/sdk/composition.py    local dependency wiring
tests/
├── contracts/                 import boundaries and dependency cycles
├── core/                      transition rules
└── features/execution/        compiler, runtime, store, cancellation
examples/basic_workflow.py
__Docs__/runtime-contract.md
__Docs__/adr/0001-initial-runtime.md
.github/workflows/ci.yml
pyproject.toml, uv.lock, .python-version
ARCHITECTURE.md, AGENTS.md
```

## Scope and next step

Handlers declare `Effect.PURE` (the default); this is a caller contract, not a
sandbox. There are no retries, external-effect guarantees, durable storage,
resume, parallel nodes, agent loops, CLI, or infrastructure integrations.
Checkpoints are inspection snapshots in memory. Run history remains in memory
for the store's lifetime; there is no retention policy yet. One runtime belongs
to one event loop. No performance or distributed execution claims are made.

Next: a SQLite `RunStore` with atomic commits, format compatibility, exclusive
process ownership, interrupted-attempt classification, and recovery tests before
exposing resume. See the [runtime contract](__Docs__/runtime-contract.md),
[scope ADR](__Docs__/adr/0001-initial-runtime.md), and [target architecture](ARCHITECTURE.md).
