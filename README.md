# Ortheon

Python 3.14+ typed workflows and provider-neutral agents with guarded execution,
atomic checkpoints, and evaluation of committed runs. SQLite and PostgreSQL
provide optional recovery. The local examples run without network services or
model credentials.

## Install and run

From the repository root, with [uv](https://docs.astral.sh/uv/) installed:

```sh
uv sync --locked --python 3.14
uv run python examples/basic_workflow.py
uv run python examples/sqlite_workflow.py
uv run python examples/agent_with_tools.py
uv run python examples/parallel_agents.py
uv run python examples/evaluate_workflow.py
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
schema classes must match. A synchronous router selects one declared successor.
Explicit loop and parallel declarations extend this behavior.
`compile_workflow(workflow)` validates definitions without executing.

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

## Advanced graphs

- `Loop(entry, repeat_from, max_iterations)` bounds an explicit back edge.
  Each iteration has separate node and attempt records.
- `ParallelGroup(fork, branches, join, reduce_outputs)` runs single-node
  branches concurrently. The join reduces validated results in branch
  declaration order. A key written by several branches needs a state reducer.
- `RunLimits(max_attempts, max_parallelism)` bounds committed attempt starts
  and concurrent branches within one run.

Use `Agent.node()` for each subagent branch. The
[parallel reviewers example](examples/parallel_agents.py) runs two providers
with isolated contexts and shows both agents' evidence in one run trace.
The [advanced graph contract](__Docs__/runtime-contract.md#11-advanced-graphs-and-multi-agent-workflows)
defines reducer, cancellation, and recovery behavior.

## SQLite and restart recovery

Use an explicit run ID and keep the database file across restarts.

```python
from ortheon import sqlite_runtime

async with sqlite_runtime("ortheon.db") as runtime:
    await runtime.run(workflow, input=21, run_id="job-42")
```

After an interruption, reopen the database and inspect the committed checkpoint.
Pass the original workflow to resume a nonterminal run.

```python
async with sqlite_runtime("ortheon.db") as runtime:
    stored = await runtime.inspect("job-42")
    result = await runtime.resume(workflow, run_id="job-42")
```

Completed nodes retain their outputs. A saved handler result goes through
validation without calling its handler again. An interrupted pure handler can
replay in a new attempt. Declare `Effect.EXTERNAL` for handlers whose replay
could repeat an external effect. If such a handler was interrupted before its
result was saved, recovery pauses the run and raises `UncertainEffectError`.
Applications can inspect the paused attempt for reconciliation.

Use one local runtime per database file. Another opener raises
`StoreOwnershipError`. Increase `Workflow.version` when callable behavior
changes. Resume checks the ID, version, and structural fingerprint. Terminal runs
are available through `inspect`.

## Agents and tools

Build an `Agent` with an async `ModelProvider`, `AgentLimits`, and `ContextPolicy`.
Register typed `Tool` handlers and supply an authorization callback to allow
specific calls. Insert `agent.node("agent")` in a workflow to run the loop through
the standard lifecycle. Providers return final text or one tool request per turn.
Inspect `stored.snapshot.attempts` for committed model turns, tool intent, and
validated receipts. The [stock example](examples/agent_with_tools.py) shows the
complete setup with a scripted provider.

Agent nodes pause on recovery when their handler return never committed. Once a
candidate exists, the runtime can validate it after restart.

[Agent usage](src/ortheon/features/agents/README.md) · [Agent evidence](src/ortheon/features/agents/Traces.md)

## Evaluation

Use `evaluate_run(await runtime.inspect(run_id), checks)` to check a terminal
run's committed output, status, node states, or tool receipts. Use `RunCheck`
for custom assertions or `ModelJudge` to score selected evidence with an
explicitly configured adapter. Reports refer to the run revision and leave
its committed state and history intact.

`evaluate_suite` runs named fixtures against one workflow configuration.
Reuse the fixtures and checks with a second configuration, then pass both
reports to `compare_suites` to find regressions.

[Evaluation guide](src/ortheon/features/evaluation/README.md) · [Runnable example](examples/evaluate_workflow.py)

## Optional FastAPI host

Install with `uv sync --locked --extra fastapi` or
`python -m pip install '.[fastapi]'` from the repository root. Use
`from ortheon.hosts.fastapi import mount_ortheon` to mount an authorized router
on an existing app. Register the workflows the app can run and pass a local
runtime or a `sqlite_runtime(...)` context. The host supports asynchronous
creation and resume, cancellation, inspection, checkpoint metadata, and
reconnectable server-sent events.

[FastAPI quickstart and routes](src/ortheon/hosts/fastapi/README.md) ·
[FastAPI verification](src/ortheon/hosts/fastapi/Traces.md)

## Optional distributed workers

Install with `uv sync --locked --extra distributed` and install your system's
PostgreSQL client library. Use `ortheon.hosts.worker.distributed_client` to
submit, inspect, or cancel a run. Run the relay and one or more workers with
PostgreSQL and RabbitMQ. Workers load the registered workflow version and
recover from the last committed checkpoint under a database lease.

[Distributed quickstart](src/ortheon/features/distributed/README.md) ·
[Distributed verification](src/ortheon/features/distributed/Traces.md)

## Verify

```sh
uv sync --locked --all-extras
uv run --no-sync pytest -q
uv run --no-sync ruff check .
uv run --no-sync ruff format --check .
uv run --no-sync mypy
uv build
```

The checked-in lockfile records the tested dependency versions. The same checks
are configured in [CI](.github/workflows/ci.yml). Actual local results and
dependency versions are recorded in the [execution traces](src/ortheon/features/execution/Traces.md)
and the [agent traces](src/ortheon/features/agents/Traces.md). See also the
[evaluation traces](src/ortheon/features/evaluation/Traces.md),
[FastAPI traces](src/ortheon/hosts/fastapi/Traces.md), and
[distributed traces](src/ortheon/features/distributed/Traces.md).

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
├── features/
│   ├── execution/             graph, lifecycle, and run stores
│   ├── agents/                model/tool loop, schemas, and context policy
│   ├── evaluation/            run checks, model judges, and regression suites
│   └── distributed/           dispatch coordination and RabbitMQ
└── hosts/
    ├── sdk/composition.py      local dependency wiring
    ├── fastapi/                optional REST and SSE
    └── worker/                 optional submitter, relay, and worker
tests/
├── contracts/                 import boundaries and dependency cycles
├── core/                      transition rules
├── features/                  execution and agent behavior, including recovery
└── hosts/                     FastAPI commands, authorization, and SSE
examples/                      local workflows, scripted agent, and FastAPI
__Docs__/runtime-contract.md
__Docs__/adr/                  execution and recovery decisions
.github/workflows/ci.yml
pyproject.toml, uv.lock, .python-version
ARCHITECTURE.md, AGENTS.md
```

## Runtime scope

Each runtime belongs to one event loop. Each store keeps the latest checkpoint
and full event history per run. SQLite is for local files and one owner. Recovery
supports interrupted pure work and saved candidates. Reconciliation of uncertain
external effects remains an application responsibility.

The [runtime contract](__Docs__/runtime-contract.md) covers Phases 1–6 and evaluation.
The [architecture](ARCHITECTURE.md) also describes later extensions.
