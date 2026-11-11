# Execution — Traces

Verified locally on 2026-11-11 with Python 3.14.7 on macOS. The repository had no
Git metadata, so these results have no commit identifier. CI is configured but
was not run on a remote service.

## Executed checks

| Command | Observed |
|---|---|
| `uv sync --locked --python 3.14` | Lockfile resolved; 17 installed packages checked |
| `uv run pytest -q` | 103 passed in 0.20s |
| `uv run ruff check .` | All checks passed |
| `uv run ruff format --check .` | 29 files already formatted |
| `uv run mypy` | Success: no issues found in 21 source files |
| `uv build` | Built source distribution and wheel |
| `uv run python examples/basic_workflow.py` | Completed with the output below |
| Isolated wheel installation and example execution | Python 3.14.7, installed distribution 0.1.0, same output |

Resolved versions in `uv.lock`: Pydantic 2.14.3, pydantic-core 2.50.4,
pytest 9.2.0, pytest-asyncio 1.4.1.post1, Ruff 0.17.4, mypy 1.20.2.
Pydantic's [2.12 release notes](https://pydantic.dev/articles/pydantic-v2-12-release)
document Python 3.14 support; this repository verifies the resolved versions by
executing its tests under 3.14.7. Other dependency combinations were not tested.

## Observed example

```text
Result — large: 42
Status: completed; revision: 10
Nodes: double=completed, large=completed, small=skipped, finish=completed
Events: run_created → node_ready → run_started → node_started → node_validating → node_completed → node_ready → node_started → node_validating → node_completed → node_ready → node_started → node_validating → node_completed → node_skipped → run_completed
```

The isolated wheel check used:

```sh
uv run --isolated --no-project --python 3.14 \
  --with dist/ortheon_framework-0.1.0-py3-none-any.whl \
  python examples/basic_workflow.py
```

The verification also asserted that the imported package path did not point into
the source tree. The complete output contains random IDs only in inspected
records; the example deliberately prints stable values for reproduction.

## Behavior evidence

- [Compiler tests](../../../../tests/features/execution/test_compiler.py): DAGs,
  convergence, graph/schema errors, strict values, frozen definitions, callback isolation.
- [Runtime tests](../../../../tests/features/execution/test_runtime.py): sequential
  and conditional results, state replacements, model isolation, input/output and
  gate failures, routing failures, atomic rejection at attempt/candidate/success/
  failure boundaries, duplicate run identity, and preserved prior successes.
- [Cancellation tests](../../../../tests/features/execution/test_cancellation.py):
  intent before signaling, repeated caller cancellation, cleanup, suppression,
  shutdown, timeout classification, self-cancellation, rejected cancellation commits,
  and rejection of a handler attempting to join itself through runtime shutdown.
- [Store tests](../../../../tests/features/execution/test_memory_run_store.py):
  immutable terminal records, coherent snapshots/checkpoints/events, illegal commits,
  and two threads competing for one revision with exactly one successful commit.
- [Guard tests](../../../../tests/core/test_state_machine.py) and
  [import tests](../../../../tests/contracts/test_import_boundaries.py): lifecycle
  rules, dependency direction, and acyclic module imports.

## Known gaps

No SQLite, restart recovery, external-effect reconciliation, retries, agents,
parallel execution, telemetry exporters, or network hosts are implemented or
tested. Cancellation is cooperative; blocking or nonterminating user code is
not preempted. There are no throughput benchmarks or cross-process guarantees.
