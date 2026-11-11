# Execution — Traces

Phase 1 was initially verified on 2026-11-11 with Python 3.14.7 on macOS. The repository had no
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

## Phase 2 verification

Verified on 2026-11-11 on Linux, starting from baseline commit `5a8b2fe`.

| Check | Observed |
|---|---|
| Original suite at `5a8b2fe` | 103 passed on Python 3.14.4 |
| Updated suite | 118 passed on Python 3.14.4 and 118 passed on Python 3.15.2 |
| Ruff 0.17.4 lint and format | All checks passed. 35 files already formatted. |
| In-memory example | Same result and lifecycle sequence as Phase 1 |
| SQLite example | Output below |
| Locked mypy and package build | Blocked by missing cached mypy and Hatchling packages and unavailable registry access |

Python 3.14.4 used the system Pydantic 2.12.5 and SQLite 3.46.1.
Python 3.15.2 used locked Pydantic 2.14.3. Both test runs used pytest 9.2.0
and pytest-asyncio 1.4.1.post1. The Linux sandbox rejects socket send and receive
on asyncio's wakeup socket, so the local test harness used descriptor reads
and writes for loop wakeups. The harness lives outside the repository.

```text
Result — large: 42
Reopened run: completed; revision: 10
Checkpoint event sequence: 16
```

- [SQLite recovery tests](../../../../tests/features/execution/test_sqlite_recovery.py)
  terminate a real owner process, reopen the file, and prove that completed work
  remains committed. Interrupted pure work receives a new attempt. An interrupted
  external handler pauses, and committed cancellation takes precedence over dispatch.
- The same tests force event insertion failures to verify transactional rollback,
  then resume from created, ready, and validating checkpoints. They also verify
  terminal outcome preservation, workflow mismatch rejection, exclusive ownership,
  cancellation during open, revision conflicts, and database format rejection.
- The [store regression test](../../../../tests/features/execution/test_memory_run_store.py)
  rejects cancellation intent bundled with node progress.

## Known gaps

External-effect reconciliation, failure retries, and telemetry exporters are
future work. SQLite tests exercised
local files and competing processes on Linux. Cancellation is cooperative.
The [Phase 3 agent traces](../agents/Traces.md) cover the evidence append boundary
and its interaction with SQLite recovery.
The [Phase 4 FastAPI traces](../../hosts/fastapi/Traces.md) cover runtime
admission and paged event reads through the optional HTTP host.

## Phase 6 verification

Verified on 2026-11-11 on Linux.

| Check | Observed |
|---|---|
| `python -m pytest -q` on Python 3.14.4 | 178 passed, 4 service tests skipped |
| `python -m pytest -q` on Python 3.15.2 | 178 passed, 4 service tests skipped |
| Ruff 0.17.4 lint and format | Passed. 71 Python files formatted. |
| `uv lock --check --offline` | Passed. 36 packages resolved. |
| Basic, SQLite, and scripted tool examples | All ran successfully on Python 3.14.4. |
| `python examples/parallel_agents.py` | Both reviewers returned and published evidence in one run. |
| Locked all-extras sync | Blocked by an uncached aio-pika wheel and unavailable registry DNS. |
| `python -m mypy` | Blocked because mypy is unavailable. |
| `uv build --offline` | Blocked because Hatchling is unavailable in the cache. |

Tests ran from the source tree with the asyncio wakeup harness described under
Phase 2. Python 3.14.4 used system Pydantic 2.12.5 and cached pure-Python HTTP
dependencies. Python 3.15.2 used Pydantic 2.14.3. The PostgreSQL and RabbitMQ
tests require service configuration, and this environment denied Docker access.

```text
Testing: Verify the rollback path.
Operations: Monitor error rates during rollout.
Model evidence in one run: operations, testing
```

The [advanced graph tests](../../../../tests/features/execution/test_advanced_graphs.py)
exercise loop exits, limit failures, loop and group composition, ordered
reductions despite reversed completion order, reduction failures, branch
concurrency and replay budgets, sibling cleanup, and isolated agent evidence.
SQLite tests force transactional failures and verify atomic join readiness,
saved-candidate recovery, pure replay, uncertain-effect pauses, and reads of
sequential checkpoints that predate the parallel field.
