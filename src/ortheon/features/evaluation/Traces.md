# Evaluation — Traces

Verified November 12, 2026 on Python 3.14.7 with the locked extras, starting
from `a5c7b5d`.

| Check | Observed result |
|---|---|
| `uv run --no-sync pytest -q tests/features/evaluation tests/contracts` | 23 passed, including the import-boundary test. |
| `uv run --no-sync pytest -q` | 200 passed, 4 skipped. The service tests skipped because `ORTHEON_TEST_POSTGRES` was unset. |
| Ruff lint and format | Both passed. |
| Strict mypy for the SDK exports, evaluation feature, tests, and example with `--follow-imports=silent` | No issues in 7 files. |
| Repository-wide `uv run --no-sync mypy --no-incremental` | 13 pre-existing errors in 4 files covering execution assignments and tool handler typing. |
| `uv build` and the evaluation example from source and in an isolated wheel environment | Both distributions built. The example printed `Regression in double_21: run_output` in both environments. |

The [run tests](../../../../tests/features/evaluation/test_run.py) cover strict
output equality, rejected candidates, unverified tool evidence, receipt reads
after reopening SQLite, revision preservation, malformed judge assessments,
deadlines, and cancellation. The [suite tests](../../../../tests/features/evaluation/test_suite.py)
cover fixture isolation, expected workflow failures, admission errors, suite
cancellation, name-based matching, and deterministic and judge regressions.
Judge tests use scripted adapters.
