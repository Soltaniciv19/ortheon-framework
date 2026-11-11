# Agents — Traces

Verified on Linux on 2026-11-11 from Phase 2 baseline `073e04b`.

## Executed checks

| Check | Observed |
|---|---|
| `python -m pytest -q` on Python 3.14.4, Pydantic 2.12.5 | 147 passed |
| `python -m pytest -q` on Python 3.15.2, Pydantic 2.14.3 | 147 passed |
| Ruff 0.17.4 lint and format checks | Passed |
| Basic, SQLite, and agent examples on Python 3.14.4 | All completed |
| Locked environment, mypy, and package build | Blocked by missing cached mypy and Hatchling packages and unavailable registry DNS |

The test and example runs used `PYTHONPATH` to load the source tree and the same
sandbox-specific asyncio wakeup workaround recorded in the
[Phase 2 execution traces](../execution/Traces.md#phase-2-verification).
The test runner used pytest 9.2.0 and pytest-asyncio 1.4.1.post1.

## Observed example

Run `uv run python examples/agent_with_tools.py` in a synced environment.

```text
In stock: 7
Status: completed
Evidence: model_response → tool_intent → tool_succeeded → model_response
```

## Behavior evidence

- [Agent tests](../../../../tests/features/agents/test_agent.py) inspect the
  checkpoint inside a tool and during the next provider call. They cover
  dispatch authorization, strict JSON arguments and results, duplicate calls,
  deadlines, budgets, failed node gates, context compaction, and the journal
  surviving cancellation.
- The same tests reject forged or rewritten receipts and inject intent and
  receipt commit failures. A rejected intent prevents dispatch. A rejected
  receipt leaves the prior intent visible and stops further execution.
- [SQLite tests](../../../../tests/features/agents/test_agent_recovery.py)
  exit a real owner process during a tool and after a receipt, reopen the
  database, and verify that recovery pauses with the original journal. They
  also verify saved-candidate recovery and reading a Phase 2 snapshot without
  the journal field.

Provider verification uses local scripted implementations. The recovery tests
exercise local SQLite files and process exits.
