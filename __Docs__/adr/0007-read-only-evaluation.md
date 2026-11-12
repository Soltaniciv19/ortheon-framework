# ADR 0007 — Read-only evaluation of committed runs

Status — Adopted for the evaluation slice.\
Date — 2026-11-12.\
Owner: Ortheon maintainers.

## Decision

Keep schema validation and configured preconditions and postconditions in the
execution engine. The evaluation feature accepts the committed `StoredRun`
returned by inspection after a run reaches a terminal state. Reports identify
the evaluated run and revision. Evaluation produces no store writes or lifecycle
events, so a failed check or an unavailable evaluator leaves the run intact.

Use synchronous predicates for deterministic checks. An opt-in model judge
receives a versioned rubric and application-selected text evidence through an
async adapter. A bounded call produces a validated score, uncertainty, and
references to that evidence. The report keeps references and scores. The
application owns evidence selection, adapter access, and report retention.

Offline suites execute fixed cases using ordinary runtime commands. Committed
workflow failures can be asserted. Admission errors, cancellation, persistence
errors, and evaluator errors propagate. Comparisons match cases and checks by
name and require compatible judge rubrics and thresholds.

[Evaluation map](../../src/ortheon/features/evaluation/Map.md)
