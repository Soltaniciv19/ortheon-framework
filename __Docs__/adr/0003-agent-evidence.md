# ADR 0003 — Agent evidence in the atomic run store

Status: Adopted for Phase 3.\
Author: Codex.\
Date: 2026-11-11.

## Context

A tool can have an external effect before its node returns. Keeping tool evidence
only in the final answer or in a separate writer would leave incomplete or
inconsistent records during crashes, cancellation, and store failures.

## Decision

Run the provider and tool loop as an ordinary external-effect workflow node.
The execution engine provides an attempt-bound evidence callback. One guarded
`RunStore.commit` appends each normalized model response, authorized tool
intent, and tool outcome to the active attempt and publishes its event and
checkpoint. Core validates append-only ordering and requires matching intent
before a receipt. A successful receipt requires an actual tool return, strict
schema validation, finite JSON, and successful publication.

Keep Phase 3 dispatch sequential with at most one tool proposal per model
response. The configured tool policy makes the authorization decision in code.
Raw normalized turns and receipts stay in the journal. A rolling window and
optional summary shape the model-facing request. A tool receipt comes from
the validated handler result.

## Consequences

SQLite format 1 retains its tables and accepts Phase 2 snapshots with an omitted
evidence field. Phase 3 agent runs use new event kinds and require a Phase 3
reader. Agent interruptions before a committed candidate pause for external
reconciliation, including interruptions after a verified receipt. Recovering
mid-loop would require a separate continuation and idempotency contract. When a
candidate exists, the runtime resumes directly at workflow validation.

See the [runtime contract](../runtime-contract.md) and
[agent evidence](../../src/ortheon/features/agents/Traces.md).
