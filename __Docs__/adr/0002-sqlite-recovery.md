# ADR 0002 — Exclusive SQLite ownership and checkpoint recovery

Status: Adopted for Phase 2.\
Author: Codex.\
Date: 2026-11-11.

## Context

The first runtime used the same guarded commit for lifecycle state, checkpoints,
and events, but its store only lived in memory. Durable recovery needs a
compatible workflow definition and a way to distinguish recorded work from
handlers interrupted before their return was committed.

## Decision

Use SQLite's exclusive locking mode and one connection for the life of
`sqlite_runtime(path)`. The local filesystem releases the lock when the owner
process exits. A second opener fails immediately. Database format 1 stores the
latest run aggregate and checkpoint alongside append-only lifecycle event rows.
One SQL transaction compares the revision, checks the existing Core guards,
writes the checkpoint, and appends events. Both stores share commit record
creation. The SDK closes owned work before releasing the database.

Require the same workflow ID, version, and structural fingerprint for recovery.
Authors increment the workflow version when executable behavior changes. The
existing driver continues from a committed cursor or validates a saved candidate.
For an interrupted pure handler it first closes the previous attempt and then
creates a new one with the same input. For an interrupted external handler
without a saved return it pauses with explicit uncertain evidence.

## Consequences

The file is intended for one local runtime at a time. It keeps the latest
checkpoint and complete lifecycle history per run. Format changes require an
explicit compatibility decision. Applications can inspect paused runs and
reconcile effects outside the framework. An in-framework resolution API requires
an effect-evidence contract. See the [runtime contract](../runtime-contract.md)
and [execution traces](../../src/ortheon/features/execution/Traces.md).
