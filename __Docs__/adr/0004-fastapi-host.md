# ADR 0004 — HTTP admission and replay from committed events

Status: Adopted for Phase 4.\
Author: Codex.\
Date: 2026-11-11.

## Context

An HTTP caller needs an inspectable run ID before a handler finishes.
Reconnecting event clients need the same sequence after disconnection or a
SQLite restart. Run transitions and durable events already share one atomic
commit boundary.

## Decision

Mount an optional FastAPI router with an explicit authorization dependency
and workflow registry. The router owns a bounded set of command tasks during
its lifespan. The runtime signals admission once creation commits or an
eligible checkpoint loads. The host returns `202` then. Cancellation and
shutdown use the runtime's existing cooperative path.

SSE pages the committed event history with the sequence as the event ID.
SQLite uses the existing event index, and memory slices the event tuple.
`RunEventReader` is an optional read capability to preserve compatibility
with injected stores. A caught-up terminal or paused stream closes. No
database format change is required.

## Consequences

An accepted command may later finish, fail, cancel, or pause according to the
runtime. Clients can supply a UUID to correlate a submission with a run even
if the response is lost. Authorization decisions stay with the application.
Run inspection can expose workflow output to authorized callers. Events carry
lifecycle metadata. Independent dispatch and reconciliation require runtime
contracts for those operations.
