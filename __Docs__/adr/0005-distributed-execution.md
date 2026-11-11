# ADR 0005 — Leased runs and a PostgreSQL dispatch outbox

Status: Adopted for Phase 5.\
Date: 2026-11-11.

## Context

Workers need to recover the latest committed execution boundary after a process
dies. Submission and broker publication can fail independently. A worker that
lost ownership may still be running Python code.

## Decision

Use the run as the unit of dispatch. Each RabbitMQ message carries its UUID.
A worker claims the run in PostgreSQL and passes a lease-bound store to the
existing runtime. The runtime selects nodes, classifies interrupted attempts,
and proposes all lifecycle transitions.

Store the dispatch due time alongside the checkpoint. Creation writes it in the
same transaction as the initial state and events. A relay reserves a due run
with `FOR UPDATE SKIP LOCKED` and advances the due time before publishing.
The row remains eligible for later publication until a worker settles the run.
A lost publish response can produce duplicate messages.

PostgreSQL assigns lease deadlines using its own clock. A random claim token
changes on each takeover. Each execution commit requires the current revision
and an unexpired matching token on the locked run row. Terminal or paused
commits clear the dispatch due time atomically.

Remote cancellation submits the runtime's guarded intent transition at the
current revision. The worker heartbeat detects that intent, stops the local
driver, and releases the claim. A worker loading the cancelling checkpoint
finalizes cancellation. Worker shutdown stops its local driver and allows its
lease to expire so another worker can recover the checkpoint.

## Consequences

One worker drives a run at a time under a valid lease. An expired worker may
still be finishing code or an external operation. Its stale writes are fenced.
A subsequent worker replays eligible pure work, validates an existing
candidate, or pauses an uncertain effect for reconciliation.

The relay and workers can be restarted independently. Use the same database
schema, queue, and compatible workflow registry across a deployment.
Infrastructure failures exit the affected process so its supervisor can restart
it. A lost database commit response requires inspection of committed state.
