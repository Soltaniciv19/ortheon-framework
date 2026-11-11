# ADR 0006 — Bounded loops and parallel groups in the execution engine

Status: Adopted for Phase 6.\
Date: 2026-11-11.\
Author: Codex.

## Context

The engine previously tracked one eligible node and one latest active attempt.
Phase 6 needs concurrent branches and repeated node invocations while keeping
terminal attempts immutable and preserving the existing checkpoint contract.
Agents already expose ordinary workflow nodes with attempt-scoped evidence.

## Decision

A `Loop(entry, repeat_from, max_iterations)` declares one bounded back edge.
The compiler expands disjoint loop regions into distinct invocations before
admission. The first invocation retains the declared ID. Later invocations
use `node#2`, `node#3`, and so on. Routers use the declared IDs and the compiler
maps them to invocation IDs. Choosing the back edge at the iteration limit
fails the run with `LOOP_LIMIT`.

A `ParallelGroup` declares a fork, ordered single-node branches, and a join.
Fork completion activates the whole group in one commit. Each branch validates
and commits its own output and evidence. The last successful branch makes the
join ready in the same commit. The join receives an output reduction in declared
branch order. It sees the fork state with reduced branch replacements, and
publishes that state only when the join completes. A conflicting key requires
an explicit reducer. Reducers are synchronous, deterministic callbacks.

The run aggregate stores the active branch IDs and uses the pending join as
its cursor while the group is active. Core guards check transitions and
correlation. A single driver owns every branch task, serializes commits,
and joins all owned work during cancellation and failure cleanup. Recovery
reuses saved candidates, replays pure interruptions, and pauses the whole run
when any in-flight external or journaled attempt is uncertain.

`RunLimits` optionally caps attempt starts and concurrent branches within a
run. Every committed start consumes one slot, including interrupted work.
Agents continue to enforce their own turn, tool, context, and deadline limits.
Agent instances compose as branch nodes with attempt-local contexts and evidence.

## Consequences

Prior workflow fingerprints and snapshots remain readable. Loop bounds,
branch order, reducer keys, and run limits affect the fingerprint. The
workflow version tracks callable changes. The engine continues using a single
atomic store for branch and join state, lifecycle events, and evidence.

Loop expansion grows with the number of nodes in each region and its iteration
limit. Parallel execution uses bounded batches in one process or worker. A
group can be enclosed by a loop, and a join can serve as the next group's fork.
Each branch is one node. Run limits count framework work and provider adapters
own transport and billing controls.

[Runtime contract](../runtime-contract.md#11-advanced-graphs-and-multi-agent-workflows) ·
[Execution map](../../src/ortheon/features/execution/Map.md)
