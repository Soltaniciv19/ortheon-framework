# ADR 0001: A bounded in-memory execution slice

Status: Adopted for implementation; maintainer review pending.  
Author: Codex, under the requested Phase 0/1 scope.  
Date: 2026-11-11.

## Context

Repository inspection found `ARCHITECTURE.md`, `AGENTS.md`, and a minimal package
manifest, with no source, tests, prior runtime contract, or Git history. References
to a migrated implementation and completed later phases therefore described an
unavailable predecessor, not this repository. The explicit request requires
Python 3.14+, superseding remaining Python 3.12+ references.

## Decision

Implement one execution feature and an SDK composition host. Keep correctness
records, transition guards, and the atomic `RunStore` protocol in Core. Do not
create unimplemented features, a Foundations package, compatibility shims, or
infrastructure adapters.

Support a single-entry DAG with sequential nodes and deterministic single-choice
routing. Require identical adjacent schema classes and pass whole outputs to the
next node. Support strict Pydantic validation, declared top-level JSON state
replacements, pre/postconditions, cooperative cancellation, and handler timeouts.
These explicit rules provide an executable contract without introducing an input
binding language, reducers, or a parallel scheduler.

Limit this slice to declared pure handlers. Do not add retries or recovery before
effect classification and durable evidence exist. Purity is an application
contract; Python handlers are not sandboxed.

Use immutable JSON bytes inside frozen runtime records. Commit the aggregate,
attempts, provisional and final results, revision, latest checkpoint, and ordered
lifecycle events through one optimistic write boundary. JSON keeps application
objects from mutating history and avoids a future dependency on pickle. The
memory connector remains nondurable; retaining a checkpoint is not resume support.

Use Pydantic 2 with Python 3.14 support for boundary validation rather than writing
a new schema system. Keep the remaining runtime on the standard library. Run
development tools and the installed-package example on Python 3.14+.

## Consequences

The SDK can run typed workflows locally without credentials or network services.
A future durable connector can preserve the atomic contract, but requires format
and interrupted-attempt rules before being enabled. The initial graph fingerprint
is descriptive metadata, not a hash of callable code. Applications identify code
changes through workflow versions.

No public API promises retries, external tool execution, durability, resume,
distributed workers, streaming, or agents. Their architecture remains a roadmap.
The normative behavior is in the [runtime contract](../runtime-contract.md), and
executed checks are recorded in the [feature traces](../../src/ortheon/features/execution/Traces.md).
