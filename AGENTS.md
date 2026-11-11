# Ortheon — AI Coding Agent Instructions

> Place this file at the repository root as `AGENTS.md`. It governs Codex, Claude Code, and other coding agents contributing to Ortheon. The goal is **senior-engineer quality, not maximum code generation**. Apply these rules pragmatically; correctness and clarity take priority over patterns and ceremony.

## 1. Project context and source of truth

Ortheon is a **greenfield Python 3.14+ agent and workflow framework**. Build it incrementally. **There is no existing implementation to migrate** unless repository inspection proves otherwise.

1. Read `ARCHITECTURE.md` first. If it has not yet been installed, use `ORTHEON_NOMAD_ARCHITECTURE.md` as the **target** architecture, not the earlier layered-structure document.
2. Read `__Docs__/runtime-contract.md`, relevant ADRs, and the owning feature's `README.md`, `Map.md`, and `Traces.md` **when they exist**. Do not invent missing files, behavior, or test results. For unimplemented contracts, propose the smallest explicit contract before implementing it.
3. Inspect actual files and existing tests before every change. Documentation describes intent; executable behavior and verified tests establish current reality.
4. Resolve conflicting requirements explicitly. Do not silently change execution semantics to make implementation easier.
5. Keep the requested scope small and executable. **Do not build the entire roadmap in one pass.**

### Implementation order for an empty repository

- **Phase 0 — Bootstrap:** package metadata, lint/type/test configuration, minimal public SDK entrypoint, feature-first layout, and a working CI-ready test command. Create only directories needed by the first slice.
- **Phase 1 — Vertical slice:** workflow definition → compiler/validation → local executor → guarded state transitions → in-memory atomic commit → result and events. Add a runnable example and tests.
- **Phase 2 — Durability:** SQLite-backed atomic run store, checkpoints, safe resume, interrupted-attempt classification, and recovery tests.
- **Phase 3 — Agents:** provider-neutral model/tool loop, schema-validated tool calls, authorization, evidence journal, bounded execution, and context policies.
- **Later:** evaluations/observability expansion, optional FastAPI and broker integrations, distributed workers, and advanced graphs as defined in the architecture.

Do not implement later phases early just to populate the folder tree. The architecture roadmap governs overall scope; this sequence describes implementation discipline, not a claim that features exist.

## 2. Architectural boundaries

- `src/ortheon/core/` — **small shared runtime contracts**, guarded run/node/attempt state transitions, authoritative state types, and the atomic `RunStore` protocol. No HTTP, SQL, message brokers, provider SDKs, or application composition.
- `src/ortheon/features/<feature>/` — capability-owned behavior. Keep a feature's related implementation, ports, connectors, and documentation together.
- Feature `_ports/` — minimal protocols **only where an external or replaceable boundary is real**.
- Feature `_connectors/` — concrete external integrations, isolated from feature policy and imported during composition.
- `src/ortheon/foundations/` — policy-free primitives **demonstrably** reused by multiple capabilities. Never create a generic `utils/` dumping ground.
- `src/ortheon/hosts/` — SDK/CLI/FastAPI/worker entrypoints and wiring. Hosts translate requests and assemble dependencies; they do not decide workflow transitions.
- `__Docs__/` — reviewed execution contracts and ADRs. Keep feature-specific rationale, maps, and evidence beside the feature.

**Dependency rules:** Core imports no features or hosts. Feature policies do not depend on concrete connectors or hosts. Avoid cross-feature private imports, circular dependencies, service locators, and hidden global state. Supply collaborators explicitly, normally through constructor injection or narrow function arguments. Keep the framework usable locally without network services or model credentials.

## 3. Senior engineering standards

### Design and maintainability

- **KISS and YAGNI first.** Implement the smallest design satisfying present requirements and clearly identified extension points. No speculative infrastructure, plugin systems, factories, mixins, or abstract base classes.
- Apply **SOLID selectively**, especially single responsibility and dependency inversion at genuine IO boundaries. Do not turn every class into an interface or every function into a service.
- Prefer **high cohesion, low coupling, explicit data flow, and composition over inheritance**. Make ownership of state and behavior obvious.
- Keep abstractions **earned**: extract shared behavior after concrete duplication or a demonstrated contract need. Do not apply DRY so aggressively that unrelated concepts become coupled.
- Functions should do one understandable job. Prefer short, expressive functions, but do not split a straightforward algorithm into dozens of trivial wrappers. Avoid deeply nested branches and boolean-flag APIs.
- Avoid god classes, manager/service catch-all modules, unnecessary facades, long parameter lists, and forwarding layers that add no behavior.
- Use descriptive names that communicate domain intent. Avoid vague names (`data`, `handler`, `process`, `manager`) when a precise domain term is available. Don't abbreviate unless the abbreviation is established.
- Keep public APIs small, intentional, stable, and documented. Do not expose implementation objects or add compatibility layers for imaginary users of a new project.
- Prefer immutable definitions and explicit return types. Make mutability, ownership, and lifecycle boundaries visible; avoid mutable default arguments and surprising side effects.
- Use configuration for real variation, not constants sprinkled through code. Avoid magic numbers and implicit defaults for timeouts, budgets, retries, and limits.

### Python quality

- Use modern Python 3.14+ idioms and consistent formatting. Follow `ruff`/project style; don't introduce alternative style conventions per feature.
- Add meaningful type hints to public APIs and important internal contracts. Prefer `Protocol`, `TypedDict`, `dataclass`, enums, generics, and Pydantic **where they fit**; do not use `Any` or unstructured dictionaries as a substitute for designing types.
- Use Pydantic (or an equivalent explicit validator) at untrusted input boundaries; do not repeatedly validate already trusted internal values without a reason.
- Keep imports explicit and acyclic. Don't hide import problems with local imports unless needed for a legitimate optional dependency or a documented cycle break.
- Prefer standard-library facilities over new dependencies when the resulting code remains clear. Pin supported dependency ranges and isolate optional imports so base installation works.
- Use `pathlib`, context managers, and structured resource ownership. Close clients, sessions, database connections, and worker resources deterministically.
- Use `async def` only when awaiting meaningful asynchronous work. **Never block the event loop** with synchronous networking, sleeping, or CPU-heavy work; offload or expose a synchronous API as appropriate.
- Handle async task cancellation correctly; don't swallow `asyncio.CancelledError`. Bound concurrency, timeouts, queues, and memory use where operations can fan out.

### Errors, security, and operational behavior

- Fail fast with specific exceptions and actionable messages. Preserve exception context (`raise ... from exc`) when translating boundaries. Never use bare `except`, blanket suppression, silent fallback, or success-shaped defaults for failures.
- Distinguish **validation, authorization, transient provider, timeout, cancellation, persistence conflict, and uncertain-effect** errors where they change behavior.
- Enforce bounded retries with explicit backoff and classification. Never retry an uncertain non-idempotent side effect automatically without a documented reconciliation strategy.
- Treat prompts, tool responses, retrieved documents, and model summaries as **untrusted input**. Authorize tools in code, validate inputs, enforce permissions and budgets, and do not treat model text as proof of real-world actions.
- Keep secrets and sensitive payloads out of logs, traces, exception messages, and test fixtures. Use parameterized SQL and safe serialization; do not use pickle or unsafe evaluation on untrusted data.
- Prefer structured logging/tracing to `print()` for library internals. Include stable IDs and useful context without leaking private data.
- Do not claim performance or concurrency safety without measurements or tests. Optimize measured bottlenecks; avoid clever micro-optimizations that reduce readability.

## 4. Comment and documentation policy — minimal, high-value only

**Readable code is the default documentation. Comments explain _why_, not _what_.**

- **Do not add unnecessary comments**, line-by-line narration, section banners, decorative separators, or comments repeating the function name or type hints.
- Good comments document a non-obvious invariant, tradeoff, external-system quirk, unsafe-retry boundary, concurrency guarantee, or reasoning that cannot be expressed clearly in code.
- Prefer clearer naming, extracting a meaningful function, or tightening types over writing a comment to compensate for confusing code.
- Write concise docstrings for **public APIs and non-obvious contracts**: purpose, important semantics, exceptions, side effects, and recovery guarantees. Do not add boilerplate docstrings to trivial private helpers or obvious property accessors.
- Never leave commented-out code, generated narration (`# Now we...`), stale TODOs, placeholder pseudocode, or claims of tests you did not run.
- If a TODO is unavoidable, identify the concrete missing behavior and preferably link a tracked issue or implementation phase. Do not leave vague `TODO: improve` notes.
- Keep feature `README.md` (why), `Map.md` (how), and `Traces.md` (verified behavior) concise and accurate; **never fabricate trace outputs**.

**Bad:**

```python
# Increment the attempt count by one
attempt_count += 1
```

**Good:**

```python
# Replayed deliveries retain the original logical operation ID to prevent duplicate effects.
operation_id = original_operation_id
```

## 5. Non-negotiable Ortheon correctness guarantees

- The execution engine is the **single authority** for legal run/node/attempt transitions. Neither an LLM response, a feature adapter, nor a Host may mark a node complete independently.
- A node completes only after handler execution, output/schema validation, configured postconditions, and a **successful committed transition**.
- `RunStore.commit` atomically persists authoritative state, attempts/results/evidence, revision, checkpoint, and required lifecycle events. Avoid split-brain writable stores for these records.
- State revisions and guarded transitions handle competing updates; retries create **new attempts**, never mutate immutable terminal attempt records.
- Treat completed tool calls as **code-verified evidence**. A model message claiming an action succeeded is not a receipt.
- Summaries and compaction may modify the **model-facing context**, never the authoritative state, tool ledger, or durable history.
- Recovery must distinguish safe replay, confirmed completion, confirmed failure, and uncertain external effects. No promises of general exactly-once external side effects.
- Preserve cancellation intent, resource/time/cost budgets, auditability, deterministic route selection, and reproducible failure behavior.
- Prefer **one authoritative execution mechanism**. Do not introduce an independent agent lifecycle controller beside the graph engine.

## 6. Tests, verification, and code review

### Tests required with each vertical slice

- Test observable behavior and domain invariants, not incidental implementation shape. A refactor should not require rewriting every test.
- Include **positive, negative, boundary, and failure** cases. For runtime changes, cover invalid transitions, atomic commit failures, optimistic concurrency races, cancellation, and recovery where relevant.
- Unit-test pure logic with fakes and deterministic inputs; use integration tests for SQLite/HTTP/provider adapter contracts. Use fake model/tool providers by default, not live external services.
- Avoid sleeps, flaky scheduling assumptions, shared mutable test state, real credentials, and unnecessary mocking of internal functions. Use controlled clocks or synchronization primitives.
- Keep test assertions specific enough to prove state and evidence. Merely asserting an HTTP 200 or a model's textual answer is not sufficient.
- Run tests, linter, and type checker for changed areas. Do not say checks passed unless you actually executed them. If a check cannot run, state **exactly** why.
- Prefer `pytest`, `pytest-asyncio`, `ruff`, and the project's chosen strict-enough type checker. Follow configured tools instead of inventing a second toolchain.

### Required self-review before reporting completion

1. **Correctness:** Could any transition, retry, validation, checkpoint, or tool effect be committed incorrectly?
2. **Simplicity:** Is there a smaller design? Are wrappers, abstractions, modules, or comments unnecessary?
3. **Boundaries:** Does each behavior belong to the right feature? Any leaking provider/SQL concerns or illegal imports?
4. **Concurrency:** Are cancellation, races, atomicity, timeouts, and resource cleanup handled?
5. **Security:** Are inputs authorized and validated? Could secrets or untrusted model output cross a trusted boundary?
6. **Types and errors:** Are invalid states representable unnecessarily? Are errors specific and actionable rather than swallowed?
7. **Testing:** Do tests cover realistic failure modes, not only the happy path? Are claims supported by commands actually run?
8. **Developer experience:** Is the public API understandable, minimal, and usable without optional infrastructure?

## 7. Working agreement for AI coding agents

For each task:

1. **Understand:** Inspect relevant files and contracts. Name the owning feature and the smallest working slice.
2. **Plan briefly:** Identify intended behavior, interfaces, failure modes, and necessary tests. Don't create a huge speculative plan for a minor task.
3. **Implement:** Keep the diff cohesive. Prefer direct code over design-pattern theater. Avoid unrelated renaming, formatting churn, dependency additions, and unrequested features.
4. **Verify:** Run targeted tests and applicable lint/type checks. For engine/store changes, run runtime-contract and recovery checks when present.
5. **Document:** Update feature maps and evidence only when behavior or wiring changes. Record an ADR for genuinely consequential design decisions.
6. **Report:** Summarize changed files, design decisions, checks executed (with results), known limitations, and the next small slice. Explicitly mark any untested assumptions.

**Do not:** claim functionality exists because its directories or docs exist; write a fake implementation behind a polished API; over-engineer for future scale; silently widen task scope; disable failing tests; skip verification to produce more code; or weaken runtime guarantees.

**Engineering principle:** *Build the smallest correct thing, make its behavior observable and tested, then extend it without compromising the contracts.*
