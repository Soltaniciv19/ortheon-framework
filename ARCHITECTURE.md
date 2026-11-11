# Ortheon — Architecture (Nomad-Inspired, Feature-First)

> **Status:** Target architecture; Phase 0/1 implementation scope is defined by the runtime contract.  
> **Last reviewed:** 2026-11-11  
> **Audience:** Human maintainers, Codex/Claude and other coding agents, contributors  
> **Language:** Python 3.14+  
> **Principle:** **Build agents, not infrastructure. Preserve the reasons, not just the code.**  
> **Approach:** Nomad-inspired five pillars + explicit runtime correctness contracts + pragmatic ports/adapters.

**Authority and current scope:** This file defines the **target architecture**, including future capabilities. Initial inspection on 2026-11-11 found no implementation or earlier runtime contract to migrate. [The runtime contract](__Docs__/runtime-contract.md) defines the current Phase 1 execution semantics; this file governs module organization and the roadmap. [ADR 0001](__Docs__/adr/0001-initial-runtime.md) records the initial scope. Preserve runtime correctness when extending either document; later phases below are plans, not implemented functionality.

**Attribution:** Organizational concepts are adapted from [RikhoDev/NomadArchitecture](https://github.com/RikhoDev/NomadArchitecture) (main branch, reviewed 2026-11-11), especially its [README](https://github.com/RikhoDev/NomadArchitecture/blob/main/README.md), [Worldview](https://github.com/RikhoDev/NomadArchitecture/blob/main/Worldview.md), and [FEATURE_TEMPLATE](https://github.com/RikhoDev/NomadArchitecture/blob/main/FEATURE_TEMPLATE.md). NomadArchitecture is an experimental approach, not a proven universal standard. Ortheon adapts its ideas to Python and a stateful agent runtime; it does not claim to be a drop-in implementation.

---

## 1. Vision, Scope and Current Reality

**Ortheon** is a Python-first, local-first framework for building and operating **reliable AI agents and agentic workflows**. It aims to offer a cohesive developer experience comparable in purpose to LangGraph/LangChain, while making reliability and operations **first-class, batteries-included capabilities** rather than requiring a patchwork of integrations.

A developer should be able to define a typed workflow or an LLM agent, run it locally with minimal configuration, inspect execution traces, checkpoint and resume it, control context growth, and evaluate its behavior. The **same agent/workflow definition** should later run behind FastAPI or across queued workers with infrastructure adapters, not a rewrite.

### Product requirements

| Area | Framework guarantee / intended behavior | MVP or later |
|---|---|---|
| Workflow orchestration | Typed nodes, directed edges, routing, explicit run/node states, compilation validation | **MVP** |
| Agent runtime | Async model/tool loop, schema validation, streaming-ready event model | **MVP** |
| Checkpointing | Persist completed node outputs and workflow state; resume after safe boundaries | **MVP** |
| Context management | Token-aware context building, summarization, compaction and protected information | **MVP** |
| Evaluation | Built-in deterministic checks, node contracts, run evaluation API | **MVP** |
| Observability | Structured events, trace IDs, local run inspection, optional OpenTelemetry export | **MVP** |
| Reliability | Retries, timeouts, cancellation, error classification, idempotency hooks | **MVP** |
| Developer UX | Small Python SDK, CLI, useful error messages, starter examples | **MVP** |
| FastAPI | Optional REST interface and SSE run-event streaming | **Phase 4** |
| Queues & workers | Optional RabbitMQ adapter, distributed worker coordination | **Phase 5** |
| Production persistence | PostgreSQL store, concurrency-safe claims and transaction/outbox patterns | **Phase 5** |
| Multi-agent orchestration | Subagents, isolated contexts, budgets and fan-out/fan-in | **Phase 6** |
| Advanced evals | Opt-in LLM-as-judge, then offline suites and regression comparisons | **Phase 3+** |
| Visual UI | Self-hosted trace/workflow dashboard | **Later** |

**Non-goals for v0.1:** Implement every LangChain integration, a proprietary hosted service, microservices, a fully distributed scheduler, unrestricted autonomous code execution, or exactly-once external side effects.

“MVP” spans implementation Phases 1–3 below. Phase 1 alone is the in-memory graph runtime; it does not promise restart durability, agents or approvals.

---

## 2. Architectural Decision: Five Nomad-Inspired Pillars

**Decision:** Make **features the primary unit of organization and AI-coding context**, not technical layers. Continue using a modular monolith, small cross-feature contracts, ports/adapters, event-driven lifecycle events and a graph/state-machine execution model. Nomad describes *where knowledge and capabilities live*; the runtime contract describes *how execution remains correct*.

| Pillar (Nomad terminology) | Ortheon target (Python) | Responsibility | Boundary |
|---|---|---|---|
| `Core/` | `src/ortheon/core/` | Small stable domain vocabulary, immutable execution records, transition guards, cross-feature contracts, atomic `RunStore` port | **No** vendor SDKs, HTTP, SQL, queues, runtime composition |
| `Features/` | `src/ortheon/features/` | Vertical slices: graph execution, agents, context, evaluation, observability, security; each contains code + docs + local ports/connectors | Each feature owns a capability and its policies; no global `services/` dumping ground |
| `Foundations/` | `src/ortheon/foundations/` | Proven reusable, policy-free mechanisms extracted from multiple features | Must not own the run state machine or make business/routing decisions |
| `Hosts/` | `src/ortheon/hosts/` | SDK, CLI, FastAPI, future worker entrypoints and composition factories | Translate requests and wire dependencies; do not own workflow decisions |
| `__Docs/` | `__Docs__/` at repository root | Canonical runtime contract, ADRs, worldview, contributor transmission and architectural decisions | Versioned, reviewed guidance; not an unbounded scratchpad |

**Feature-local supports** (inspired by Nomad's templates):

- `_ports/`: **feature-owned** protocols for capabilities the feature requires; no concrete IO or environment assumptions.
- `_connectors/`: concrete implementations and bindings for those ports (for example a SQLite run store, an OpenAI model adapter or a local trace sink). These can depend on optional external packages.
- `README.md`: **why** the feature exists, scope, owner, public usage and constraints.
- `Map.md`: **how** the feature works, relevant state and boundaries, dependency diagram, failure/recovery behavior.
- `Traces.md`: **evidence** — reproducible example traces, test references, failure scenarios and known gaps. Never present invented execution logs as tests that passed.

### 2.1 Complementary implementation patterns

1. **Modular monolith:** a single installable `ortheon` Python distribution, not early microservices.
2. **Pragmatic hexagonal boundaries:** feature policies depend on `_ports`/shared contracts, while connectors implement them. Dependency injection is centralized in Hosts. Avoid copying a generic `domain/application/infrastructure` hierarchy into every feature.
3. **Event-driven execution:** typed lifecycle events support audit, evaluation and streaming; **events are not broker messages**.
4. **Graph-based finite-state execution:** validated definitions, guarded transitions, atomic durable commits and explicit recovery.
5. **Documentation as architecture:** features retain intent, dependency maps and observed behavior for humans and coding agents.

### 2.2 Dependency and composition rules (normative)

```text
Core                 -> Python stdlib + minimal domain dependencies only
Features/<name>      -> Core + own _ports + optional shared Foundations contracts
Feature policies     -X-> own concrete _connectors, Hosts, other features' internals
Feature _connectors  -> own _ports + Core + optional Foundations / external SDKs
Foundations          -X-> feature-specific policies or Hosts
Hosts                -> features + Core + connectors + Foundations (composition only)
Feature A <-> B      -> communicate via small Core contract or injected feature port;
                       avoid direct cross-feature internal imports or circular cycles
```

`Core` is **small but not empty**: Ortheon already has invariants that must remain centralized (legal state transitions, attempts, run revisions, checkpoint and event atomicity). Do **not** relocate these rules into multiple features merely to make the tree resemble Nomad. Conversely, do not prematurely promote a utility or feature-specific policy into Core.

**Promotion rule:** introduce a port first where its need occurs; promote a cross-feature contract to Core only after at least two genuine consumers and an ADR (except correctness-critical primitives already in Core). Promote a connector's stable, general mechanism to Foundations only when several features need it and tests demonstrate reusable behavior. A promoted mechanism must not silently transport feature business rules.

### 2.3 Logical architecture (runtime relationships, not Python import arrows)

```mermaid
flowchart TB
    SDK[Host: Python SDK] --> COMPOSE[Host composition / Runtime facade]
    CLI[Host: CLI] --> COMPOSE
    HTTP[Host: FastAPI optional] --> COMPOSE
    COMPOSE --> EXEC[Feature: Execution / Graph engine]
    COMPOSE --> AGENT[Feature: Agents]
    EXEC --> CORE[Core: Contracts + State guards]
    AGENT --> CORE
    EXEC --> CONTEXT[Feature: Context]
    EXEC --> EVAL[Feature: Evaluation]
    EXEC --> SECURITY[Feature: Security]
    EXEC --> EVENTS[Feature: Observability]
    EXEC --> STORE[Feature connector: atomic RunStore]
    AGENT --> PROVIDERS[Feature connector: Model / Tools]
    STORE --> DB[(SQLite or PostgreSQL)]
    PROVIDERS --> API[(Providers / Tools)]
    EVENTS --> SINKS[Local / OTEL connectors]
```

This diagram shows behavior-level interactions. **In code**, cross-feature coupling should use a composition-supplied interface, not a direct import of another feature's internal module. External adapters implement ports and are wired from Hosts. The engine is the only place permitted to authorize committed workflow lifecycle transitions.

---

## 3. Feature Ownership and Where Code Lives

| Capability or artifact | Location | Owns | Must not own |
|---|---|---|---|
| Shared semantics | `core/contracts/`, `core/state_machine.py`, `core/ports/` | Immutable run/node/attempt/checkpoint/event types; legal transitions; atomic `RunStore` protocol | SQL drivers, SDK wrappers, HTTP parsing |
| Workflow graph execution | `features/execution/` | Compiler, scheduler, executor coordination, state transition application, checkpoint/recovery orchestration | DB-specific SQL or provider SDKs |
| Local persistence connectors | `features/execution/_connectors/` | In-memory + SQLite implementations of **one atomic RunStore**; PostgreSQL later | Independent writable event/checkpoint stores or domain transition policy |
| LLM agent loop | `features/agents/` | Provider-neutral messages, model/tool loop, tool schemas and tool evidence handling | Vendor-specific HTTP or bypassing execution commits |
| Context | `features/context/` | Token budgeting, summarization/compaction, protected segments | Canonical run state or trusting model summaries as outcomes |
| Evaluation | `features/evaluation/` | Deterministic gates, run evaluations, optional model judges | Unreviewed mutations of completed run state |
| Observability | `features/observability/` | Event projection, trace/metrics APIs, redaction policy | Authoritative workflow state commits |
| Security | `features/security/` | Tool authorization, approvals, budgets, isolation policies | Secret-laden logs or unrestricted tool execution |
| Optional shared mechanisms | `foundations/` | Generalized serialization, telemetry utilities, retry primitives *after demonstrated reuse* | Feature policies or lifecycle decisions |
| Python SDK and runtime factory | `hosts/sdk/` + package `__init__.py` | Public facade and dependency composition | Workflow scheduling algorithms |
| CLI | `hosts/cli/` | Parsing and rendering, exit codes, user interaction | Direct storage writes or shadow state machine |
| FastAPI | `hosts/fastapi/` | Routes, SSE, auth injection and request/response mapping | Independent workflow semantics |
| Distributed workers (later) | `hosts/worker/`, `features/distributed/` | Worker host + scheduling/claims capability, under Core execution contracts | Trusting broker delivery as a successful state transition |
| Technical decision records | `__Docs__/` | Normative contracts, ADRs, onboarding and architectural history | Claims of implemented behavior without code/test evidence |

### 3.1 Feature anatomy and limits

Each nontrivial feature has this structure (folders are `snake_case` for Python; the concept maps to Nomad's `Features/<Name>/`):

```text
features/<feature_name>/
├── __init__.py          # Intentional small public boundary
├── README.md            # Why + owner + usage + guarantees
├── Map.md               # How + diagrams + ports + failure modes
├── Traces.md            # Tested examples, outcomes, evidence links
├── service.py           # Public feature behavior (only if needed)
├── ...                  # Named, cohesive implementation modules
├── _ports/              # Feature-owned Protocols (only if needed)
│   └── __init__.py
└── _connectors/         # Default adapters (only if needed)
    └── __init__.py
```

No ritual folders without a real use case: pure features may omit `_ports` or `_connectors`. The Nomad template recommends both for adapter-using features; Ortheon uses them when warranted, rather than creating empty packages. Keep tests outside the shipping package in `tests/features/<feature_name>/` and link evidence from `Traces.md`.

**Cross-feature collaboration example:** `features/agents/` can implement a `NodeHandler` protocol defined in Core and be registered by the SDK composition root. `features/execution/` runs it through the ordinary node lifecycle; it does not import `features/agents/engine.py`. A context builder is supplied through a protocol. No feature can mark an attempt `COMPLETED` by itself.

**Foundations policy:** a reusable module only moves to `foundations/` after duplicated concrete use is observed, documented and tested. Many applications will have **no** `foundations/` code initially; this is acceptable.

---

## 4. Core Execution Model

### 4.1 Definitions versus instances

- `WorkflowDefinition`: immutable, versioned graph specification (node IDs, edges, routing policies, entry and terminal nodes).
- `NodeDefinition`: registered handler + input/output schema + optional pre/postconditions + retry/timeout policy.
- `WorkflowRun`: one execution instance with `run_id`, workflow version, status, inputs, context references, state version.
- `NodeAttempt`: one attempt to execute one logical node invocation; has `attempt_id`, attempt number, phase, times, status, provisional result or failure. Worker/lease fields arrive with distributed execution. Attempt terminal states are immutable; recovery appends resolutions.
- `Checkpoint`: snapshot of committed workflow state, cursor, control state and result references at a run revision. An active-attempt snapshot requires recovery classification; it is not a resumable Python continuation. Persistence across restart requires SQLite, not the Phase 1 memory store.
- `ExecutionEvent`: typed record with `event_id`, `run_id`, optional `node_id`/`attempt_id`, event type, sequence number, timestamp and metadata.

**Never infer node completion from the model's narrative.** Only the engine marks a node complete after handler execution, schema validation, configured postconditions, and a successful state commit.

### 4.2 Node states and legal transitions

The diagram includes future retry/suspension flow. The initial slice omits retries, suspension, and uncertain-effect handling; its exhaustive guarded run, node and attempt transition tables are in [runtime contract section 4](__Docs__/runtime-contract.md#4-state-machines-and-guards); unlisted transitions are forbidden.

```mermaid
stateDiagram-v2
  [*] --> PENDING
  PENDING --> READY
  READY --> RUNNING
  RUNNING --> VALIDATING
  VALIDATING --> COMPLETED
  VALIDATING --> FAILED
  RUNNING --> FAILED
  RUNNING --> RETRY_WAIT: Safe retryable failure
  VALIDATING --> RETRY_WAIT: Safe retryable failure
  RETRY_WAIT --> READY: Retry deadline reached
  RUNNING --> SUSPENDED: Uncertain outcome or approval
  VALIDATING --> SUSPENDED: Recovery required
  SUSPENDED --> READY: Safe replay resolved
  SUSPENDED --> COMPLETED: Evidence validated and committed
  SUSPENDED --> FAILED: Definitive failure resolved
  PENDING --> SKIPPED: Unselected path
  RUNNING --> CANCELLED
  COMPLETED --> [*]
  FAILED --> [*]
  SKIPPED --> [*]
  CANCELLED --> [*]
```

The target run-level statuses are `CREATED`, `RUNNING`, `CANCELLING`, `PAUSED`, `COMPLETED`, `FAILED` and `CANCELLED`. Attempts separately track `RUNNING`, `VALIDATING`, `SUCCEEDED`, `FAILED`, `CANCELLED`, `INTERRUPTED` and `UNCERTAIN`. Retries create new attempts; they do not reopen failed attempts. Persist cancellation intent before signaling execution, and pause on unresolved external effects. Revision checks serialize racing transitions. Terminal runs cannot be resumed.

### 4.3 Node execution contract

Every registered node must support:

1. **Compile-time checks:** unique ID; handler registered; declared input/output types; referenced edges exist; reachable terminal states; routing and join policy valid.
2. **Before execution:** dependencies satisfied, input validated, preconditions evaluated, resource/permission policies checked, attempt recorded.
3. **During execution:** timeout/cancellation handling; trace events; provider/tool calls via adapters.
4. **After execution:** output schema validation; explicit postconditions; successful result + new state committed; downstream work made eligible.
5. **On failure:** classify exception; save attempt result; retry only under the node's policy and side-effect safety rules; otherwise fail or pause the run.

A validator can prove structural or concrete conditions, **not** that an LLM's statement is semantically true. For high-value operations, check externally generated artifacts, tool receipts or system-of-record state.

### 4.4 Graph semantics

For v0.1 support: single entrypoint, sequential nodes, conditional routing selecting exactly one successor, explicit terminal nodes, and declared top-level state replacements. A node runs at most once logically on the selected path, with separately numbered retries. Alternative branches may converge, but there is no parallel join. Detect invalid edges, unsafe input bindings and unreachable nodes when compiling. Reject **all cycles and parallel fan-out** until Phase 6.

Add parallel branches and fan-in later, with a **documented state merge strategy** (e.g. per-key reducers or conflict errors). Do not let parallel nodes mutate a shared Python dict without synchronization and deterministic merge rules.

### 4.5 Run algorithm (conceptual)

```text
compile(workflow) -> validate graph + node contracts
create_run(input) -> atomically persist initial run + checkpoint + events
while run is active:
    action = scheduler.next_action(committed_snapshot)
    if action starts a node:
        atomically record attempt start + checkpoint + events
        validate input + preconditions + permission
        execute with timeout/cancellation
        atomically record provisional result + VALIDATING + checkpoint + events
        validate output + postconditions
        select route and prepare declared state updates
        atomically commit result + state + successor/terminal + checkpoint + events
    else: wait for retry, pause, return terminal result, or report invariant failure
    publish committed events to optional sinks outside the transaction
```

The scheduler decides **what** runs; an executor performs **how** it runs. The engine alone validates and commits lifecycle transitions through `RunStore`. Implement `LocalExecutor` first, called directly without a broker. Later `QueueExecutor` dispatches IDs to workers while the durable store remains authoritative. Failure, conflict and cancellation handling follow the normative transition tables.

---

## 5. Checkpointing, Recovery, and Correctness

Checkpoint **committed workflow state**, not just conversation messages. The model-visible conversation is not the canonical execution ledger.

**MVP checkpoint schema:** record schema version, `run_id`, workflow/code version and definition fingerprint, `state_version` (the run revision), `state_data`, run/node statuses, cursor, completed result references, attempt metadata, retry deadline, pause/cancel information, last event sequence and creation timestamp. Attempt history may occupy separate storage tables but participates in the same atomic store contract. Use JSON-compatible data and artifact references instead of arbitrary pickled Python objects.

**Checkpoint rule:** One `RunStore.commit` atomically persists aggregate changes, attempt/result evidence, revision increment, checkpoint and required lifecycle events. Checkpoint creation, attempt start, provisional handler return, success, retry, pause/resume and cancellation; the later agent phase also records model/tool evidence boundaries. Node completion includes route selection and successor readiness or terminal run completion. Never split writable state, checkpoint and audit-event ports. Noncritical telemetry runs outside the transaction. See the [boundary matrix](__Docs__/runtime-contract.md#5-checkpoint-boundaries-and-atomicity).

**Resume rule:** Load the most recent committed checkpoint and verify exact schema/workflow/code compatibility; do not re-run completed nodes. Continue eligible idle work or explicitly resume a resolved paused run. Close interrupted active attempts as uncertain and apply the [recovery requirements](__Docs__/runtime-contract.md#6-recovery-and-effect-boundaries), using complete provisional candidates where available. Unsafe uncertain effects require reconciliation; failed terminal runs require a new run. Historical checkpoints are read-only, not rewind commands.

**Distributed correctness:** Broker delivery is typically *at least once*. There is no general exactly-once execution for external effects. Use stable idempotency keys, attempt IDs, leases/fencing tokens, optimistic concurrency and, where needed, an outbox and external reconciliation. Automatic retry of non-idempotent side effects should be disabled unless explicitly configured as safe.

For MVP durability, use SQLite with exclusive process ownership, serialized writes and one active attempt per run; a second runtime process must fail ownership acquisition. Phase 1 uses the same atomic contract in memory without restart durability. PostgreSQL becomes the recommended store for multi-worker concurrency.

---

## 6. Agent Engine and Tool Execution

The planned `features/agents/` capability will provide a provider-independent loop:

1. Build model input from context policy and committed state.
2. Call an injected `ModelProvider`.
3. Parse structured text/tool calls; validate tool arguments with Pydantic.
4. Authorize tool use; record intent and attempt; execute via `ToolExecutor`.
5. Record actual tool results, errors and evidence in engine-owned state.
6. Continue until final answer, step limit, time/cost limit, cancellation or failure.

Use interfaces for provider capabilities (tool calling, structured output, streaming, context size and usage accounting). Fail clearly if an adapter does not support a required capability. Ensure streaming assemblers properly reconstruct tool calls before execution.

**Tool contract:** `name`, `description`, `input_schema`, `output_schema` (when available), `execute`, permissions, timeout, retry/idempotency classification. Tools should be independently unit-testable. An LLM must never write trusted `tool_succeeded=True`; code records execution outcomes.

The planned Phase 3 agent is a feature-owned node handler using injected ports and the shared run state machine. Persist tool intent/authorization before dispatch and receipts afterward. Durable history does not imply arbitrary agent-loop continuation: whole-node replay after effectful tools requires an explicit replay strategy preserving logical calls/results, otherwise pause for reconciliation.

---

## 7. Context Engine: Summarization and Compaction

Treat these as related but different operations:

- **Summarization:** produce a concise semantic representation of older interactions / useful knowledge.
- **Compaction:** remove, replace or compress model-facing context (e.g. stale tool payloads, redundant messages) to fit a token budget.
- **Checkpointing:** persist exact workflow progress and outputs; not interchangeable with summarization.

The planned `features/context/` capability should accept a configurable `ContextPolicy` with utilization threshold, recent-message window, token budgeting, summary provider and protected segments.

**Critical invariants:**

- Keep raw messages and tool results in durable history or artifact storage; compact only the **context view** passed to the model.
- Preserve pending tool-call/result pairing, current task, user constraints, approved decisions and engine-verified facts.
- Treat summaries as lossy, model-generated material, labeled with provenance and source ranges; never as authoritative proof of completed work.
- Summarization errors must not corrupt run state; fall back to a safe context strategy or fail explicitly.
- Provide token accounting and tests for long conversations.

Design `ContextStrategy` as a pluggable policy (e.g. `SlidingWindow`, `SummaryThenWindow`, `ToolResultCompaction`).

---

## 8. Evaluation and Observability Out of the Box

### Evaluation

- **Synchronous deterministic gates**: input/output schemas, preconditions, postconditions, budget and policy checks; can block a node from completing.
- **Asynchronous / sampled evaluations**: output quality, groundedness, usefulness; should not retroactively overwrite a committed execution result without an explicit separate policy.
- **Opt-in model judges**: require an explicitly configured evaluator model and report scores with rubric version, run ID, evidence and uncertainty. They are assessments, not proofs.
- **Offline regression suites** (later): fixed examples and expected assertions, test multiple provider/prompt/context configurations; run locally and in CI.

### Observability

Emit typed events such as:

```text
RunStarted, NodeScheduled, NodeAttemptStarted, ModelCallStarted,
ModelCallCompleted, ToolCallStarted, ToolCallCompleted,
ContextCompacted, CheckpointSaved, EvaluationFinished,
NodeCompleted, NodeFailed, RunPaused, RunCompleted, RunFailed
```

Include correlation IDs, run/node/attempt IDs, durations, token and estimated cost usage, exception category, checkpoint version, artifact IDs. Store essential execution history locally by default; support an optional OpenTelemetry exporter. Keep **business state**, **durable audit events**, and **high-volume telemetry** conceptually separate.

Sensitive prompts, secrets, PII and tool payloads should be redacted or omitted by policy. Provide local CLI inspection before investing in a full web dashboard.

---

## 9. External Interfaces (Optional Adapters)

### FastAPI

Use `mount_ortheon(api, runtime, workflows, authorize=dependency, prefix="/ortheon")`. The caller supplies the authorization dependency. The route and SSE implementations live in `hosts/fastapi/` and delegate all commands to `features/execution/` via the injected runtime facade. The adapter exposes these routes.

```text
POST /ortheon/runs                  start a run
GET  /ortheon/runs/{run_id}         status + metadata
GET  /ortheon/runs/{run_id}/events  SSE event stream
POST /ortheon/runs/{run_id}/execute drive existing eligible run
POST /ortheon/runs/{run_id}/resolve record a recovery decision
POST /ortheon/runs/{run_id}/cancel  request cancellation
POST /ortheon/runs/{run_id}/resume  resume eligible run
GET  /ortheon/runs/{run_id}/checkpoints  checkpoint metadata
```

HTTP only translates commands/queries; it must not implement workflow decisions. Protect mounted routes through explicit authn/authz configuration; never silently expose administrative routes on public interfaces. Use bounded SSE buffers and replay cursors for reconnection.

### Task brokers and workers

`TaskBroker` is a Phase 5 feature-owned port; the local runtime calls its executor directly and does not require an `InProcessBroker`. Queue messages carry **run/node/attempt identifiers**, not entire mutable execution state. Workers claim tasks from the authoritative database, run the executor, and commit results; the broker merely delivers work. Before Phase 5, define ack/retry/dead-letter semantics, lease expiry, fencing, worker shutdown and cancellation propagation.

RabbitMQ is a feature connector / optional integration, **not** a dependency required to import or use Ortheon.

---

## 10. Target Repository Layout (Feature-First Python)

This is the **target**, not a promise that every module exists today. Use Pythonic lowercase package directories while retaining Nomad's five conceptual pillars and docs file names.

```text
ortheon/
├── pyproject.toml
├── README.md
├── ARCHITECTURE.md                       # This document in repository
├── AGENTS.md                             # Short agent entrypoint, rules + links
├── src/ortheon/
│   ├── __init__.py                        # Stable public API; re-exports only
│   ├── runtime.py                         # Compatibility shim if currently imported
│   ├── core/                              # The DNA: shared semantics + invariants
│   │   ├── __init__.py
│   │   ├── contracts/
│   │   │   ├── workflow.py                # Workflow/NodeDefinition, NodeResult
│   │   │   ├── run.py                     # Run, NodeAttempt, statuses, revisions
│   │   │   ├── checkpoint.py
│   │   │   └── events.py
│   │   ├── state_machine.py               # Pure transition guards
│   │   └── ports/
│   │       └── run_store.py               # Atomic RunStore; no split writes
│   ├── features/
│   │   ├── execution/                     # Compile, schedule, execute, recover
│   │   │   ├── README.md
│   │   │   ├── Map.md
│   │   │   ├── Traces.md
│   │   │   ├── compiler.py
│   │   │   ├── scheduler.py
│   │   │   ├── service.py                  # Engine command/use-case boundary
│   │   │   ├── recovery.py
│   │   │   ├── _ports/                     # Executor/clock/etc. if needed
│   │   │   └── _connectors/
│   │   │       ├── local_executor.py
│   │   │       ├── memory_run_store.py
│   │   │       └── sqlite_run_store.py
│   │   ├── agents/
│   │   │   ├── README.md
│   │   │   ├── Map.md
│   │   │   ├── Traces.md
│   │   │   ├── engine.py                   # Model-tool loop
│   │   │   ├── messages.py
│   │   │   ├── tools.py
│   │   │   ├── _ports/                     # ModelProvider, ToolExecutor
│   │   │   └── _connectors/               # Provider adapters when implemented
│   │   ├── context/
│   │   │   ├── README.md
│   │   │   ├── Map.md
│   │   │   ├── Traces.md
│   │   │   ├── manager.py
│   │   │   └── strategies.py
│   │   ├── evaluation/                    # Validators, eval runners, optional judges
│   │   ├── observability/                 # Event projections, traces, redaction
│   │   ├── security/                      # Policy, authorization, approvals
│   │   ├── distributed/                   # Later: task/lease orchestration
│   │   └── multi_agent/                   # Later: subagent coordination
│   ├── foundations/                       # Only proven cross-feature mechanisms
│   │   └── __init__.py
│   └── hosts/
│       ├── sdk/
│       │   ├── runtime.py                 # Public facade
│       │   └── composition.py             # local_runtime() and dependency wiring
│       ├── cli/                           # argparse/Typer CLI adapters
│       ├── fastapi/                       # Optional REST + SSE adapter
│       └── worker/                        # Later: worker entrypoint
├── tests/
│   ├── core/
│   ├── features/
│   │   ├── execution/
│   │   ├── agents/
│   │   ├── context/
│   │   ├── evaluation/
│   │   ├── observability/
│   │   └── security/
│   ├── hosts/
│   ├── integration/
│   ├── recovery/
│   └── contracts/
├── examples/
│   ├── basic_workflow.py
│   └── agent_with_tools.py
└── __Docs__/
    ├── Worldview.md                      # Design intent and non-goals
    ├── Transmission.md                   # Read-first guide for humans/agents
    ├── runtime-contract.md               # Normative execution semantics
    ├── feature-template.md               # README/Map/Traces skeleton/checklist
    ├── changes/                           # Optional human-reviewed change trails
    └── adr/
        └── 0001-initial-runtime.md        # Initial scope and contract decisions
```

**Repository conventions:**

- `Core/Features/Foundations/Hosts` are **conceptual pillars**; actual Python import paths are `ortheon.core`, `ortheon.features`, `ortheon.foundations`, `ortheon.hosts`.
- Use **one installable distribution** with the existing package/project name until the packaging manifest is reviewed. Optional extras such as `ortheon-framework[fastapi]`, `[postgres]`, `[rabbitmq]`, `[otel]` are illustrative and must match actual `pyproject.toml` metadata before publishing.
- Feature documents are colocated with feature code; global normative architecture and ADRs live under `__Docs__/`.
- Do not mechanically recreate absent features or speculative adapters; an illustrative tree is not a TODO list.
- Keep public imports (`from ortheon import ...`) stable; expose implementations through a small facade rather than `ortheon.features.execution.scheduler` imports by application authors.
- **Never simultaneously maintain** `docs/runtime-contract.md` and `__Docs__/runtime-contract.md` as separate authoritative copies. Move, update links, and verify in one change set.

---

## 11. Public Python API and Host Contract

```python
from ortheon import Effect, ExecutionContext, Node, NodeResult, Workflow, local_runtime


async def double(value: int, context: ExecutionContext) -> NodeResult[int]:
    return NodeResult(value * 2)


workflow = Workflow(
    id="double",
    nodes=(Node("double", double, int, int, effect=Effect.PURE),),
    entry="double",
    terminals=frozenset({"double"}),
    input_schema=int,
)

runtime = local_runtime()
try:
    result = await runtime.run(workflow, input=21)
    assert result.output == 42
finally:
    await runtime.close()
```

`local_runtime` is exported from `ortheon` but implemented/wired in `hosts/sdk/`. This initial slice uses memory only; database paths and restart recovery are not supported. The host supplies the execution feature and connectors; application authors should not construct the scheduler manually. See the [runnable branching example](examples/basic_workflow.py) and the [facade and port contracts](__Docs__/runtime-contract.md#3-runtime-interfaces).

---

## 12. Implementation Sequence and Acceptance Gates

**Work in feature-aligned vertical slices. Each slice must have runnable examples, unit tests, `README.md`, `Map.md`, and honest `Traces.md` evidence.** The initial repository had no implementation. Current behavior and actual verification belong in the [runtime contract](__Docs__/runtime-contract.md) and [execution traces](src/ortheon/features/execution/Traces.md); this roadmap does not establish test results.

### Phase 0 — Bootstrap (implemented)

- Configure Python 3.14+, packaging, Ruff, strict type checking, and automated tests.
- Establish Core contracts, the execution feature, and SDK composition only where needed.
- Keep one `ortheon-framework` distribution and the `ortheon` import package.
- Create the runtime contract and ADRs directly under `__Docs__/`; there is no prior `docs/` tree to move.
- Acceptance: editable and wheel installation work; public imports and CI-ready test commands work on Python 3.14+; import boundaries are checked.

### Phase 1 — Core graph runtime (initial slice implemented)

- Implement immutable workflow/node definitions, compiler, DAG validation, typed results, and explicit states.
- Implement async local execution, an atomic memory run store, lifecycle events, and deterministic committed results.
- Implement strict input/output validation, declared state replacements, conditions, timeout, and cancellation.
- Support declared pure handlers, sequential edges, and single-choice routing; defer retries, external effects, and resume.
- Acceptance: a 3-node workflow runs; a conditional edge works; invalid definitions fail compilation; failed validation prevents completion; state, event, atomicity, and cancellation tests pass.

### Phase 2 — Durable local runtime (planned)

- Add SQLite atomic commits, format compatibility, process ownership, and state-versioned checkpoints.
- Define interrupted-attempt classification and safe resume before exposing recovery APIs.
- Acceptance: restart does not repeat committed work; safe replay, confirmed outcomes, and uncertain effects are distinguished; concurrent ownership fails explicitly.

### Phase 3 — Agents, context, evaluation, and developer experience (planned)

- Add a provider-neutral model/tool loop as an ordinary engine-owned node, with authorization, schema validation, bounded execution, and an effect journal.
- Add context budgets, summarization, compaction, and context-only mutation guarantees.
- Expand deterministic evaluations and inspection; add a CLI, optional model judges, and telemetry exporters only as separate slices.
- Acceptance: tool success comes from verified execution evidence; compaction cannot change authoritative state; invalid tool calls fail safely; all agent work uses the graph lifecycle.

### Phase 4 — Optional FastAPI integration (planned)

- Mount run-management routes and SSE streaming behind configurable authentication/authorization.
- Acceptance: create/cancel/inspect/reconnect to a run over HTTP without embedding runtime logic in API handlers.

### Phase 5 — Distributed execution (planned)

- Add PostgreSQL store, RabbitMQ adapter, workers, leases, delivery retries, outbox and idempotency/recovery policies.
- Acceptance: kill a worker mid-run; completed work remains committed, pending work resumes, duplicate delivery does not produce duplicate committed node transitions; test uncertain external side effects separately.

### Phase 6 — Advanced graphs and multi-agent workflows (planned)

- Add bounded cycles, parallel fan-out/fan-in, deterministic reducers, subagent isolation and per-run budgets.
- Acceptance: parallel merges are deterministic; cyclic workflows cannot run forever; cancellation propagates; agents are observable through a single run trace.

### Quality bar (all phases)

- Python 3.14+, type hints, Pydantic where boundary validation matters, `asyncio` for concurrency.
- `pytest` async tests, Ruff, type checking, docstrings on public APIs.
- No circular imports across modules; test ports with fake/in-memory adapters.
- Recovery, cancellation, repeated delivery, malformed tool calls and schema migration tests.
- Pin/depend on supported versions; avoid importing optional dependencies unless feature enabled.
- Clear docs explaining **at-least-once delivery** and limits of exactly-once external actions.

---

## 13. AI-Driven Development Contract (Nomad's Story + Evidence)

This section operationalizes the parts of Nomad that make a repository easier for AI coding agents to navigate. Documentation **does not replace tests** and must never be trusted as proof without reproducible evidence.

### 13.1 Navigation order for a coding agent

Before changing code, read **in this order**:

1. Root `AGENTS.md` and this `ARCHITECTURE.md` for organization and forbidden dependencies.
2. `__Docs__/runtime-contract.md` for exact behavior and recovery rules; read `__Docs__/Transmission.md` first when it exists.
3. Target feature's `README.md` (**why**), `Map.md` (**how**), and `Traces.md` (**demonstrated behavior**).
4. The feature source and targeted tests; inspect neighboring features **only for the ports actually used**.
5. Applicable ADRs and only then propose implementation changes.

The coding agent must propose a small, scoped edit and name affected features, contracts, tests and docs. Do not scan or rewrite the whole repository unless the task explicitly demands a coordinated migration.

### 13.2 Required feature documentation schema

`README.md` — intent and stable promises:

```markdown
# Execution
Status: Implemented | Partial | Planned
Owner: Maintainers
Purpose: Compile and execute validated graph workflows.
Public entrypoints: OrtheonRuntime.run, Workflow, Node
Non-goals: SQL implementation details; vendor-specific model calls
Invariants: Only verified, committed outputs mark nodes complete
Related: Map.md | Traces.md | ../../../../__Docs__/runtime-contract.md
```

`Map.md` — concrete wiring and failure handling:

```markdown
# Execution — Map
Entry: hosts/sdk/composition.py -> features/execution/service.py
Ports: Core RunStore; feature Executor port
Connectors: local executor, memory/SQLite RunStore
State authority: Core guards + RunStore atomic commit
Dependencies: Core contracts, injected validators / policy / context ports
Failure paths: retries; cancellation; uncertain external effects -> PAUSED
Tests: tests/features/execution/, tests/recovery/
```

`Traces.md` — reproducible evidence, never fabricated logs:

```markdown
# Execution — Traces
Scenario: restart after committed node
Command: pytest tests/recovery/test_resume.py -q
Expected: no replay of completed nodes; run revision monotonic
Observed: [fill only after running; include CI run or test output reference]
Last verified: [date / commit]
Known gaps: [honest current limitations]
```

The snippets above are **templates**, not claims of observed test passes or promises that the named test files already exist.

### 13.3 Guidance provenance and authority

- Mark guidance `Proposed`, `Adopted`, or `Deprecated`, with author/reviewer and date when it governs code changes.
- Human-approved normative contracts and ADRs take precedence over AI-generated drafts or ephemeral chat transcripts.
- Keep exploratory AI conversations in optional `__Docs__/changes/` trails, separate from accepted rules. No automatic promotion to canon.
- When code contradicts docs: record the discrepancy, inspect tests/behavior, and obtain review before rewriting a runtime invariant. Fix a misleading `Traces.md` immediately.
- No hallucinated APIs, test output, performance numbers, schemas, or migrations. Unknowns remain `TODO: verify` with a responsible owner or issue.

### 13.4 Feature change ritual (for humans and AI)

1. Define the capability and owning Feature (or document why Core is required).
2. Document the intended contract and failure behavior in `Map.md`.
3. Implement the smallest change using injected ports; no hidden provider IO in pure policies.
4. Add deterministic tests plus adversarial failures (timeouts, cancellation, replay, malformed tool calls).
5. Run tests and capture *actual* evidence in `Traces.md`, recording what was and was not verified.
6. Update `README.md` for changed guarantees, `Map.md` for wiring and ADRs for decisions.
7. Review dependency direction and public API compatibility before merging.

**Architecture lint expectations:** use import-boundary tests (for example `import-linter` or an equivalent AST test) enforcing: Core never imports Features/Foundations/Hosts, feature policy modules never import Hosts or concrete connectors, Foundations never imports feature policies, and feature-internal dependencies remain acyclic. Enable CI checks rather than relying only on prompts.

---

## 14. Migration Plan for an Existing Ortheon Repository

This section applies only if an existing implementation is later introduced. No such tree was present during Phase 0 inspection; it is not the bootstrap task list.

**Goal:** Change the code's *organization and discoverability* without modifying the validated runtime behavior or expanding scope. Perform in small reviewable PRs/commits. Do not run destructive mass rewrites without a source audit.

| Step | Work | Compatibility checkpoint |
|---|---|---|
| M0 — Inventory | Generate import graph, inspect runtime factory, RunStore transaction shape, API/CLI, `pyproject.toml`, schema migrations and existing tests | Baseline tests and public API snapshots recorded |
| M1 — Add documentation | Add `AGENTS.md`, root architecture and Feature `README/Map/Traces` skeletons for actual modules | No import or behavioral changes |
| M2 — Establish Core | Preserve shared types, state guards and one atomic RunStore protocol; introduce clear import boundaries | Run-store contract/recovery tests still pass |
| M3 — Move vertical slices | Relocate execution, agent, context, evaluation, observability and security modules incrementally; keep compatibility imports | Old import paths work and warnings are deliberate |
| M4 — Move composition | SDK/CLI/FastAPI entrypoints become Hosts; concrete dependencies are constructed in Host factories | Same results, CLI exits, HTTP routes, SSE event names |
| M5 — Separate connectors | Feature-local `_ports` and `_connectors`; only proven shared mechanisms move to Foundations | No SDK imports in Core/feature policy; optional extras still optional |
| M6 — Document canonicality | `git mv docs/runtime-contract.md __Docs__/...` and ADRs; update all internal references | One normative copy; no broken links |
| M7 — Enforce and ship | Architecture import tests, regression + recovery suites, package build, examples | Reproducible feature traces and no unapproved compatibility changes |

### Special migration hazards

- **Checkpoints:** never change serialized field names, schema/version/fingerprint interpretation or historical event semantics as a side effect of relocating modules. If dotted Python paths are persisted, add explicit translation/migration and a compatibility test.
- **SQLite:** preserve exactly one atomic commit for run aggregate, attempt/results, checkpoint and audit events; no one-off feature-owned connection that breaks transaction scope.
- **Side effects:** move tool code without enabling unsafe retries of uncertain non-idempotent calls. Durable tool receipts remain engine-owned evidence.
- **Provider models:** keep adapter capability checks and tool-call streaming assembly; do not import optional provider packages at top-level.
- **API:** keep path prefix `/ortheon`, authentication behavior, reconnectable SSE and error semantics unchanged.
- **Packaging:** `src/ortheon/features/...` remains importable in editable and wheel installs; exclude dev docs only intentionally; ensure bundled feature docs are available if used by tools at runtime.
- **Compatibility:** use `src/ortheon/runtime.py` as a temporary forwarding shim if old code imports it. Add removal only with versioned deprecation policy.

**Required pre-merge tests:** compile rejection for invalid edges/cycles, conditional routing, schema/postcondition failures, monotonic revision under conflict, node timeout/cancellation, SQLite restart after committed work, interrupted effectful tool reconciliation, no duplicated committed node transition under repeated dispatch, module import lint, CLI smoke and FastAPI route/SSE tests. When a feature is not yet implemented, record its test as planned, not passed.

---

## 15. Instructions for the Coding Agent (Normative)

1. **Treat this file as the target architecture, not permission to implement all planned features.** Read the current source and `__Docs__/runtime-contract.md` (or pre-migration `docs/runtime-contract.md`) before moving code.
2. **Start with Phase 0.** Inventory the real tree, choose bootstrap or migration based on what exists, and execute one feature slice at a time. Do not delete working modules because they do not match the example tree.
3. Organize code by **feature ownership** under `ortheon.features`; do not recreate broad layer buckets (`services/`, `repositories/`, `utils/`) at the repository root.
4. Keep Core small but authoritative for shared execution invariants. Ports are feature-local by default; Core gets only cross-feature contracts and execution primitives essential to correctness.
5. Features implement policies and use cases, `_ports` declare interfaces, `_connectors` perform IO, Foundations contain proven reusable mechanisms, Hosts compose dependencies and expose delivery surfaces.
6. Preserve **atomic `RunStore.commit`** semantics across state, attempts, validated results, checkpoints and lifecycle events. No split writable stores, optimistic updates that bypass revision checks, or narrative-based completion.
7. Keep model summaries **non-authoritative**; only code-verified receipts and committed state may establish completed external actions.
8. Keep the public Python API, persisted formats, CLI, FastAPI endpoints and error contracts stable unless a reviewed ADR explicitly authorizes breaking changes.
9. Work test-first where possible; add deterministic and failure-mode tests. Update `README.md`, `Map.md`, `Traces.md` using **real observed** evidence, never guessed outputs.
10. Use a Host composition root for concrete adapters. Avoid circular imports and feature-to-feature internals; make dependency boundaries executable CI checks.
11. Add documentation status, provenance and link integrity; move authoritative docs once rather than cloning conflicting copies.
12. If a decision is not specified, choose the smallest reversible implementation, document it in an ADR, and keep speculative features unimplemented.
13. After each slice, report: changed files, imports/public API affected, tests actually run with results, remaining risks, doc/trace changes and any unverified assumptions.

**North star:** *One agent/workflow definition, multiple execution environments, built-in durability, context management, evaluation and observability — now with feature-owned knowledge that humans and coding agents can navigate safely.*

---

## 16. Source References and Adaptation Notes

- [NomadArchitecture README](https://github.com/RikhoDev/NomadArchitecture/blob/main/README.md): five pillars; why/how/proof feature docs; replaceable Hosts; living architecture philosophy.
- [NomadArchitecture FEATURE_TEMPLATE](https://github.com/RikhoDev/NomadArchitecture/blob/main/FEATURE_TEMPLATE.md): `_Ports`, `_Connectors`, README/Map/Traces; evidence-based promotion to Core/Foundations.
- [NomadArchitecture Worldview](https://github.com/RikhoDev/NomadArchitecture/blob/main/Worldview.md): emergent core, Feature-first semantics, narrative continuity, conservative promotion, human-AI collaboration. This source contains self-described AI-generated/unrevised material; Ortheon adopts selected engineering ideas, not every cultural metaphor or claim.
- **Ortheon prior architecture:** original user-supplied `ORTHEON_ARCHITECTURE.md`, sections 1–13. Execution semantics and phase intentions are retained here; only the module ownership/organization and contributor workflow are adapted.

**Ortheon-specific choice:** NomadArchitecture's exploratory evolution is compatible with Ortheon's feature organization, **but not with weakening its pre-existing correctness contracts**. State-machine invariants, transaction atomicity, idempotency, safety gates and trace accuracy remain governed by explicit written contracts and tests, independent of where source files move.
