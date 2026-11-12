# Ortheon runtime contract

Status: Adopted for Phases 1–6 and the evaluation slice.\
Author: Codex.\
Date: 2026-11-12.\
Owner: Execution feature maintainers.

This document defines local and distributed runtime semantics.
[ARCHITECTURE.md](../ARCHITECTURE.md) describes the larger target.
See [ADR 0001](adr/0001-initial-runtime.md), [ADR 0002](adr/0002-sqlite-recovery.md),
[ADR 0003](adr/0003-agent-evidence.md), [ADR 0004](adr/0004-fastapi-host.md),
[ADR 0005](adr/0005-distributed-execution.md),
[ADR 0006](adr/0006-bounded-workflow-graphs.md), and
[ADR 0007](adr/0007-read-only-evaluation.md).
See verification for [execution](../src/ortheon/features/execution/Traces.md),
[agents](../src/ortheon/features/agents/Traces.md),
[FastAPI](../src/ortheon/hosts/fastapi/Traces.md),
[distributed execution](../src/ortheon/features/distributed/Traces.md), and
[evaluation](../src/ortheon/features/evaluation/Traces.md).

## 1. Scope and authority

Python 3.14 or newer is required. One execution engine drives asynchronous
sequential paths, conditional routes, bounded loops, and parallel groups.
Core defines immutable records and transition guards. The engine validates inputs,
executes handlers, selects routes, and proposes transitions. The store checks
revision and aggregate invariants and atomically publishes the proposal; it never
schedules work or decides a route.

Handlers declare `Effect.PURE` (the default) or `Effect.EXTERNAL`. The declaration
is the author's responsibility. Declare external effects whenever replay could
repeat a side effect. Handlers must cooperate with cancellation and keep the
event loop responsive. Recovery replays interrupted pure attempts as described
in section 6. Applications own reconciliation of uncertain effects.

## 2. Definitions and data

`Workflow` and `Node` definitions are frozen. A workflow has an ID, an explicit
version, one entry, explicit terminals, and a finite set of nodes. A node declares
its async handler, input and output schemas, successors, optional router, optional
nonnegative finite timeout, preconditions, postconditions, and writable state keys.

Supported schema classes are `int`, `float`, `str`, `bool`, `NoneType`, and Pydantic
`BaseModel` subclasses. Use model fields for nested structured values. Validation
is strict; a schema annotation alone is not evidence that a value is valid. Values
must also serialize to JSON without nonfinite numbers. Workflow and node input
are validated before a handler may execute; handler output and postconditions
must pass before completion can commit.

The compiler rejects duplicate or missing IDs, invalid or duplicate edges,
unreachable nodes, undeclared cycles, implicit terminals, successors from a
terminal, and multiple successors without a router or parallel declaration.
Workflow and entry input schemas must match exactly. Each ordinary edge binds
the predecessor's entire validated output to a successor with the same schema
class. A router must deterministically return one declared successor. Section
11 specifies parallel join inputs and loop routing.

State begins as an empty JSON object. Each node declares `state_keys`; a
`NodeResult` may replace only those top-level keys. Replacements take effect in
the same commit as successful output and routing. Context state and handler
inputs are isolated from committed records. Mutating context state does not write
state. Persisted values use immutable JSON bytes, and decoding creates separate
objects, so retained application references cannot rewrite history.

The graph fingerprint covers the declared graph, schemas, and policies. Authors
must change `Workflow.version` when handlers, validators, conditions, routers, or reducers
change. The version supplies the code identity because the fingerprint covers
declarations and schema structure.

## 3. Runtime interfaces

`local_runtime()` uses the in-memory store by default. `async with
sqlite_runtime(path) as runtime` acquires exclusive ownership of a local database
until the context exits. Both use the same engine, executor, and atomic store
contract. Use the SQLite context for recovery.

`RunStore.commit(snapshot, expected_revision=..., events=...)` is the single
write boundary. Creation uses no expected revision and revision zero; updates
require the current revision and increment it by one. A stale writer gets a
revision conflict, with no partial records or events published. `get(run_id)`
returns a coherent aggregate, latest checkpoint, and complete lifecycle event
history. Unknown run IDs fail explicitly.

The returned result is derived from committed terminal state. Handler and
validation failures remain failures even if a handler returned a plausible
value. Persistence errors propagate; the engine must not manufacture a terminal
failure or success after a rejected commit.

`run(workflow, input=..., run_id=...)` returns `RunResult` on success and raises
`RunExecutionError` with its original cause after a committed node failure.
Invalid workflow input raises `InputValidationError` without creating a run.
`inspect(run_id)` returns `StoredRun`. `cancel(run_id)` returns whether cancellation
was requested and returns false for terminal or paused runs. `close()` cancels
and joins owned runs. Runtime instances are
bound to one event loop; injected stores remain caller-owned. There is no implicit
retention limit on the memory store's runs or event histories.
Calling `close()` from an owned handler is rejected to prevent self-join deadlock;
handlers may request cancellation instead.

`resume(workflow, run_id=...)` uses the persisted input and latest checkpoint.
It requires the same workflow ID, version, and fingerprint, and refuses to join
or replace an already active driver. It follows the same result, failure, and
cancellation semantics as `run`. A terminal run is available through `inspect`;
attempting to resume it raises `RecoveryError`.

Both commands can signal a fresh caller-supplied `admitted` event. `run` sets
it after creation commits, and `resume` sets it after a compatible, eligible
checkpoint loads. Admission precedes the execution outcome, which is still
returned or raised by the command. `read_events(run_id, after=..., limit=...)`
returns an ordered page strictly after the given sequence plus the latest
committed event from the same read. Built-in stores provide paged reads.
Existing injected stores can supply the optional `RunEventReader` capability
or continue to implement `get`, from which the runtime projects the page.

Pass the result of `inspect` to `evaluate_run` after the run reaches a terminal
state. [Section 13](#13-evaluation) defines this read-only API and offline suites.

## 4. State machines and guards

Unlisted transitions are forbidden. An unchanged status is permitted only as
part of an otherwise valid aggregate update. Terminal runs and terminal attempt
records are immutable.

| Record | From | Allowed next states |
|---|---|---|
| Run | `CREATED` | `RUNNING`, `CANCELLING` |
| Run | `RUNNING` | `COMPLETED`, `FAILED`, `CANCELLING`, `PAUSED` |
| Run | `CANCELLING` | `CANCELLED` |
| Node | `PENDING` | `READY`, `SKIPPED`, `CANCELLED` |
| Node | `READY` | `RUNNING`, `CANCELLED` |
| Node | `RUNNING` | `VALIDATING`, `FAILED`, `CANCELLED`, `READY` after interruption, `SUSPENDED` for an uncertain effect |
| Node | `VALIDATING` | `COMPLETED`, `FAILED`, `CANCELLED` |
| Attempt | `RUNNING` | `VALIDATING`, `FAILED`, `CANCELLED`, `INTERRUPTED`, `UNCERTAIN` |
| Attempt | `VALIDATING` | `SUCCEEDED`, `FAILED`, `CANCELLED` |

Run terminals are `COMPLETED`, `FAILED`, and `CANCELLED`. Node terminals are
`COMPLETED`, `FAILED`, `SKIPPED`, and `CANCELLED`. Attempt terminals are
`SUCCEEDED`, `FAILED`, `CANCELLED`, `INTERRUPTED`, and `UNCERTAIN`. Only an
`INTERRUPTED` attempt permits another attempt on its node. Replay preserves its
input and appends a new identity and consecutive attempt number. A paused run has at least one suspended node and an uncertain attempt. The
parallel cursor and recovery rules are defined in section 11.

A successful node has a succeeded attempt and a committed output. JSON `null`
is a valid output, distinct from an absent output. A running or validating node
has exactly one corresponding active attempt. Failed or cancelled runs cannot
report successful run output. Completion, successor readiness, selected cursor,
and sequential state replacements commit together. Nodes on unselected paths are skipped
when the run completes.

## 5. Checkpoint boundaries and atomicity

Every successful commit publishes one immutable aggregate, its new revision,
the latest checkpoint, and the required lifecycle events together. Attempts,
candidate results, final results, failure categories, and cancellation intent
are fields in that aggregate, not independently writable stores.

| Boundary | Authoritative changes |
|---|---|
| Creation | Run identity, input, initial node states, empty state |
| Start/schedule | Run running; selected node ready |
| Attempt start | Node running; new running attempt |
| Attempt evidence | One append to the running attempt; matching event and new checkpoint |
| Handler return | Node and attempt validating; serialized provisional candidate |
| Success | Validated output, succeeded attempt, completed node, state replacements, successor or terminal result |
| Failure | Classified failure, failed active attempt/node, failed run |
| Cancellation intent | Cancellation flag and cancelling run |
| Cancellation completion | Cancelled active work and cancelled run |
| Pure interruption | Interrupted attempt, ready node, and an interruption event tied to the original attempt |
| Uncertain effect | Uncertain attempt, suspended node, paused run, and correlated lifecycle events |

Events have stable identities, run/node/attempt correlation, revision, ordered
per-run sequence numbers, and timestamps. Event metadata contains no handler
exception text or payload copies. Checkpoints include the complete snapshot,
schema version, last event sequence, and creation time. Only the latest checkpoint
is retained; the full lifecycle event history remains available.

The memory store serializes commits in one process for the lifetime of the store.
SQLite uses a single exclusive connection and transactional writes on a local
filesystem. A second opener fails with `StoreOwnershipError`. SQLite operations
run off the event loop, serialized per connection. Database format 1 identifies
Ortheon with SQLite's application ID and stores JSON-encoded aggregates and
ordered event rows. Unsupported versions and nonempty foreign databases are
rejected. A rejected revision, invalid transition, serialization failure, or
failed transaction leaves the previous checkpoint and event history intact.
Phase 2 snapshots that omit attempt evidence load with an empty journal.

## 6. Recovery and effect boundaries

Recovery is explicit. Open the database, inspect the last committed state, and
call `resume` with the matching workflow definition.

| Committed boundary | Resume action |
|---|---|
| Created run or ready node | Start or continue at the committed cursor. Completed nodes retain their results and attempts. |
| Running pure attempt without a candidate or journal | Close the old attempt as interrupted, then replay from its recorded input with a new attempt. |
| Running external or journaled attempt without a candidate | Atomically mark the attempt uncertain and pause the run. Raise `UncertainEffectError`. Further resume calls leave the paused snapshot intact. |
| Validating attempt with a candidate | Validate the saved output, run the postconditions and router, and commit the result or failure. The handler is not called again. |
| Cancelling run | Finalize the recorded cancellation and raise `asyncio.CancelledError`. |
| Completed, failed, or cancelled run | Preserve the confirmed workflow outcome for inspection. |

A persisted candidate proves that the handler returned; any external receipt
still needs verification by application code. A committed failure or
cancellation confirms the workflow outcome only. An external operation may
have occurred before either outcome. This phase records uncertain interruption
and provides no resolution command or automatic external replay.

## 7. Cancellation, timeouts, and failures

Cancellation is cooperative. `cancel(run_id)` commits intent on its own revision before signalling
the active handler. The engine never accepts a returned output after cancellation
has won the revision race. Direct cancellation of the caller's execution task
also records intent before forwarding cancellation to the protected handler,
performs cleanup, and re-raises `asyncio.CancelledError`.

If persistence rejects the cancellation-intent commit, cleanup still signals and
joins owned work to avoid leaking tasks. That exceptional path propagates the
persistence error, keeps the previous snapshot, and forbids later success; it
cannot claim that cancellation intent was persisted. Failure during final
cancellation publication likewise leaves the last committed boundary visible.

A configured node timeout covers awaited handler execution. It cancels and joins
the handler, records timeout failure, and never marks the node complete. Synchronous
validators, conditions, and routers must be short and nonblocking; handler timeout
does not bound their execution. Cooperative cancellation cannot forcibly stop code
that blocks the event loop or deliberately suppresses cancellation.

Failure records use fixed categories rather than potentially sensitive exception
messages. Input validation, output validation, conditions, routing, state updates,
handler errors, and timeouts remain distinguishable. Errors preserve Python
exception context at the API boundary where applicable. User code and workflow
payloads may contain sensitive data; storing payloads for execution is separate
from logging them.

Pydantic validation runs at input/output boundaries, including reconstruction of
JSON values. Custom schema validators and serializers must be deterministic and
support their JSON representation. Conditions and routers receive independent
copies of the validated object; these copies do not rerun schema validators.

## 8. Agent nodes, tools, and context

`Agent.node()` builds an external-effect node with string input and output.
Its prompt comes from workflow input or a predecessor's validated output. It
uses the same candidate commit, postconditions, and routing as other nodes.
Update the workflow version when changing the agent's instructions, limits,
adapter behavior, tool contracts, or policy. The graph fingerprint covers the
node declaration.

A `ModelProvider` supplies normalized turns. Each turn returns final text or a
single tool proposal. Tools have unique registered names, strict Pydantic
argument validation, and result validation. The policy must explicitly
authorize the validated call before dispatch. An agent attempt executes tool
calls sequentially and rejects duplicate call IDs within the attempt.

| Evidence | Published boundary |
|---|---|
| `MODEL_RESPONSE` | Valid normalized provider response, including a proposed call ID when present |
| `TOOL_INTENT` | Tool name and validated arguments after authorization, before invoking the tool |
| `TOOL_SUCCEEDED` | Schema-valid handler result committed before the next model call |
| `TOOL_UNVERIFIED` | Tool error, per-tool timeout, or rejected result while the attempt can still write evidence |

Each append has a corresponding payload-free event and can only affect the
current running attempt. The journal survives workflow failure, cancellation,
and SQLite restart. A pending intent can mean interruption before dispatch or
after an external effect. A tool's handler is responsible for verifying remote
receipts where its business contract requires them. Run events and persisted
failure codes contain categories and identifiers. Snapshot payloads contain
the normalized turns, authorized arguments, and validated results.

Agent limits bound model turns, tool calls, cooperative wall time, and the
bytes of each accepted journal payload. The context policy retains the prompt,
instructions, tool schemas, and the most recent complete tool exchanges.
It can summarize dropped exchanges into a separate text field and enforce
an input token budget with an injected counter. A byte limit applies to the
normalized request. These limits apply at the framework boundary. Transport
size and provider spending controls belong to the adapter. Model-facing
projection leaves committed history and workflow state intact.

## 9. HTTP delivery

The optional FastAPI host requires an application-provided authorization
dependency for all routes. It registers an explicit set of workflows and
returns `202 Accepted` for creation and resume only after runtime admission.
Request cancellation or SSE disconnection leaves admitted work under the
router lifespan. Router shutdown cancels and joins its commands via the
runtime before releasing a router-owned runtime context.

Inspection and checkpoint responses come from the committed snapshot. SSE
delivers committed events in sequence order, using the sequence as the frame
ID and `Last-Event-ID` as an exclusive reconnect cursor. Streams end after
the last event of a terminal or paused run. The HTTP host keeps no separate
execution state or event history. See the
[route contract](../src/ortheon/hosts/fastapi/README.md).

## 10. Distributed delivery

The optional PostgreSQL/RabbitMQ host uses the same guarded transitions and
recovery rules. `distributed_client.submit` validates input, commits creation
and a dispatch due time, and returns the run UUID. The relay reserves a due
run before it publishes. It can publish the same UUID again until the run
becomes terminal or paused. Broker deliveries carry only the UUID.

Each worker claims one run with a token and a lease deadline based on the
database clock. It resolves the registered workflow ID and version, and
the runtime verifies the fingerprint. The PostgreSQL store checks the token
and deadline under the same row lock as the revisioned execution commit.
The commit atomically publishes the snapshot, checkpoint, and lifecycle
events, and clears the due time when the run becomes terminal or paused.

A worker acknowledges a delivery after settling or yielding its claim, or
after a claim attempt finds no eligible work. Malformed messages and
incompatible workflow deliveries go to the dead-letter queue. An unexpected
worker or relay failure leaves the durable run eligible for recovery after
the applicable deadline. A dropped PostgreSQL response can leave the caller
unsure whether a commit succeeded. Inspect the run using its known UUID.

The distributed client can commit cancellation intent at the current
revision. A concurrent transition may win the revision and require a retry.
Once intent commits, a stale handler cannot publish progress. The owning
worker stops when it observes the new intent. The runtime finalizes the
cancelling checkpoint under a valid lease. Shutdown of a worker interrupts
its local driver and leaves the checkpoint eligible after lease expiry.
Expired ownership fences writes. Code already dispatched may continue until
it observes interruption, so external-effect recovery follows section 6.

## 11. Advanced graphs and multi-agent workflows

### Bounded loops

`Workflow.loops` declares each back edge with `Loop(entry, repeat_from,
max_iterations)`. Removing declared back edges must leave a DAG. A loop body
contains the nodes on forward paths from the loop entry to its repeat source.
Regions must be disjoint and admit entry only through their declared entry.
A parallel group belongs entirely inside or entirely outside a loop region.

Iteration one keeps the node's declared ID. Later iterations have generated
invocation IDs such as `review#2`. The compiler rejects ID collisions. Routers
return declared IDs and a selected repeat edge schedules the next invocation.
Choosing that edge at the limit commits a `LOOP_LIMIT` failure. Each
iteration has its own node records, attempts, and events. Recovery uses the
committed invocation and does not reopen completed records.

### Parallel groups

A `ParallelGroup` declares a fork, an ordered tuple of at least two branch node
IDs, a join, an output reducer, and optional state reducers. The fork lists
the same successors in the same order and has no router. Each branch has
only its fork as predecessor and its join as successor. The join has only
these branches as predecessors. Groups can be chained by making a join the
next group's fork.

Fork completion atomically readies all branches and sets the cursor to the
pending join. The checkpoint records the active branch IDs. Every branch
receives a detached copy of the fork output and the same committed state.
Attempts, evidence, validation, and successful branch outputs commit
individually. A branch completion does not change shared state. The last
successful branch readies the join atomically and clears the active group.

The join attempt records the ordered branch output bundle. Its output reducer
receives detached, typed outputs in branch declaration order. The returned
value must satisfy the join input schema. The join handler's context combines
the fork state with branch state replacements. Single-writer keys apply directly.
For each multi-writer key, a declared reducer receives the values in branch
order. An absent reducer, a reducer error, or invalid output produces
`JOIN_REDUCTION` before join dispatch. The join's own replacements apply last.
The merged state becomes authoritative only when join completion commits.
Reducers must be synchronous, deterministic, nonblocking, and free of external
effects because recovery can repeat them.

Cancellation intent commits before work is signalled. Branch failure stops and
joins siblings before committing run failure. Prior branch successes remain
inspectable. A cancelled sibling may already have performed an external
operation. Recovery validates saved candidates and replays only interrupted
pure work. An interrupted external or journaled branch pauses the whole run
and retains the state of its peers.

### Run limits and agent isolation

`Workflow.limits` accepts `RunLimits(max_attempts, max_parallelism)`.
`max_attempts` counts every committed start, including replays and join starts.
When the next invocation would exceed the budget, the engine commits
`RUN_BUDGET` for the undispatched node without starting an attempt.
`max_parallelism` caps concurrent branch work per run. The driver processes
branches in bounded batches in the same process or worker. Without a supplied
limit, the declared branch count bounds the group's concurrency.

Use `Agent.node()` for subagents. Each attempt keeps independent model context,
tool history, and journal. Their lifecycle and evidence events share one run
ID and retain branch and attempt correlation. Applications own the behavior
of provider, tool, and policy instances they choose to share. Per-agent limits
still bound turns, tools, request context, and deadlines. Framework run limits
count attempts and branch concurrency. Provider adapters own billing limits.

The fingerprint includes loop declarations, branch order, reducer keys, and run
limits when supplied. Prior definitions keep their fingerprint. Snapshots
without the active branch field load as sequential checkpoints.

## 12. Verification

The execution feature's `Traces.md` records commands actually run and known gaps.
Tests must cover successful sequential and conditional paths, invalid graphs,
strict validation, failed gates, legal and illegal transitions, immutable terminal
records, atomic rejection, revision races, cancellation, timeout, and failure
before completion commit. Import checks enforce the documented dependency
boundaries. Durable tests cover cross-process ownership, transaction rollback,
restart and resume, workflow compatibility, and interrupted-attempt classification.
Agent tests cover strict tool boundaries, evidence ordering and atomicity,
context isolation, cancellation, deadlines, and recovery with journaled work.
Host tests cover authorization, validation, admission rejection, cancellation,
shutdown, cursor replay, disconnection, and resume against a reopened SQLite file.
Distributed acceptance tests cover PostgreSQL rollback, competing reservations
and claims, stale lease rejection, cancellation races, worker process death,
duplicate RabbitMQ delivery, and uncertain external effects.

Phase 6 tests cover loop exits and exhaustion, declaration-ordered joins,
attempt budgets, sibling cleanup, per-agent evidence, and atomic branch and
join recovery. See the [Phase 6 traces](../src/ortheon/features/execution/Traces.md#phase-6-verification).

## 13. Evaluation

`evaluate_run(stored_run, checks)` accepts a `StoredRun` returned by inspection
for a completed, failed, or cancelled run. The report records the run ID,
workflow ID and version, revision, and one result per check in declaration
order. Every check must have a distinct nonempty name. A false check is recorded
and later checks still run. A synchronous custom check must be short and
nonblocking and return a `bool`. Invalid configuration or an evaluator error
aborts the evaluation. Caller cancellation propagates.

Output checks compare canonical committed JSON. An absent output and a
committed `null` differ. Node checks address exact invocation IDs, including
loop suffixes. Tool checks require a `TOOL_SUCCEEDED` record with matching named
`TOOL_INTENT` in the same attempt. That receipt remains available even when a
later workflow gate fails. The report has no effect on the checkpoint,
workflow outcome, or lifecycle events.

`ModelJudge` uses an explicit async adapter and a caller-selected mapping of
evidence IDs to text. Its cooperative deadline covers the adapter call. The
adapter returns a score and uncertainty from 0 to 1 and cites one or more
distinct supplied IDs. The report records the rubric version, minimum score,
assessment, and cited IDs. It omits the evidence text. A score at or above the
configured threshold passes. The application controls what is sent, the
provider it contacts, and where reports are retained.

`evaluate_suite(runtime, workflow, cases)` runs fixed input fixtures in
declaration order with a fresh run ID per case. Each fixture is copied before
admission. A `RunExecutionError` for that run still allows assertions against
the committed failure. Admission errors, persistence errors, cancellation, and
evaluator errors abort the suite. `compare_suites` matches case and check names
and requires matching judge rubric versions and minimum scores. Use the same
fixture and assertion definitions across workflow variants. A deterministic
pass turning into a failure or a decrease in judge score is a regression.
See the [evaluation guide](../src/ortheon/features/evaluation/README.md) and
[evaluation traces](../src/ortheon/features/evaluation/Traces.md).
