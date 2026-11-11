"""The sole coordinator of execution, validation, and committed lifecycle changes."""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from functools import partial
from types import MappingProxyType
from typing import cast
from uuid import uuid4

from pydantic import ValidationError

from ortheon.core.contracts.run import (
    AttemptEvidence,
    AttemptStatus,
    EventDraft,
    EventKind,
    EventPage,
    ExecutionEvent,
    Failure,
    FailureCode,
    NodeAttempt,
    NodeRecord,
    NodeStatus,
    RunStatus,
    StoredRun,
    WorkflowRun,
)
from ortheon.core.contracts.values import (
    JsonValue,
    decode_typed,
    decode_value,
    encode_value,
    validate_value,
)
from ortheon.core.contracts.workflow import (
    CompiledWorkflow,
    Effect,
    ExecutionContext,
    NodeResult,
    NodeSpec,
    ParallelGroup,
    Workflow,
)
from ortheon.core.errors import (
    AgentExecutionError,
    InputValidationError,
    NodeTimeoutError,
    OutputValidationError,
    RecoveryError,
    RevisionConflict,
    RoutingError,
    RunExecutionError,
    RuntimeClosedError,
    StateTransitionError,
    UncertainEffectError,
    ValueEncodingError,
)
from ortheon.core.ports.run_store import RunEventReader, RunStore
from ortheon.features.execution._ports.executor import Executor
from ortheon.features.execution._tasks import finish_cleanup, join_on_cancel
from ortheon.features.execution.compiler import compile_workflow
from ortheon.features.execution.parallel import join_inputs, merge_join_state, reduce_join_input
from ortheon.features.execution.scheduler import next_node, remaining_attempts


@dataclass(frozen=True, slots=True)
class RunResult:
    """A validated terminal output with its immutable committed run and event history."""

    output: object
    run: WorkflowRun
    events: tuple[ExecutionEvent, ...]

    @property
    def run_id(self) -> str:
        return self.run.run_id


@dataclass(slots=True)
class _ActiveRun:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    loaded: asyncio.Event = field(default_factory=asyncio.Event)
    stored: StoredRun | None = None
    handlers: set[asyncio.Task[NodeResult[object]]] = field(default_factory=set)
    driver: asyncio.Task[RunResult] | None = None
    commit_error: Exception | None = None


class _CancellationRequested(Exception):
    pass


class _NodeFailed(Exception):
    def __init__(self, code: FailureCode, cause: Exception) -> None:
        self.code = code
        self.cause = cause


type _Change = Callable[[WorkflowRun], tuple[WorkflowRun, tuple[EventDraft, ...]]]


class OrtheonRuntime:
    """Run async workflows using one injected executor and atomic store.

    A runtime belongs to one event loop. ``cancel`` commits intent before signaling
    active handlers. ``close`` cancels and joins active runs. Injected stores remain
    caller-owned. Handler cancellation must be cooperative.
    """

    def __init__(
        self,
        store: RunStore,
        executor: Executor,
        *,
        exclusive_store: bool = False,
        remote_cancellation: bool = False,
    ) -> None:
        self._store = store
        self._executor = executor
        self._exclusive_store = exclusive_store
        self._remote_cancellation = remote_cancellation
        self._active: dict[str, _ActiveRun] = {}
        self._closed = False

    async def run(
        self,
        workflow: Workflow,
        *,
        input: object,
        run_id: str | None = None,
        admitted: asyncio.Event | None = None,
    ) -> RunResult:
        """Compile and execute, raising RunExecutionError on committed node failure.

        Invalid workflow input creates no run. Cancellation is re-raised only after
        owned work is joined. Persistence errors propagate without inventing a
        successful or failed terminal transition.
        An optional fresh ``admitted`` event signals that the run has been committed.
        """
        if self._closed:
            raise RuntimeClosedError("Runtime is closed.")
        graph, initial = self._prepare_run(workflow, input, run_id)
        return await self._execute(graph, initial.run_id, partial(self._create, initial), admitted)

    async def submit(self, workflow: Workflow, *, input: object, run_id: str) -> StoredRun:
        """Commit admission without starting a local driver."""
        if self._closed:
            raise RuntimeClosedError("Runtime is closed.")
        _, initial = self._prepare_run(workflow, input, run_id)
        return await join_on_cancel(asyncio.create_task(self._create(initial)))

    @staticmethod
    def _prepare_run(
        workflow: Workflow, input: object, run_id: str | None
    ) -> tuple[CompiledWorkflow, WorkflowRun]:
        graph = compile_workflow(workflow)
        try:
            input_json = encode_value(validate_value(workflow.input_schema, input))
        except (ValidationError, ValueEncodingError) as exc:
            raise InputValidationError("Workflow input failed validation.") from exc
        identity = run_id if run_id is not None else str(uuid4())
        if not identity:
            raise ValueError("run_id must not be empty.")
        initial = WorkflowRun(
            run_id=identity,
            workflow_id=workflow.id,
            workflow_version=workflow.version,
            fingerprint=graph.fingerprint,
            status=RunStatus.CREATED,
            revision=0,
            input_json=input_json,
            state_json=b"{}",
            nodes=tuple(
                NodeRecord(
                    node_id, NodeStatus.READY if node_id == workflow.entry else NodeStatus.PENDING
                )
                for node_id in graph.nodes
            ),
            cursor=workflow.entry,
        )
        return graph, initial

    async def resume(
        self, workflow: Workflow, *, run_id: str, admitted: asyncio.Event | None = None
    ) -> RunResult:
        """Continue an interrupted run with the same workflow version and definition.

        Already committed work is retained. Interrupted pure handlers replay
        with a new attempt. A persisted candidate goes directly to validation.
        Terminal runs can be inspected; unresolved effects raise UncertainEffectError.
        An optional fresh ``admitted`` event signals that an eligible checkpoint was loaded.
        """
        if self._closed:
            raise RuntimeClosedError("Runtime is closed.")
        if not self._exclusive_store:
            raise RecoveryError(
                "Resume requires exclusive ownership of the run. Use sqlite_runtime or a worker."
            )
        graph = compile_workflow(workflow)
        return await self._execute(
            graph, run_id, partial(self._load_checkpoint, graph, run_id), admitted
        )

    async def _execute(
        self,
        graph: CompiledWorkflow,
        run_id: str,
        load: Callable[[], Awaitable[StoredRun]],
        admitted: asyncio.Event | None,
    ) -> RunResult:
        if run_id in self._active:
            raise RevisionConflict(f"Run {run_id} is already active.")
        active = self._active[run_id] = _ActiveRun()
        active.driver = asyncio.create_task(self._drive(graph, load, active, admitted))
        try:
            # Shield the driver so caller cancellation cannot interrupt an atomic commit.
            return await asyncio.shield(active.driver)
        except asyncio.CancelledError:
            cleanup = asyncio.create_task(self._cancel_and_join(active))
            await finish_cleanup(cleanup)
            raise
        finally:
            self._active.pop(run_id, None)

    async def _create(self, initial: WorkflowRun) -> StoredRun:
        return await self._store.commit(
            initial,
            expected_revision=None,
            events=(
                EventDraft(EventKind.RUN_CREATED),
                EventDraft(EventKind.NODE_READY, initial.cursor),
            ),
        )

    async def _load_checkpoint(self, graph: CompiledWorkflow, run_id: str) -> StoredRun:
        stored = await self._store.get(run_id)
        run = stored.snapshot
        if (run.workflow_id, run.workflow_version, run.fingerprint) != (
            graph.workflow.id,
            graph.workflow.version,
            graph.fingerprint,
        ):
            raise RecoveryError(
                "Resume requires the original workflow ID, version, and fingerprint."
            )
        if run.status in _TERMINAL_RUNS:
            raise RecoveryError(f"A {run.status} run cannot be resumed. Inspect its checkpoint.")
        if run.status is RunStatus.PAUSED:
            raise UncertainEffectError("The paused run requires external-effect reconciliation.")
        return stored

    async def inspect(self, run_id: str) -> StoredRun:
        """Return the last committed snapshot, checkpoint, and ordered lifecycle events."""
        return await self._store.get(run_id)

    async def read_events(self, run_id: str, *, after: int = 0, limit: int = 100) -> EventPage:
        """Read up to ``limit`` committed events strictly after a sequence cursor."""
        if after < 0 or limit < 1:
            raise ValueError("after must be nonnegative and limit must be positive.")
        if isinstance(self._store, RunEventReader):
            return await self._store.read_events(run_id, after=after, limit=limit)
        stored = await self.inspect(run_id)
        return EventPage(stored.events[after : after + limit], stored.events[-1])

    async def cancel(self, run_id: str) -> bool:
        """Commit cancellation intent and signal work; return false for settled or paused runs.

        A distributed client can commit intent for another worker. The owning
        worker observes the intent independently and joins handler cleanup.
        """
        active = self._active.get(run_id)
        if active is None:
            stored = await self._store.get(run_id)
            if stored.snapshot.status in _INACTIVE_RUNS:
                return False
            if self._remote_cancellation:
                if stored.snapshot.status is not RunStatus.CANCELLING:
                    await join_on_cancel(asyncio.create_task(self._commit_cancel(stored.snapshot)))
                return True
            raise StateTransitionError("This runtime does not own the active run.")
        return await join_on_cancel(asyncio.create_task(self._request_cancel(active)))

    async def close(self) -> None:
        """Stop accepting work and cooperatively cancel and join every owned run."""
        caller = asyncio.current_task()
        if any(caller in active.handlers for active in self._active.values()):
            raise StateTransitionError(
                "A handler cannot close its own runtime; request cancellation."
            )
        self._closed = True
        pending = tuple(self._active.values())
        await join_on_cancel(asyncio.create_task(self._close_runs(pending)))

    async def __aenter__(self) -> OrtheonRuntime:
        if self._closed:
            raise RuntimeClosedError("Runtime is closed.")
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def _close_runs(self, pending: tuple[_ActiveRun, ...]) -> None:
        results = await asyncio.gather(
            *(self._cancel_and_join(active) for active in pending), return_exceptions=True
        )
        errors = [result for result in results if isinstance(result, Exception)]
        if errors:
            raise ExceptionGroup("Runtime shutdown failed.", errors)

    async def _cancel_and_join(self, active: _ActiveRun) -> None:
        try:
            await self._request_cancel(active)
        finally:
            if active.driver is not None:
                try:
                    await active.driver
                except asyncio.CancelledError:
                    pass

    async def _request_cancel(self, active: _ActiveRun) -> bool:
        await active.loaded.wait()
        async with active.lock:
            if active.commit_error is not None:
                raise active.commit_error
            if active.stored is None or active.stored.snapshot.status in _INACTIVE_RUNS:
                return False
            run = active.stored.snapshot
            if run.status is not RunStatus.CANCELLING:
                try:
                    active.stored = await self._commit_cancel(run)
                except Exception as exc:
                    active.commit_error = exc
                    raise
                finally:
                    # Even unavailable persistence must not leak an owned running task.
                    for handler in active.handlers:
                        handler.cancel()
            return True

    async def _commit_cancel(self, run: WorkflowRun) -> StoredRun:
        return await self._store.commit(
            replace(
                run, status=RunStatus.CANCELLING, cancel_requested=True, revision=run.revision + 1
            ),
            expected_revision=run.revision,
            events=(EventDraft(EventKind.RUN_CANCELLING),),
        )

    async def _transition(self, active: _ActiveRun, change: _Change) -> StoredRun:
        async with active.lock:
            if active.commit_error is not None:
                raise active.commit_error
            assert active.stored is not None
            current = active.stored.snapshot
            if current.status is RunStatus.CANCELLING:
                raise _CancellationRequested
            proposed, events = change(current)
            try:
                active.stored = await self._store.commit(
                    replace(proposed, revision=current.revision + 1),
                    expected_revision=current.revision,
                    events=events,
                )
            except Exception as exc:
                active.commit_error = exc
                raise
            return active.stored

    async def _record_evidence(
        self, active: _ActiveRun, attempt_id: str, evidence: AttemptEvidence
    ) -> None:
        await join_on_cancel(
            asyncio.create_task(
                self._transition(active, partial(_append_evidence, attempt_id, evidence))
            )
        )

    async def _drive(
        self,
        graph: CompiledWorkflow,
        load: Callable[[], Awaitable[StoredRun]],
        active: _ActiveRun,
        admitted: asyncio.Event | None,
    ) -> RunResult:
        try:
            active.stored = await load()
            if admitted is not None:
                admitted.set()
        finally:
            active.loaded.set()
        try:
            run = active.stored.snapshot
            if run.status is RunStatus.CREATED:
                await self._transition(
                    active,
                    lambda run: (
                        replace(run, status=RunStatus.RUNNING),
                        (EventDraft(EventKind.RUN_STARTED),),
                    ),
                )
            elif run.status is RunStatus.RUNNING:
                interrupted = {
                    attempt.attempt_id: bool(attempt.evidence)
                    or graph.nodes[attempt.node_id].effect is Effect.EXTERNAL
                    for attempt in run.attempts
                    if attempt.status is AttemptStatus.RUNNING
                }
                if interrupted:
                    await self._transition(active, partial(_record_interruption, interrupted))
                    if any(interrupted.values()):
                        raise UncertainEffectError(
                            "Interrupted external handler requires reconciliation."
                        )
            while True:
                run = active.stored.snapshot
                if run.status is RunStatus.CANCELLING:
                    raise _CancellationRequested
                if run.parallel_branches:
                    await self._execute_branches(graph, active, run)
                    continue
                validated, stored = await self._execute_node(graph, active, run, next_node(run))
                if stored.snapshot.status is RunStatus.COMPLETED:
                    return RunResult(validated, stored.snapshot, stored.events)
        except asyncio.CancelledError, _CancellationRequested:
            await self._request_cancel(active)
            await self._finalize_cancel(active)
            raise asyncio.CancelledError from None

    async def _execute_node(
        self, graph: CompiledWorkflow, active: _ActiveRun, run: WorkflowRun, node_id: str
    ) -> tuple[object, StoredRun]:
        attempt = _latest_for(run, node_id)
        join = graph.joins.get(node_id)
        try:
            if attempt is None or attempt.status is AttemptStatus.INTERRUPTED:
                if remaining_attempts(graph, run) == 0:
                    raise _NodeFailed(FailureCode.RUN_BUDGET, RuntimeError("Run budget exhausted."))
                if join is not None:
                    input_json = join_inputs(run, join)
                else:
                    input_json = _next_input(run, run.attempts[-1] if run.attempts else None)
                attempt = await self._begin(active, node_id, input_json)
            validated, output, successor, state_json = await self._candidate(
                graph, active, run, attempt, join=join
            )
            stored = await self._transition(
                active,
                partial(_complete_node, attempt.attempt_id, output, successor, state_json),
            )
        except _NodeFailed as exc:
            await self._transition(active, partial(_fail_node, node_id, exc.code))
            raise RunExecutionError(run.run_id, node_id, exc.code) from exc.cause
        return validated, stored

    async def _begin(self, active: _ActiveRun, node_id: str, input_json: bytes) -> NodeAttempt:
        stored = await self._transition(
            active, partial(_start_node, node_id, str(uuid4()), input_json)
        )
        return stored.snapshot.attempts[-1]

    async def _candidate(
        self,
        graph: CompiledWorkflow,
        active: _ActiveRun,
        run: WorkflowRun,
        attempt: NodeAttempt,
        *,
        join: ParallelGroup | None = None,
    ) -> tuple[object, bytes, str | ParallelGroup | None, bytes]:
        node_id = attempt.node_id
        node = graph.nodes[node_id]
        state_json = run.state_json
        input_json = attempt.input_json
        assert input_json is not None
        if join is not None:
            try:
                state_json = merge_join_state(run, join)
                if attempt.status is not AttemptStatus.VALIDATING:
                    input_json = reduce_join_input(graph, join, input_json)
            except Exception as exc:
                raise _NodeFailed(FailureCode.JOIN_REDUCTION, exc) from exc
        if attempt.status is AttemptStatus.VALIDATING:
            candidate, updates = attempt.candidate_json, attempt.candidate_state_json
            assert candidate is not None and updates is not None
        else:
            candidate, updates = await self._invoke(node, attempt, input_json, state_json, active)
            await join_on_cancel(
                asyncio.create_task(
                    self._transition(
                        active, partial(_record_candidate, attempt.attempt_id, candidate, updates)
                    )
                )
            )
        return _validate_candidate(graph, node_id, candidate, updates, state_json)

    async def _execute_branches(
        self, graph: CompiledWorkflow, active: _ActiveRun, run: WorkflowRun
    ) -> None:
        assert run.cursor is not None
        group = graph.joins[run.cursor]
        if run.parallel_branches != group.branches:
            raise RecoveryError("Checkpoint branches do not match the compiled parallel group.")
        statuses = {node.node_id: node.status for node in run.nodes}
        validating = [
            branch for branch in group.branches if statuses[branch] == NodeStatus.VALIDATING
        ]
        ready = [branch for branch in group.branches if statuses[branch] == NodeStatus.READY]
        limits = graph.workflow.limits
        concurrency = limits.max_parallelism if limits else len(group.branches)
        remaining = remaining_attempts(graph, run)
        attempts: list[NodeAttempt] = []
        if validating:
            for branch in validating[:concurrency]:
                attempt = _latest_for(run, branch)
                assert attempt is not None
                attempts.append(attempt)
        elif remaining == 0:
            branch = ready[0]
            await self._transition(active, partial(_fail_node, branch, FailureCode.RUN_BUDGET))
            raise RunExecutionError(run.run_id, branch, FailureCode.RUN_BUDGET)
        else:
            fork = _latest_for(run, group.fork)
            assert fork is not None and fork.output_json is not None
            batch_size = concurrency if remaining is None else min(concurrency, remaining)
            for branch in ready[:batch_size]:
                attempts.append(await self._begin(active, branch, fork.output_json))
        failure = await self._run_branch_batch(graph, group, active, run, attempts)
        if failure is not None:
            branch, error = failure
            await self._transition(active, partial(_fail_node, branch, error.code))
            raise RunExecutionError(run.run_id, branch, error.code) from error.cause

    async def _run_branch_batch(
        self,
        graph: CompiledWorkflow,
        group: ParallelGroup,
        active: _ActiveRun,
        run: WorkflowRun,
        attempts: list[NodeAttempt],
    ) -> tuple[str, _NodeFailed] | None:
        tasks = {
            asyncio.create_task(
                self._execute_branch(graph, group, active, run, attempt)
            ): attempt.node_id
            for attempt in attempts
        }
        pending = set(tasks)
        try:
            while pending:
                done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                for task in tasks:
                    if task in done:
                        try:
                            task.result()
                        except _NodeFailed as exc:
                            return tasks[task], exc
        except asyncio.CancelledError:
            await self._request_cancel(active)
            raise
        finally:
            for task in pending:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        return None

    async def _execute_branch(
        self,
        graph: CompiledWorkflow,
        group: ParallelGroup,
        active: _ActiveRun,
        run: WorkflowRun,
        attempt: NodeAttempt,
    ) -> None:
        _, output, _, _ = await self._candidate(graph, active, run, attempt)
        await join_on_cancel(
            asyncio.create_task(
                self._transition(
                    active, partial(_complete_branch, group, attempt.attempt_id, output)
                )
            )
        )

    async def _invoke(
        self,
        node: NodeSpec,
        attempt: NodeAttempt,
        input_json: bytes,
        state_json: bytes,
        active: _ActiveRun,
    ) -> tuple[bytes, bytes]:
        phase = FailureCode.INPUT_VALIDATION
        try:
            value = decode_typed(cast(type[object], node.input_schema), input_json)
            phase = FailureCode.PRECONDITION
            node.check_preconditions(value)
            async with active.lock:
                assert active.stored is not None
                run = active.stored.snapshot
                if active.commit_error is not None or run.status is RunStatus.CANCELLING:
                    raise _CancellationRequested
                context = ExecutionContext(
                    run.run_id,
                    attempt.node_id,
                    attempt.attempt_id,
                    MappingProxyType(cast(dict[str, JsonValue], decode_value(state_json))),
                    _publish_evidence=partial(self._record_evidence, active, attempt.attempt_id),
                )
                handler = asyncio.create_task(self._executor.execute(node, value, context))
                active.handlers.add(handler)
            phase = FailureCode.HANDLER
            try:
                result = await handler
            finally:
                active.handlers.remove(handler)
            task = asyncio.current_task()
            if task is not None and task.cancelling():
                raise asyncio.CancelledError
            phase = FailureCode.OUTPUT_VALIDATION
            if not isinstance(result, NodeResult):
                raise OutputValidationError("Handlers must return NodeResult.")
            candidate = encode_value(result.output)
            phase = FailureCode.STATE_UPDATE
            updates = encode_value(dict(result.state_updates))
            return candidate, updates
        except _CancellationRequested:
            raise
        except NodeTimeoutError as exc:
            raise _NodeFailed(FailureCode.TIMEOUT, exc) from exc
        except AgentExecutionError as exc:
            raise _NodeFailed(exc.code, exc) from exc
        except Exception as exc:
            if active.commit_error is not None:
                raise active.commit_error from None
            raise _NodeFailed(phase, exc) from exc

    async def _finalize_cancel(self, active: _ActiveRun) -> None:
        async with active.lock:
            assert active.stored is not None
            run = active.stored.snapshot
            nodes = tuple(
                replace(node, status=NodeStatus.CANCELLED)
                if node.status
                in (NodeStatus.PENDING, NodeStatus.READY, NodeStatus.RUNNING, NodeStatus.VALIDATING)
                else node
                for node in run.nodes
            )
            attempts = tuple(
                replace(attempt, status=AttemptStatus.CANCELLED)
                if attempt.status in (AttemptStatus.RUNNING, AttemptStatus.VALIDATING)
                else attempt
                for attempt in run.attempts
            )
            events = tuple(
                EventDraft(EventKind.NODE_CANCELLED, node.node_id, _attempt_id(run, node.node_id))
                for old, node in zip(run.nodes, nodes, strict=True)
                if old != node
            ) + (EventDraft(EventKind.RUN_CANCELLED),)
            active.stored = await self._store.commit(
                replace(
                    run,
                    nodes=nodes,
                    attempts=attempts,
                    status=RunStatus.CANCELLED,
                    cursor=None,
                    parallel_branches=(),
                    revision=run.revision + 1,
                ),
                expected_revision=run.revision,
                events=events,
            )


_TERMINAL_RUNS = frozenset({RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED})
_INACTIVE_RUNS = _TERMINAL_RUNS | {RunStatus.PAUSED}


def _attempt_id(run: WorkflowRun, node_id: str) -> str | None:
    attempt = _latest_for(run, node_id)
    return None if attempt is None else attempt.attempt_id


def _next_input(run: WorkflowRun, latest: NodeAttempt | None) -> bytes:
    if latest is None:
        return run.input_json
    payload = (
        latest.input_json if latest.status is AttemptStatus.INTERRUPTED else latest.output_json
    )
    assert payload is not None
    return payload


def _latest_for(run: WorkflowRun, node_id: str) -> NodeAttempt | None:
    return next((attempt for attempt in reversed(run.attempts) if attempt.node_id == node_id), None)


def _attempt_index(run: WorkflowRun, attempt_id: str) -> int:
    for index, attempt in enumerate(run.attempts):
        if attempt.attempt_id == attempt_id:
            return index
    raise StateTransitionError("Transition requires an existing attempt.")


def _set_attempt(run: WorkflowRun, index: int, attempt: NodeAttempt) -> tuple[NodeAttempt, ...]:
    return (*run.attempts[:index], attempt, *run.attempts[index + 1 :])


def _record_interruption(
    interrupted: dict[str, bool], run: WorkflowRun
) -> tuple[WorkflowRun, tuple[EventDraft, ...]]:
    nodes: dict[str, NodeStatus] = {}
    events: list[EventDraft] = []
    attempts: list[NodeAttempt] = []
    for attempt in run.attempts:
        if attempt.attempt_id in interrupted:
            if interrupted[attempt.attempt_id]:
                attempt = replace(attempt, status=AttemptStatus.UNCERTAIN)
                nodes[attempt.node_id] = NodeStatus.SUSPENDED
                event = EventKind.NODE_SUSPENDED
            else:
                attempt = replace(attempt, status=AttemptStatus.INTERRUPTED)
                nodes[attempt.node_id] = NodeStatus.READY
                event = EventKind.NODE_INTERRUPTED
            events.append(EventDraft(event, attempt.node_id, attempt.attempt_id))
        attempts.append(attempt)
    status = run.status
    if any(interrupted.values()):
        status = RunStatus.PAUSED
        events.append(EventDraft(EventKind.RUN_PAUSED))
    return replace(
        run,
        status=status,
        attempts=tuple(attempts),
        nodes=tuple(
            replace(node, status=nodes.get(node.node_id, node.status)) for node in run.nodes
        ),
    ), tuple(events)


def _start_node(
    node_id: str, attempt_id: str, input_json: bytes, run: WorkflowRun
) -> tuple[WorkflowRun, tuple[EventDraft, ...]]:
    previous = _latest_for(run, node_id)
    number = 1 if previous is None else previous.number + 1
    return replace(
        run,
        nodes=tuple(
            replace(node, status=NodeStatus.RUNNING) if node.node_id == node_id else node
            for node in run.nodes
        ),
        attempts=(
            *run.attempts,
            NodeAttempt(attempt_id, node_id, number, AttemptStatus.RUNNING, input_json=input_json),
        ),
    ), (EventDraft(EventKind.NODE_STARTED, node_id, attempt_id),)


def _record_candidate(
    attempt_id: str, candidate: bytes, updates: bytes, run: WorkflowRun
) -> tuple[WorkflowRun, tuple[EventDraft, ...]]:
    index = _attempt_index(run, attempt_id)
    attempt = replace(
        run.attempts[index],
        status=AttemptStatus.VALIDATING,
        candidate_json=candidate,
        candidate_state_json=updates,
    )
    return replace(
        run,
        attempts=_set_attempt(run, index, attempt),
        nodes=tuple(
            replace(node, status=NodeStatus.VALIDATING) if node.node_id == attempt.node_id else node
            for node in run.nodes
        ),
    ), (EventDraft(EventKind.NODE_VALIDATING, attempt.node_id, attempt_id),)


def _append_evidence(
    attempt_id: str, evidence: AttemptEvidence, run: WorkflowRun
) -> tuple[WorkflowRun, tuple[EventDraft, ...]]:
    index = _attempt_index(run, attempt_id)
    attempt = run.attempts[index]
    if attempt.status is not AttemptStatus.RUNNING:
        raise StateTransitionError("Evidence requires the original active attempt.")
    updated = replace(attempt, evidence=(*attempt.evidence, evidence))
    event = EventDraft(EventKind(evidence.kind.value), attempt.node_id, attempt_id)
    return replace(run, attempts=_set_attempt(run, index, updated)), (event,)


def _validate_candidate(
    graph: CompiledWorkflow, node_id: str, candidate: bytes, updates: bytes, base_state: bytes
) -> tuple[object, bytes, str | ParallelGroup | None, bytes]:
    node = graph.nodes[node_id]
    phase = FailureCode.OUTPUT_VALIDATION
    try:
        output = decode_typed(cast(type[object], node.output_schema), candidate)
        output_json = encode_value(output)
        phase = FailureCode.POSTCONDITION
        node.check_postconditions(output)
        phase = FailureCode.ROUTING
        successor: str | ParallelGroup | None = graph.forks.get(node_id)
        if successor is None:
            target = node.select_successor(output)
            if target is None and node.successors:
                raise RoutingError("A nonterminal node must select a successor.")
            if target is not None:
                successor = graph.routes[node_id, target]
                if successor is None:
                    phase = FailureCode.LOOP_LIMIT
                    raise RoutingError("Workflow loop iteration limit reached.")
        phase = FailureCode.STATE_UPDATE
        replacements = cast(dict[str, JsonValue], decode_value(updates))
        if not replacements.keys() <= node.state_keys:
            raise ValueEncodingError("A node replaced an undeclared state key.")
        state = cast(dict[str, JsonValue], decode_value(base_state))
        state.update(replacements)
        return output, output_json, successor, encode_value(state)
    except Exception as exc:
        raise _NodeFailed(phase, exc) from exc


def _complete_node(
    attempt_id: str,
    output: bytes,
    successor: str | ParallelGroup | None,
    state_json: bytes,
    run: WorkflowRun,
) -> tuple[WorkflowRun, tuple[EventDraft, ...]]:
    index = _attempt_index(run, attempt_id)
    attempt = replace(run.attempts[index], status=AttemptStatus.SUCCEEDED, output_json=output)
    if isinstance(successor, ParallelGroup):
        cursor, branches, ready = successor.join, successor.branches, successor.branches
    else:
        cursor, branches, ready = successor, (), () if successor is None else (successor,)
    nodes: list[NodeRecord] = []
    events = [EventDraft(EventKind.NODE_COMPLETED, attempt.node_id, attempt_id)]
    for node in run.nodes:
        if node.node_id == attempt.node_id:
            node = replace(node, status=NodeStatus.COMPLETED, output_json=output)
        elif node.node_id in ready:
            node = replace(node, status=NodeStatus.READY)
        elif cursor is None and node.status is NodeStatus.PENDING:
            node = replace(node, status=NodeStatus.SKIPPED)
            events.append(EventDraft(EventKind.NODE_SKIPPED, node.node_id))
        nodes.append(node)
    events.extend(EventDraft(EventKind.NODE_READY, node_id) for node_id in ready)
    if cursor is None:
        events.append(EventDraft(EventKind.RUN_COMPLETED))
    return replace(
        run,
        nodes=tuple(nodes),
        attempts=_set_attempt(run, index, attempt),
        state_json=state_json,
        cursor=cursor,
        parallel_branches=branches,
        status=RunStatus.COMPLETED if cursor is None else RunStatus.RUNNING,
        output_json=output if cursor is None else None,
    ), tuple(events)


def _complete_branch(
    group: ParallelGroup, attempt_id: str, output: bytes, run: WorkflowRun
) -> tuple[WorkflowRun, tuple[EventDraft, ...]]:
    index = _attempt_index(run, attempt_id)
    attempt = replace(run.attempts[index], status=AttemptStatus.SUCCEEDED, output_json=output)
    joined = all(
        node.status is NodeStatus.COMPLETED
        for node in run.nodes
        if node.node_id in group.branches and node.node_id != attempt.node_id
    )
    nodes = tuple(
        replace(node, status=NodeStatus.COMPLETED, output_json=output)
        if node.node_id == attempt.node_id
        else replace(node, status=NodeStatus.READY)
        if joined and node.node_id == group.join
        else node
        for node in run.nodes
    )
    events = (EventDraft(EventKind.NODE_COMPLETED, attempt.node_id, attempt_id),)
    if joined:
        events += (EventDraft(EventKind.NODE_READY, group.join),)
    return replace(
        run,
        nodes=nodes,
        attempts=_set_attempt(run, index, attempt),
        parallel_branches=() if joined else run.parallel_branches,
    ), events


def _fail_node(
    node_id: str, code: FailureCode, run: WorkflowRun
) -> tuple[WorkflowRun, tuple[EventDraft, ...]]:
    failure = Failure(code, node_id)
    attempts: list[NodeAttempt] = []
    for attempt in run.attempts:
        if attempt.status in (AttemptStatus.RUNNING, AttemptStatus.VALIDATING):
            if attempt.node_id == node_id:
                attempt = replace(attempt, status=AttemptStatus.FAILED, failure=failure)
            else:
                attempt = replace(attempt, status=AttemptStatus.CANCELLED)
        attempts.append(attempt)
    nodes: list[NodeRecord] = []
    events: list[EventDraft] = []
    for node in run.nodes:
        if node.node_id == node_id and code is not FailureCode.RUN_BUDGET:
            node = replace(node, status=NodeStatus.FAILED)
            events.append(
                EventDraft(EventKind.NODE_FAILED, node.node_id, _attempt_id(run, node_id))
            )
        elif node.status is NodeStatus.PENDING:
            node = replace(node, status=NodeStatus.SKIPPED)
            events.append(EventDraft(EventKind.NODE_SKIPPED, node.node_id))
        elif node.status in {NodeStatus.READY, NodeStatus.RUNNING, NodeStatus.VALIDATING}:
            node = replace(node, status=NodeStatus.CANCELLED)
            events.append(
                EventDraft(EventKind.NODE_CANCELLED, node.node_id, _attempt_id(run, node.node_id))
            )
        nodes.append(node)
    events.append(EventDraft(EventKind.RUN_FAILED))
    return replace(
        run,
        nodes=tuple(nodes),
        attempts=tuple(attempts),
        status=RunStatus.FAILED,
        failure=failure,
        cursor=None,
        parallel_branches=(),
    ), tuple(events)
