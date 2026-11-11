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
    AttemptStatus,
    EventDraft,
    EventKind,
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
    Workflow,
)
from ortheon.core.errors import (
    InputValidationError,
    NodeTimeoutError,
    OutputValidationError,
    RecoveryError,
    RevisionConflict,
    RunExecutionError,
    RuntimeClosedError,
    StateTransitionError,
    UncertainEffectError,
    ValueEncodingError,
)
from ortheon.core.ports.run_store import RunStore
from ortheon.features.execution._ports.executor import Executor
from ortheon.features.execution._tasks import finish_cleanup, join_on_cancel
from ortheon.features.execution.compiler import compile_workflow
from ortheon.features.execution.scheduler import next_node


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
    handler: asyncio.Task[NodeResult[object]] | None = None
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
    its handler. ``close`` cancels and joins active runs; injected stores remain
    caller-owned. Handler cancellation must be cooperative.
    """

    def __init__(
        self, store: RunStore, executor: Executor, *, exclusive_store: bool = False
    ) -> None:
        self._store = store
        self._executor = executor
        self._exclusive_store = exclusive_store
        self._active: dict[str, _ActiveRun] = {}
        self._closed = False

    async def run(
        self, workflow: Workflow, *, input: object, run_id: str | None = None
    ) -> RunResult:
        """Compile and execute, raising RunExecutionError on committed node failure.

        Invalid workflow input creates no run. Cancellation is re-raised only after
        owned work is joined. Persistence errors propagate without inventing a
        successful or failed terminal transition.
        """
        if self._closed:
            raise RuntimeClosedError("Runtime is closed.")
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
                    node.id, NodeStatus.READY if node.id == workflow.entry else NodeStatus.PENDING
                )
                for node in workflow.nodes
            ),
            cursor=workflow.entry,
        )
        return await self._execute(graph, identity, partial(self._create, initial))

    async def resume(self, workflow: Workflow, *, run_id: str) -> RunResult:
        """Continue an interrupted run with the same workflow version and definition.

        Already committed work is retained. Interrupted pure handlers replay
        with a new attempt. A persisted candidate goes directly to validation.
        Terminal runs can be inspected; unresolved effects raise UncertainEffectError.
        """
        if self._closed:
            raise RuntimeClosedError("Runtime is closed.")
        if not self._exclusive_store:
            raise RecoveryError(
                "Resume requires an exclusively owned run store. Use sqlite_runtime."
            )
        graph = compile_workflow(workflow)
        return await self._execute(graph, run_id, partial(self._load_checkpoint, graph, run_id))

    async def _execute(
        self,
        graph: CompiledWorkflow,
        run_id: str,
        load: Callable[[], Awaitable[StoredRun]],
    ) -> RunResult:
        if run_id in self._active:
            raise RevisionConflict(f"Run {run_id} is already active.")
        active = self._active[run_id] = _ActiveRun()
        active.driver = asyncio.create_task(self._drive(graph, load, active))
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

    async def cancel(self, run_id: str) -> bool:
        """Commit cancellation intent and signal work; return false for settled or paused runs.

        Only runs owned by this runtime can be signaled. The result of ``run`` remains
        the join boundary; this command does not wait for arbitrary handler cleanup.
        """
        active = self._active.get(run_id)
        if active is None:
            stored = await self._store.get(run_id)
            if stored.snapshot.status in _INACTIVE_RUNS:
                return False
            raise StateTransitionError("This runtime does not own the active run.")
        return await join_on_cancel(asyncio.create_task(self._request_cancel(active)))

    async def close(self) -> None:
        """Stop accepting work and cooperatively cancel and join every owned run."""
        caller = asyncio.current_task()
        if any(active.handler is caller for active in self._active.values()):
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
                    active.stored = await self._store.commit(
                        replace(
                            run,
                            status=RunStatus.CANCELLING,
                            cancel_requested=True,
                            revision=run.revision + 1,
                        ),
                        expected_revision=run.revision,
                        events=(EventDraft(EventKind.RUN_CANCELLING),),
                    )
                except Exception as exc:
                    active.commit_error = exc
                    raise
                finally:
                    # Even unavailable persistence must not leak an owned running task.
                    if active.handler is not None:
                        active.handler.cancel()
            return True

    async def _transition(self, active: _ActiveRun, change: _Change) -> StoredRun:
        async with active.lock:
            if active.commit_error is not None:
                raise active.commit_error
            assert active.stored is not None
            current = active.stored.snapshot
            if current.status is RunStatus.CANCELLING:
                raise _CancellationRequested
            proposed, events = change(current)
            active.stored = await self._store.commit(
                replace(proposed, revision=current.revision + 1),
                expected_revision=current.revision,
                events=events,
            )
            return active.stored

    async def _drive(
        self,
        graph: CompiledWorkflow,
        load: Callable[[], Awaitable[StoredRun]],
        active: _ActiveRun,
    ) -> RunResult:
        try:
            active.stored = await load()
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
            elif run.status is RunStatus.RUNNING and run.attempts:
                attempt = run.attempts[-1]
                if attempt.status is AttemptStatus.RUNNING:
                    node = graph.nodes[attempt.node_id]
                    await self._transition(
                        active, partial(_record_interruption, effect=node.effect)
                    )
                    if node.effect is Effect.EXTERNAL:
                        raise UncertainEffectError(
                            "Interrupted external handler requires reconciliation."
                        )
            while True:
                run = active.stored.snapshot
                if run.status is RunStatus.CANCELLING:
                    raise _CancellationRequested
                validated, stored = await self._execute_node(graph, active, run)
                if stored.snapshot.status is RunStatus.COMPLETED:
                    return RunResult(validated, stored.snapshot, stored.events)
        except asyncio.CancelledError, _CancellationRequested:
            await self._request_cancel(active)
            await self._finalize_cancel(active)
            raise asyncio.CancelledError from None

    async def _execute_node(
        self, graph: CompiledWorkflow, active: _ActiveRun, run: WorkflowRun
    ) -> tuple[object, StoredRun]:
        latest = run.attempts[-1] if run.attempts else None
        if latest is not None and latest.status is AttemptStatus.VALIDATING:
            node = graph.nodes[latest.node_id]
        else:
            node = next_node(graph, run)
        try:
            if latest is not None and latest.status is AttemptStatus.VALIDATING:
                candidate, updates = latest.candidate_json, latest.candidate_state_json
                assert candidate is not None and updates is not None
            else:
                input_json = _next_input(run, latest)
                await self._transition(
                    active,
                    partial(
                        _start_node, node_id=node.id, attempt_id=str(uuid4()), input_json=input_json
                    ),
                )
                candidate, updates = await self._invoke(node, input_json, active)
                await self._transition(
                    active, partial(_record_candidate, candidate=candidate, updates=updates)
                )
            validated, output, successor, state_json = _validate_candidate(
                node, candidate, updates, run
            )
            stored = await self._transition(
                active,
                partial(_complete_node, output=output, successor=successor, state_json=state_json),
            )
        except _NodeFailed as exc:
            await self._transition(active, partial(_fail_node, code=exc.code))
            raise RunExecutionError(run.run_id, node.id, exc.code) from exc.cause
        return validated, stored

    async def _invoke(
        self, node: NodeSpec, input_json: bytes, active: _ActiveRun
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
                    node.id,
                    run.attempts[-1].attempt_id,
                    MappingProxyType(cast(dict[str, JsonValue], decode_value(run.state_json))),
                )
                active.handler = asyncio.create_task(self._executor.execute(node, value, context))
            phase = FailureCode.HANDLER
            try:
                result = await active.handler
            finally:
                active.handler = None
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
        except Exception as exc:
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
                    revision=run.revision + 1,
                ),
                expected_revision=run.revision,
                events=events,
            )


_TERMINAL_RUNS = frozenset({RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED})
_INACTIVE_RUNS = _TERMINAL_RUNS | {RunStatus.PAUSED}


def _attempt_id(run: WorkflowRun, node_id: str) -> str | None:
    return next(
        (attempt.attempt_id for attempt in reversed(run.attempts) if attempt.node_id == node_id),
        None,
    )


def _next_input(run: WorkflowRun, latest: NodeAttempt | None) -> bytes:
    if latest is None:
        return run.input_json
    payload = (
        latest.input_json if latest.status is AttemptStatus.INTERRUPTED else latest.output_json
    )
    assert payload is not None
    return payload


def _record_interruption(
    run: WorkflowRun, effect: Effect
) -> tuple[WorkflowRun, tuple[EventDraft, ...]]:
    attempt = run.attempts[-1]
    if effect is Effect.PURE:
        attempt_status = AttemptStatus.INTERRUPTED
        node_status = NodeStatus.READY
        run_status = RunStatus.RUNNING
        events = (EventDraft(EventKind.NODE_INTERRUPTED, attempt.node_id, attempt.attempt_id),)
    else:
        attempt_status = AttemptStatus.UNCERTAIN
        node_status = NodeStatus.SUSPENDED
        run_status = RunStatus.PAUSED
        events = (
            EventDraft(EventKind.NODE_SUSPENDED, attempt.node_id, attempt.attempt_id),
            EventDraft(EventKind.RUN_PAUSED),
        )
    return replace(
        run,
        status=run_status,
        attempts=(*run.attempts[:-1], replace(attempt, status=attempt_status)),
        nodes=tuple(
            replace(node, status=node_status) if node.node_id == attempt.node_id else node
            for node in run.nodes
        ),
    ), events


def _start_node(
    run: WorkflowRun, node_id: str, attempt_id: str, input_json: bytes
) -> tuple[WorkflowRun, tuple[EventDraft, ...]]:
    latest = run.attempts[-1] if run.attempts else None
    number = (
        latest.number + 1
        if latest is not None and latest.status is AttemptStatus.INTERRUPTED
        else 1
    )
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
    run: WorkflowRun, candidate: bytes, updates: bytes
) -> tuple[WorkflowRun, tuple[EventDraft, ...]]:
    attempt = replace(
        run.attempts[-1],
        status=AttemptStatus.VALIDATING,
        candidate_json=candidate,
        candidate_state_json=updates,
    )
    return replace(
        run,
        attempts=(*run.attempts[:-1], attempt),
        nodes=tuple(
            replace(node, status=NodeStatus.VALIDATING) if node.node_id == attempt.node_id else node
            for node in run.nodes
        ),
    ), (EventDraft(EventKind.NODE_VALIDATING, attempt.node_id, attempt.attempt_id),)


def _validate_candidate(
    node: NodeSpec, candidate: bytes, updates: bytes, run: WorkflowRun
) -> tuple[object, bytes, str | None, bytes]:
    phase = FailureCode.OUTPUT_VALIDATION
    try:
        output = decode_typed(cast(type[object], node.output_schema), candidate)
        output_json = encode_value(output)
        phase = FailureCode.POSTCONDITION
        node.check_postconditions(output)
        phase = FailureCode.ROUTING
        successor = node.select_successor(output)
        phase = FailureCode.STATE_UPDATE
        replacements = cast(dict[str, JsonValue], decode_value(updates))
        if not replacements.keys() <= node.state_keys:
            raise ValueEncodingError("A node replaced an undeclared state key.")
        state = cast(dict[str, JsonValue], decode_value(run.state_json))
        state.update(replacements)
        return output, output_json, successor, encode_value(state)
    except Exception as exc:
        raise _NodeFailed(phase, exc) from exc


def _complete_node(
    run: WorkflowRun, output: bytes, successor: str | None, state_json: bytes
) -> tuple[WorkflowRun, tuple[EventDraft, ...]]:
    attempt = replace(run.attempts[-1], status=AttemptStatus.SUCCEEDED, output_json=output)
    nodes: list[NodeRecord] = []
    events = [EventDraft(EventKind.NODE_COMPLETED, attempt.node_id, attempt.attempt_id)]
    for node in run.nodes:
        if node.node_id == attempt.node_id:
            node = replace(node, status=NodeStatus.COMPLETED, output_json=output)
        elif node.node_id == successor:
            node = replace(node, status=NodeStatus.READY)
            events.append(EventDraft(EventKind.NODE_READY, node.node_id))
        elif successor is None and node.status is NodeStatus.PENDING:
            node = replace(node, status=NodeStatus.SKIPPED)
            events.append(EventDraft(EventKind.NODE_SKIPPED, node.node_id))
        nodes.append(node)
    if successor is None:
        events.append(EventDraft(EventKind.RUN_COMPLETED))
    return replace(
        run,
        nodes=tuple(nodes),
        attempts=(*run.attempts[:-1], attempt),
        state_json=state_json,
        cursor=successor,
        status=RunStatus.COMPLETED if successor is None else RunStatus.RUNNING,
        output_json=output if successor is None else None,
    ), tuple(events)


def _fail_node(run: WorkflowRun, code: FailureCode) -> tuple[WorkflowRun, tuple[EventDraft, ...]]:
    failure = Failure(code, run.cursor)
    attempt = replace(run.attempts[-1], status=AttemptStatus.FAILED, failure=failure)
    nodes: list[NodeRecord] = []
    events = [EventDraft(EventKind.NODE_FAILED, attempt.node_id, attempt.attempt_id)]
    for node in run.nodes:
        if node.node_id == attempt.node_id:
            node = replace(node, status=NodeStatus.FAILED)
        elif node.status is NodeStatus.PENDING:
            node = replace(node, status=NodeStatus.SKIPPED)
            events.append(EventDraft(EventKind.NODE_SKIPPED, node.node_id))
        nodes.append(node)
    events.append(EventDraft(EventKind.RUN_FAILED))
    return replace(
        run,
        nodes=tuple(nodes),
        attempts=(*run.attempts[:-1], attempt),
        status=RunStatus.FAILED,
        failure=failure,
        cursor=None,
    ), tuple(events)
