import asyncio
from collections.abc import Awaitable, Callable

import pytest

from ortheon import (
    AttemptStatus,
    EventKind,
    ExecutionContext,
    FailureCode,
    Node,
    NodeResult,
    NodeStatus,
    PersistenceError,
    RunExecutionError,
    RunStatus,
    RuntimeClosedError,
    StateTransitionError,
    Workflow,
    local_runtime,
)
from ortheon.core.contracts.run import EventDraft, StoredRun, WorkflowRun
from ortheon.features.execution._connectors.memory_run_store import InMemoryRunStore


def workflow(
    handler: Callable[[int, ExecutionContext], Awaitable[NodeResult[int]]],
    *,
    timeout: float | None = None,
) -> Workflow:
    return Workflow(
        "cancellation",
        (Node("work", handler, int, int, timeout=timeout),),
        "work",
        frozenset({"work"}),
        int,
    )


@pytest.mark.parametrize("cancel_caller", [False, True])
async def test_cancellation_commits_intent_before_signalling_handler(cancel_caller: bool) -> None:
    entered = asyncio.Event()
    intent_seen = asyncio.Event()
    runtime = local_runtime()

    async def handler(value: int, context: ExecutionContext) -> NodeResult[int]:
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            stored = await runtime.inspect(context.run_id)
            assert stored.snapshot.status is RunStatus.CANCELLING
            assert stored.snapshot.cancel_requested
            assert stored.events[-1].kind is EventKind.RUN_CANCELLING
            intent_seen.set()
            raise
        return NodeResult(value)

    task = asyncio.create_task(runtime.run(workflow(handler), input=3, run_id="cancel"))
    await entered.wait()
    if cancel_caller:
        task.cancel()
    else:
        assert await runtime.cancel("cancel")
    with pytest.raises(asyncio.CancelledError):
        await task
    assert intent_seen.is_set()
    stored = await runtime.inspect("cancel")
    assert stored.snapshot.status is RunStatus.CANCELLED
    assert stored.snapshot.output_json is None
    assert stored.snapshot.nodes[0].status is NodeStatus.CANCELLED
    assert stored.snapshot.attempts[0].status is AttemptStatus.CANCELLED
    assert stored.events[-1].kind is EventKind.RUN_CANCELLED
    assert EventKind.NODE_COMPLETED not in {event.kind for event in stored.events}
    assert not await runtime.cancel("cancel")
    await runtime.close()


async def test_repeated_caller_cancellation_joins_handler_cleanup() -> None:
    entered = asyncio.Event()
    cleaning = asyncio.Event()
    release = asyncio.Event()
    cleaned = asyncio.Event()
    runtime = local_runtime()

    async def handler(value: int, context: ExecutionContext) -> NodeResult[int]:
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaning.set()
            await release.wait()
            cleaned.set()
        return NodeResult(value)

    task = asyncio.create_task(runtime.run(workflow(handler), input=3, run_id="repeat"))
    await entered.wait()
    task.cancel()
    await cleaning.wait()
    task.cancel()
    assert not task.done()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert cleaned.is_set()
    assert (await runtime.inspect("repeat")).snapshot.status is RunStatus.CANCELLED
    await runtime.close()


async def test_handler_suppressing_cancellation_cannot_commit_success() -> None:
    entered = asyncio.Event()
    suppressed = asyncio.Event()
    runtime = local_runtime()

    async def handler(value: int, context: ExecutionContext) -> NodeResult[int]:
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            suppressed.set()
            return NodeResult(value)
        return NodeResult(value)

    task = asyncio.create_task(runtime.run(workflow(handler), input=3, run_id="suppress"))
    await entered.wait()
    assert await runtime.cancel("suppress")
    with pytest.raises(asyncio.CancelledError):
        await task
    assert suppressed.is_set()
    stored = await runtime.inspect("suppress")
    assert stored.snapshot.status is RunStatus.CANCELLED
    assert stored.snapshot.attempts[0].output_json is None
    assert EventKind.NODE_COMPLETED not in {event.kind for event in stored.events}
    await runtime.close()


async def test_close_cancels_and_joins_active_work_and_rejects_new_runs() -> None:
    entered = asyncio.Event()
    cleaned = asyncio.Event()
    runtime = local_runtime()

    async def handler(value: int, context: ExecutionContext) -> NodeResult[int]:
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaned.set()
        return NodeResult(value)

    graph = workflow(handler)
    task = asyncio.create_task(runtime.run(graph, input=3, run_id="close"))
    await entered.wait()
    await runtime.close()
    assert cleaned.is_set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert (await runtime.inspect("close")).snapshot.status is RunStatus.CANCELLED
    with pytest.raises(RuntimeClosedError):
        await runtime.run(graph, input=3)
    with pytest.raises(RuntimeClosedError):
        async with runtime:
            pytest.fail("A closed runtime was reopened")
    await runtime.close()


async def test_handler_cannot_deadlock_by_closing_its_own_runtime() -> None:
    runtime = local_runtime()

    async def handler(value: int, context: ExecutionContext) -> NodeResult[int]:
        await runtime.close()
        return NodeResult(value)

    with pytest.raises(RunExecutionError) as failure:
        await runtime.run(workflow(handler), input=1, run_id="self-close")
    assert isinstance(failure.value.__cause__, StateTransitionError)
    assert (await runtime.inspect("self-close")).snapshot.status is RunStatus.FAILED
    await runtime.close()


@pytest.mark.parametrize("suppress", [False, True])
async def test_timeout_is_a_committed_failure_even_if_handler_suppresses_it(suppress: bool) -> None:
    cleaned = asyncio.Event()

    async def handler(value: int, context: ExecutionContext) -> NodeResult[int]:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            if suppress:
                return NodeResult(value)
            raise
        finally:
            cleaned.set()
        return NodeResult(value)

    async with local_runtime() as runtime:
        with pytest.raises(RunExecutionError) as failure:
            await runtime.run(workflow(handler, timeout=0), input=3, run_id="timeout")
        assert failure.value.code == FailureCode.TIMEOUT
        assert cleaned.is_set()
        stored = await runtime.inspect("timeout")
        assert stored.snapshot.status is RunStatus.FAILED
        assert stored.snapshot.attempts[0].status is AttemptStatus.FAILED
        assert stored.snapshot.attempts[0].failure is not None
        assert stored.snapshot.attempts[0].failure.code is FailureCode.TIMEOUT
        assert EventKind.NODE_COMPLETED not in {event.kind for event in stored.events}


async def test_handler_timeout_error_is_not_misclassified_as_deadline_expiry() -> None:
    async def handler(value: int, context: ExecutionContext) -> NodeResult[int]:
        raise TimeoutError("provider detail")

    async with local_runtime() as runtime:
        with pytest.raises(RunExecutionError) as failure:
            await runtime.run(workflow(handler), input=3, run_id="handler-timeout")
        assert failure.value.code == FailureCode.HANDLER
        assert isinstance(failure.value.__cause__, TimeoutError)
        stored = await runtime.inspect("handler-timeout")
        assert stored.snapshot.failure is not None
        assert stored.snapshot.failure.code is FailureCode.HANDLER
        assert "provider detail" not in repr(stored)


class RejectCancellationStore(InMemoryRunStore):
    async def commit(
        self,
        run: WorkflowRun,
        *,
        expected_revision: int | None,
        events: tuple[EventDraft, ...],
    ) -> StoredRun:
        if run.status is RunStatus.CANCELLING:
            raise PersistenceError("Cancellation intent rejected")
        return await super().commit(run, expected_revision=expected_revision, events=events)


@pytest.mark.parametrize("cancel_caller", [False, True])
@pytest.mark.parametrize("suppress", [False, True])
async def test_failed_cancellation_commit_preserves_snapshot_and_joins_handler(
    cancel_caller: bool,
    suppress: bool,
) -> None:
    entered = asyncio.Event()
    cleaned = asyncio.Event()
    runtime = local_runtime(store=RejectCancellationStore())

    async def handler(value: int, context: ExecutionContext) -> NodeResult[int]:
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            if suppress:
                return NodeResult(value)
            raise
        finally:
            cleaned.set()
        return NodeResult(value)

    task = asyncio.create_task(runtime.run(workflow(handler), input=3, run_id="rejected"))
    await entered.wait()
    before = await runtime.inspect("rejected")
    if cancel_caller:
        task.cancel()
    else:
        with pytest.raises(PersistenceError):
            await runtime.cancel("rejected")
    with pytest.raises(PersistenceError):
        await task
    assert cleaned.is_set()
    assert await runtime.inspect("rejected") == before
    await runtime.close()


@pytest.mark.parametrize("phase", ["handler", "postcondition"])
async def test_application_cancellation_is_committed_and_propagated(phase: str) -> None:
    async def handler(value: int, context: ExecutionContext) -> NodeResult[int]:
        if phase == "handler":
            raise asyncio.CancelledError
        return NodeResult(value)

    def postcondition(value: int) -> bool:
        raise asyncio.CancelledError

    graph = Workflow(
        "self-cancel",
        (Node("n", handler, int, int, postconditions=(postcondition,)),),
        "n",
        frozenset({"n"}),
        int,
    )
    async with local_runtime() as runtime:
        with pytest.raises(asyncio.CancelledError):
            await runtime.run(graph, input=1, run_id="self-cancel")
        stored = await runtime.inspect("self-cancel")
    assert stored.snapshot.status is RunStatus.CANCELLED
    assert stored.snapshot.cancel_requested
    assert stored.snapshot.attempts[0].status is AttemptStatus.CANCELLED


class PausingCancellationStore(InMemoryRunStore):
    def __init__(self) -> None:
        super().__init__()
        self.committing = asyncio.Event()
        self.release = asyncio.Event()

    async def commit(
        self,
        run: WorkflowRun,
        *,
        expected_revision: int | None,
        events: tuple[EventDraft, ...],
    ) -> StoredRun:
        if run.status is RunStatus.CANCELLING:
            self.committing.set()
            await self.release.wait()
        return await super().commit(run, expected_revision=expected_revision, events=events)


async def test_cancelling_cancel_command_does_not_interrupt_intent_commit() -> None:
    entered = asyncio.Event()
    cleaned = asyncio.Event()
    store = PausingCancellationStore()
    runtime = local_runtime(store=store)

    async def handler(value: int, context: ExecutionContext) -> NodeResult[int]:
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaned.set()
        return NodeResult(value)

    task = asyncio.create_task(runtime.run(workflow(handler), input=3, run_id="intent"))
    await entered.wait()
    cancellation = asyncio.create_task(runtime.cancel("intent"))
    await store.committing.wait()
    cancellation.cancel()
    assert not cleaned.is_set()
    store.release.set()
    with pytest.raises(asyncio.CancelledError):
        await cancellation
    with pytest.raises(asyncio.CancelledError):
        await task
    assert cleaned.is_set()
    assert (await runtime.inspect("intent")).snapshot.status is RunStatus.CANCELLED
    await runtime.close()
