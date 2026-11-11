import asyncio
from collections.abc import AsyncGenerator
from dataclasses import dataclass

import pytest

from ortheon import ExecutionContext, Node, NodeResult, Workflow
from ortheon.core.contracts.run import EventKind, RunStatus
from ortheon.core.errors import InputValidationError, RecoveryError, RevisionConflict, RunNotFound
from ortheon.features.distributed.dispatch import Delivery, consume, relay
from ortheon.features.execution._connectors.local_executor import LocalExecutor
from ortheon.features.execution._connectors.memory_run_store import InMemoryRunStore
from ortheon.features.execution.service import OrtheonRuntime


@dataclass
class Notice:
    run_id: str
    acknowledged: bool = False
    rejected: bool = False

    async def acknowledge(self) -> None:
        self.acknowledged = True

    async def reject(self) -> None:
        self.rejected = True


class Broker:
    def __init__(self, *notices: Notice) -> None:
        self.notices = notices
        self.published: list[str] = []
        self.fail_publish = False

    async def publish(self, run_id: str) -> None:
        self.published.append(run_id)
        if self.fail_publish:
            raise ConnectionError("lost confirmation")
        raise asyncio.CancelledError

    async def deliveries(self) -> AsyncGenerator[Delivery]:
        for notice in self.notices:
            yield notice


class Dispatch:
    def __init__(self) -> None:
        self.claimed = False
        self.released = False
        self.reservations: list[float] = []
        self.renewal: RunStatus | None = RunStatus.RUNNING

    async def reserve_dispatch(self, retry_seconds: float) -> str:
        self.reservations.append(retry_seconds)
        return "run"

    async def claim(self, run_id: str, lease_seconds: float) -> tuple[str, RunStatus] | None:
        if self.claimed:
            return None
        self.claimed = True
        return "token", RunStatus.RUNNING

    async def renew(self, run_id: str, token: str, lease_seconds: float) -> RunStatus | None:
        return self.renewal

    async def release(self, run_id: str, token: str) -> None:
        self.released = True


async def test_duplicate_delivery_does_not_invoke_second_driver() -> None:
    first, duplicate = Notice("run"), Notice("run")
    dispatch = Dispatch()
    calls: list[tuple[str, str]] = []

    async def drive(run_id: str, token: str) -> None:
        assert not first.acknowledged and not dispatch.released
        calls.append((run_id, token))

    await consume(dispatch, Broker(first, duplicate), drive, lease_seconds=30)
    assert calls == [("run", "token")]
    assert dispatch.released and first.acknowledged and duplicate.acknowledged


async def test_mismatched_worker_rejects_delivery_and_retains_lease_for_backoff() -> None:
    notice = Notice("run")
    dispatch = Dispatch()

    async def drive(run_id: str, token: str) -> None:
        raise RecoveryError("mismatch")

    with pytest.raises(RecoveryError, match="mismatch"):
        await consume(dispatch, Broker(notice), drive, lease_seconds=30)
    assert notice.rejected and not notice.acknowledged
    assert not dispatch.released


@pytest.mark.parametrize("renewal", [RunStatus.CANCELLING, None])
async def test_interruption_joins_driver_before_releasing(renewal: RunStatus | None) -> None:
    notice = Notice("run")
    dispatch = Dispatch()
    dispatch.renewal = renewal
    stopped = asyncio.Event()

    async def drive(run_id: str, token: str) -> None:
        try:
            await asyncio.Future()
        finally:
            assert not dispatch.released and not notice.acknowledged
            stopped.set()

    async with asyncio.timeout(3):
        await consume(dispatch, Broker(notice), drive, lease_seconds=0.003)
    assert stopped.is_set() and dispatch.released and notice.acknowledged


async def test_worker_shutdown_joins_driver_and_leaves_delivery_unacknowledged() -> None:
    notice = Notice("run")
    dispatch = Dispatch()
    started = asyncio.Event()
    stopped = asyncio.Event()

    async def drive(run_id: str, token: str) -> None:
        try:
            started.set()
            await asyncio.Future()
        finally:
            stopped.set()

    async with asyncio.timeout(3):
        worker = asyncio.create_task(consume(dispatch, Broker(notice), drive, lease_seconds=30))
        await started.wait()
        worker.cancel()
        with pytest.raises(asyncio.CancelledError):
            await worker
    assert stopped.is_set() and not dispatch.released and not notice.acknowledged


async def test_relay_reserves_before_publish_and_can_restart_after_lost_confirmation() -> None:
    dispatch, broker = Dispatch(), Broker()
    broker.fail_publish = True
    with pytest.raises(ConnectionError, match="lost confirmation"):
        await relay(dispatch, broker, retry_seconds=3, poll_seconds=1)
    broker.fail_publish = False
    with pytest.raises(asyncio.CancelledError):
        await relay(dispatch, broker, retry_seconds=3, poll_seconds=1)
    assert dispatch.reservations == [3, 3]
    assert broker.published == ["run", "run"]


async def test_deferred_runtime_admission_and_cancellation_use_guarded_transitions() -> None:
    async def unreachable(value: int, context: ExecutionContext) -> NodeResult[int]:
        pytest.fail("A queued cancellation must finish before dispatch.")

    workflow = Workflow(
        id="queued",
        entry="node",
        terminals=frozenset({"node"}),
        input_schema=int,
        nodes=(Node("node", unreachable, int, int),),
    )
    store = InMemoryRunStore()
    async with OrtheonRuntime(store, LocalExecutor(), remote_cancellation=True) as submitter:
        with pytest.raises(InputValidationError):
            await submitter.submit(workflow, input="42", run_id="invalid")
        with pytest.raises(RunNotFound):
            await submitter.inspect("invalid")
        queued = await submitter.submit(workflow, input=42, run_id="queued")
        assert queued.snapshot.status is RunStatus.CREATED and not queued.snapshot.attempts
        with pytest.raises(RevisionConflict):
            await submitter.submit(workflow, input=99, run_id="queued")
        assert await submitter.cancel("queued")

    async with OrtheonRuntime(store, LocalExecutor(), exclusive_store=True) as worker:
        with pytest.raises(asyncio.CancelledError):
            await worker.resume(workflow, run_id="queued")
        finished = await worker.inspect("queued")
    assert finished.snapshot.status is RunStatus.CANCELLED and not finished.snapshot.attempts
    assert finished.events[-1].kind is EventKind.RUN_CANCELLED
