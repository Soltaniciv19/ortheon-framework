"""Relay durable dispatch reservations and coordinate one run delivery at a time."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import aclosing
from typing import Protocol

from ortheon.core.contracts.run import RunStatus
from ortheon.core.errors import RecoveryError


class RunDispatch(Protocol):
    async def reserve_dispatch(self, retry_seconds: float) -> str | None: ...

    async def claim(self, run_id: str, lease_seconds: float) -> tuple[str, RunStatus] | None: ...

    async def renew(self, run_id: str, token: str, lease_seconds: float) -> RunStatus | None: ...

    async def release(self, run_id: str, token: str) -> None: ...


class Delivery(Protocol):
    @property
    def run_id(self) -> str: ...

    async def acknowledge(self) -> None: ...

    async def reject(self) -> None: ...


class TaskBroker(Protocol):
    async def publish(self, run_id: str) -> None: ...

    def deliveries(self) -> AsyncGenerator[Delivery]: ...


type DriveRun = Callable[[str, str], Awaitable[None]]


async def relay(
    dispatch: RunDispatch, broker: TaskBroker, *, retry_seconds: float, poll_seconds: float
) -> None:
    """Publish reserved run IDs. A reservation remains retryable after a crash."""
    while True:
        run_id = await dispatch.reserve_dispatch(retry_seconds)
        if run_id is None:
            await asyncio.sleep(poll_seconds)
        else:
            await broker.publish(run_id)


async def consume(
    dispatch: RunDispatch, broker: TaskBroker, drive: DriveRun, *, lease_seconds: float
) -> None:
    """Consume serially. A failed worker leaves unsettled work recoverable."""
    async with aclosing(broker.deliveries()) as deliveries:
        async for delivery in deliveries:
            claim = await dispatch.claim(delivery.run_id, lease_seconds)
            if claim is not None:
                token, status = claim
                try:
                    await _drive_with_lease(
                        dispatch, drive, delivery.run_id, token, status, lease_seconds
                    )
                except RecoveryError:
                    await delivery.reject()
                    raise
                await dispatch.release(delivery.run_id, token)
            await delivery.acknowledge()


async def _drive_with_lease(
    dispatch: RunDispatch,
    drive: DriveRun,
    run_id: str,
    token: str,
    status: RunStatus,
    lease_seconds: float,
) -> None:
    async def execute() -> RecoveryError | None:
        try:
            await drive(run_id, token)
        except RecoveryError as exc:
            return exc
        return None

    async def monitor() -> None:
        while True:
            await asyncio.sleep(lease_seconds / 3)
            observed = await dispatch.renew(run_id, token, lease_seconds)
            if observed is None or (
                observed is RunStatus.CANCELLING and status is not RunStatus.CANCELLING
            ):
                return

    async with asyncio.TaskGroup() as group:
        execution = group.create_task(execute())
        heartbeat = group.create_task(monitor())
        done, _ = await asyncio.wait((execution, heartbeat), return_when=asyncio.FIRST_COMPLETED)
        if execution not in done:
            execution.cancel()
        heartbeat.cancel()
    if not execution.cancelled() and (error := execution.result()) is not None:
        raise error
