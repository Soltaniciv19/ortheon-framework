"""Optional PostgreSQL and RabbitMQ composition for distributed workflows."""

import asyncio
import math
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager
from uuid import UUID, uuid4

from ortheon.core.contracts.run import EventPage, RunStatus, StoredRun
from ortheon.core.contracts.workflow import Workflow
from ortheon.core.errors import (
    LeaseLostError,
    RecoveryError,
    RevisionConflict,
    RunExecutionError,
    UncertainEffectError,
)
from ortheon.features.distributed._connectors.rabbitmq import rabbitmq_broker
from ortheon.features.distributed.dispatch import consume, relay
from ortheon.features.execution._connectors.local_executor import LocalExecutor
from ortheon.features.execution._connectors.postgres_run_store import (
    PostgresRunStore,
    open_postgres_store,
)
from ortheon.features.execution.compiler import compile_workflow
from ortheon.features.execution.service import OrtheonRuntime

__all__ = ["DistributedClient", "distributed_client", "run_relay", "run_worker"]


class DistributedClient:
    """Submit, inspect, and request cancellation of PostgreSQL-backed runs."""

    def __init__(self, runtime: OrtheonRuntime) -> None:
        self._runtime = runtime

    async def submit(self, workflow: Workflow, *, input: object, run_id: UUID | None = None) -> str:
        """Return the run ID once the checkpoint and dispatch reservation commit."""
        identity = str(uuid4() if run_id is None else UUID(str(run_id)))
        await self._runtime.submit(workflow, input=input, run_id=identity)
        return identity

    async def inspect(self, run_id: str) -> StoredRun:
        """Return the committed checkpoint and lifecycle history."""
        return await self._runtime.inspect(run_id)

    async def read_events(self, run_id: str, *, after: int = 0, limit: int = 100) -> EventPage:
        """Read committed events after an exclusive sequence cursor."""
        return await self._runtime.read_events(run_id, after=after, limit=limit)

    async def cancel(self, run_id: str) -> bool:
        """Commit cancellation intent. A competing transition may raise RevisionConflict."""
        return await self._runtime.cancel(run_id)


@asynccontextmanager
async def distributed_client(dsn: str) -> AsyncIterator[DistributedClient]:
    """Open a submission and inspection context. The relay can start later."""
    async with open_postgres_store(dsn) as store:
        async with OrtheonRuntime(store, LocalExecutor(), remote_cancellation=True) as runtime:
            yield DistributedClient(runtime)


async def run_relay(
    dsn: str,
    rabbitmq_url: str,
    *,
    queue: str = "ortheon",
    poll_seconds: float = 0.5,
    retry_seconds: float = 30,
) -> None:
    """Publish dispatch reservations until cancelled or a dependency fails."""
    _validate_period(poll_seconds)
    _validate_period(retry_seconds)
    async with open_postgres_store(dsn) as store, rabbitmq_broker(rabbitmq_url, queue) as broker:
        await relay(store, broker, retry_seconds=retry_seconds, poll_seconds=poll_seconds)


async def run_worker(
    dsn: str,
    rabbitmq_url: str,
    workflows: Iterable[Workflow],
    *,
    queue: str = "ortheon",
    lease_seconds: float = 30,
) -> None:
    """Run one leased workflow at a time using an explicit versioned registry."""
    _validate_period(lease_seconds)
    registry: dict[tuple[str, str], Workflow] = {}
    for workflow in workflows:
        compile_workflow(workflow)
        key = (workflow.id, workflow.version)
        if key in registry:
            raise ValueError("Workflow ID and version must be unique in the worker registry.")
        registry[key] = workflow
    if not registry:
        raise ValueError("The worker registry must contain at least one workflow.")
    async with open_postgres_store(dsn) as store, rabbitmq_broker(rabbitmq_url, queue) as broker:

        async def drive(run_id: str, token: str) -> None:
            await _execute_claim(store, registry, run_id, token)

        await consume(store, broker, drive, lease_seconds=lease_seconds)


async def _execute_claim(
    store: PostgresRunStore,
    registry: dict[tuple[str, str], Workflow],
    run_id: str,
    token: str,
) -> None:
    scoped = store.for_lease(run_id, token)
    snapshot = (await scoped.get(run_id)).snapshot
    workflow = registry.get((snapshot.workflow_id, snapshot.workflow_version))
    if workflow is None:
        raise RecoveryError("The worker registry does not contain the run's workflow version.")
    async with OrtheonRuntime(scoped, LocalExecutor(), exclusive_store=True) as runtime:
        command = asyncio.create_task(runtime.resume(workflow, run_id=run_id))
        try:
            await asyncio.shield(command)
        except asyncio.CancelledError:
            if command.cancelled():
                return
            scoped.fence()
            command.cancel()
            try:
                await command
            except asyncio.CancelledError, LeaseLostError:
                pass
            raise
        except RunExecutionError, UncertainEffectError, LeaseLostError:
            return
        except RevisionConflict:
            if (await scoped.get(run_id)).snapshot.status is not RunStatus.CANCELLING:
                raise


def _validate_period(seconds: float) -> None:
    if not math.isfinite(seconds) or seconds <= 0:
        raise ValueError("Timing configuration must be positive and finite.")
