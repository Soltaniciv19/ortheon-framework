import asyncio
import os
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from uuid import uuid4

import pytest
import pytest_asyncio

from ortheon import Effect, ExecutionContext, Node, NodeResult, Workflow
from ortheon.core.contracts.run import AttemptStatus, EventKind, RunStatus, StoredRun
from ortheon.core.errors import LeaseLostError, PersistenceError, RevisionConflict, RunNotFound

_POSTGRES = os.environ.get("ORTHEON_TEST_POSTGRES")
_RABBITMQ = os.environ.get("ORTHEON_TEST_RABBITMQ")
_THIS_FILE = Path(__file__).resolve()

if _POSTGRES:
    from psycopg import AsyncConnection, sql
    from psycopg.conninfo import make_conninfo

    from ortheon.features.distributed._connectors.rabbitmq import rabbitmq_broker
    from ortheon.features.execution._connectors.local_executor import LocalExecutor
    from ortheon.features.execution._connectors.postgres_run_store import open_postgres_store
    from ortheon.features.execution.service import OrtheonRuntime
    from ortheon.hosts.worker import DistributedClient, distributed_client, run_relay, run_worker


@pytest_asyncio.fixture
async def postgres() -> AsyncIterator[str]:
    if not _POSTGRES:
        pytest.skip("Set ORTHEON_TEST_POSTGRES to run PostgreSQL integration tests.")
    schema = f"ortheon_test_{uuid4().hex}"
    async with await AsyncConnection.connect(_POSTGRES, autocommit=True) as connection:
        await connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            yield make_conninfo(_POSTGRES, options=f"-c search_path={schema}")
        finally:
            await connection.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
            )


def _workflow(effect: Effect = Effect.PURE, marker: Path | None = None) -> Workflow:
    async def first(value: int, context: ExecutionContext) -> NodeResult[int]:
        return NodeResult(value + 1)

    async def second(value: int, context: ExecutionContext) -> NodeResult[int]:
        if marker is not None:
            await asyncio.to_thread(marker.touch)
            await asyncio.Future()
        return NodeResult(value * 2)

    return Workflow(
        id="recovery",
        input_schema=int,
        entry="first",
        terminals=frozenset({"second"}),
        nodes=(
            Node("first", first, int, int, successors=("second",)),
            Node("second", second, int, int, effect=effect),
        ),
    )


async def _wait_for(client: DistributedClient, run_id: str, status: RunStatus) -> StoredRun:
    async with asyncio.timeout(20):
        while True:
            stored = await client.inspect(run_id)
            if stored.snapshot.status is status:
                return stored
            await asyncio.sleep(0.02)


async def test_postgres_atomic_dispatch_and_lease_takeover(postgres: str) -> None:
    workflow = _workflow()
    identity = uuid4()
    async with (
        distributed_client(postgres) as client,
        open_postgres_store(postgres) as first,
        open_postgres_store(postgres) as second,
        await AsyncConnection.connect(postgres, autocommit=True) as connection,
    ):
        await connection.execute(
            "ALTER TABLE ortheon_events ADD CONSTRAINT reject_ready CHECK (sequence <> 2)"
        )
        with pytest.raises(PersistenceError, match="PostgreSQL operation failed"):
            await client.submit(workflow, input=20, run_id=identity)
        with pytest.raises(RunNotFound):
            await client.inspect(str(identity))
        assert await first.reserve_dispatch(60) is None
        await connection.execute("ALTER TABLE ortheon_events DROP CONSTRAINT reject_ready")

        run_id = await client.submit(workflow, input=20, run_id=identity)
        reservations = await asyncio.gather(first.reserve_dispatch(60), second.reserve_dispatch(60))
        assert reservations.count(run_id) == 1
        assert reservations.count(None) == 1
        claims = await asyncio.gather(first.claim(run_id, 60), second.claim(run_id, 60))
        assert sum(claim is not None for claim in claims) == 1
        old_claim = next(claim for claim in claims if claim is not None)
        await connection.execute(
            "UPDATE ortheon_runs SET lease_until = clock_timestamp() WHERE run_id = %s", (run_id,)
        )
        assert await first.renew(run_id, old_claim[0], 60) is None
        new_claim = await second.claim(run_id, 60)
        assert new_claim is not None and new_claim[0] != old_claim[0]

        async with OrtheonRuntime(
            first.for_lease(run_id, old_claim[0]), LocalExecutor(), exclusive_store=True
        ) as stale:
            with pytest.raises(LeaseLostError):
                await stale.resume(workflow, run_id=run_id)

        async with OrtheonRuntime(
            second.for_lease(run_id, new_claim[0]), LocalExecutor(), exclusive_store=True
        ) as current:
            assert (await current.resume(workflow, run_id=run_id)).output == 42
        committed = await client.inspect(run_id)
        page = await client.read_events(run_id, after=2, limit=2)
        assert page.events == committed.events[2:4]
        assert page.latest == committed.events[-1]
        assert await first.claim(run_id, 60) is None
        assert await first.reserve_dispatch(60) is None


async def test_remote_cancellation_wins_against_a_late_handler_result(postgres: str) -> None:
    started, return_result = asyncio.Event(), asyncio.Event()

    async def wait(value: int, context: ExecutionContext) -> NodeResult[int]:
        started.set()
        await return_result.wait()
        return NodeResult(value)

    workflow = Workflow(
        id="cancellation",
        entry="wait",
        terminals=frozenset({"wait"}),
        input_schema=int,
        nodes=(Node("wait", wait, int, int),),
    )
    async with distributed_client(postgres) as client, open_postgres_store(postgres) as store:
        run_id = await client.submit(workflow, input=42)
        claim = await store.claim(run_id, 60)
        assert claim is not None
        async with OrtheonRuntime(
            store.for_lease(run_id, claim[0]), LocalExecutor(), exclusive_store=True
        ) as runtime:
            command = asyncio.create_task(runtime.resume(workflow, run_id=run_id))
            try:
                async with asyncio.timeout(10):
                    await started.wait()
                assert await client.cancel(run_id)
                assert (await client.inspect(run_id)).snapshot.status is RunStatus.CANCELLING
                return_result.set()
                with pytest.raises(RevisionConflict):
                    await command
            finally:
                if not command.done():
                    command.cancel()
                    await asyncio.gather(command, return_exceptions=True)
        await store.release(run_id, claim[0])
        recovery = await store.claim(run_id, 60)
        assert recovery is not None and recovery[1] is RunStatus.CANCELLING
        async with OrtheonRuntime(
            store.for_lease(run_id, recovery[0]), LocalExecutor(), exclusive_store=True
        ) as runtime:
            with pytest.raises(asyncio.CancelledError):
                await runtime.resume(workflow, run_id=run_id)
        stored = await client.inspect(run_id)
        assert stored.snapshot.status is RunStatus.CANCELLED
        assert stored.snapshot.output_json is None
        assert [attempt.status for attempt in stored.snapshot.attempts] == [AttemptStatus.CANCELLED]


@pytest.mark.parametrize("effect", [Effect.PURE, Effect.EXTERNAL])
async def test_killed_rabbitmq_worker_recovers_from_postgres(
    postgres: str, tmp_path: Path, effect: Effect
) -> None:
    if not _RABBITMQ:
        pytest.skip("Set ORTHEON_TEST_RABBITMQ to run RabbitMQ integration tests.")
    queue = f"ortheon-test-{uuid4()}"
    marker = tmp_path / "active"
    workflow = _workflow(effect)
    relay = asyncio.create_task(
        run_relay(postgres, _RABBITMQ, queue=queue, retry_seconds=0.1, poll_seconds=0.02)
    )
    try:
        async with distributed_client(postgres) as client:
            run_id = await client.submit(workflow, input=20)
            child = await asyncio.create_subprocess_exec(
                sys.executable,
                str(_THIS_FILE),
                str(marker),
                effect.value,
                queue,
                env={**os.environ, "ORTHEON_TEST_POSTGRES": postgres},
            )
            try:
                async with asyncio.timeout(15):
                    while not await asyncio.to_thread(marker.exists):
                        assert child.returncode is None
                        await asyncio.sleep(0.02)
                before = await client.inspect(run_id)
                assert before.snapshot.attempts[0].status is AttemptStatus.SUCCEEDED
                assert before.snapshot.attempts[1].status is AttemptStatus.RUNNING
            finally:
                if child.returncode is None:
                    child.kill()
                await child.wait()

            worker = asyncio.create_task(
                run_worker(postgres, _RABBITMQ, (workflow,), queue=queue, lease_seconds=1)
            )
            try:
                expected = RunStatus.COMPLETED if effect is Effect.PURE else RunStatus.PAUSED
                after = await _wait_for(client, run_id, expected)
                assert after.snapshot.attempts[0] == before.snapshot.attempts[0]
                assert (
                    sum(
                        event.kind is EventKind.NODE_COMPLETED and event.node_id == "first"
                        for event in after.events
                    )
                    == 1
                )
                if effect is Effect.PURE:
                    assert after.snapshot.output_json == b"42"
                    assert [attempt.status for attempt in after.snapshot.attempts] == [
                        AttemptStatus.SUCCEEDED,
                        AttemptStatus.INTERRUPTED,
                        AttemptStatus.SUCCEEDED,
                    ]
                else:
                    assert [attempt.status for attempt in after.snapshot.attempts] == [
                        AttemptStatus.SUCCEEDED,
                        AttemptStatus.UNCERTAIN,
                    ]

                # A duplicate and then a fresh run share one serial consumer.
                async with rabbitmq_broker(_RABBITMQ, queue) as broker:
                    await broker.publish(run_id)
                fresh_id = await client.submit(workflow, input=2)
                await _wait_for(client, fresh_id, RunStatus.COMPLETED)
                assert await client.inspect(run_id) == after
            finally:
                worker.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await worker
    finally:
        relay.cancel()
        with pytest.raises(asyncio.CancelledError):
            await relay
        async with rabbitmq_broker(_RABBITMQ, queue) as broker:
            channel = broker.queue.channel
            await channel.queue_delete(queue, if_unused=False, if_empty=False)
            await channel.queue_delete(f"{queue}.dead", if_unused=False, if_empty=False)


if __name__ == "__main__":
    assert _POSTGRES and _RABBITMQ
    marker_arg, effect_arg, queue_arg = sys.argv[1:]
    asyncio.run(
        run_worker(
            _POSTGRES,
            _RABBITMQ,
            (_workflow(Effect(effect_arg), Path(marker_arg)),),
            queue=queue_arg,
            lease_seconds=1,
        )
    )
