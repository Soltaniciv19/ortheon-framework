import asyncio
import sqlite3
import subprocess
import sys
from collections.abc import Callable
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from threading import Event

import pytest

from ortheon import (
    AttemptStatus,
    Effect,
    EventKind,
    ExecutionContext,
    FailureCode,
    Node,
    NodeResult,
    NodeStatus,
    PersistenceError,
    RecoveryError,
    RevisionConflict,
    RunExecutionError,
    RunStatus,
    StoreOwnershipError,
    UncertainEffectError,
    Workflow,
    local_runtime,
    sqlite_runtime,
)
from ortheon.core.contracts.run import EventDraft, NodeRecord, StoredRun, WorkflowRun
from ortheon.features.execution._connectors.sqlite_run_store import open_sqlite_store


def workflow(
    calls: list[str],
    *,
    effect: Effect = Effect.PURE,
    postconditions: tuple[Callable[[int], bool], ...] = (),
) -> Workflow:
    async def first(value: int, context: ExecutionContext) -> NodeResult[int]:
        calls.append("first")
        return NodeResult(value + 1, {"first": "✓"})

    async def second(value: int, context: ExecutionContext) -> NodeResult[int]:
        calls.append("second")
        assert context.state == {"first": "✓"}
        return NodeResult(value * 2)

    return Workflow(
        "durable",
        (
            Node("first", first, int, int, successors=("second",), state_keys=frozenset({"first"})),
            Node("second", second, int, int, effect=effect, postconditions=postconditions),
        ),
        "first",
        frozenset({"second"}),
        int,
    )


async def child(script: str, path: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    return await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-c", script, str(path), *arguments],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )


_INTERRUPT = """
import asyncio
import os
import sys
from ortheon import Effect, Node, NodeResult, Workflow, sqlite_runtime

async def main():
    database, mode, effect = sys.argv[1:]
    entered = asyncio.Event()

    async def first(value, context):
        return NodeResult(value + 1, {"first": "✓"})

    async def second(value, context):
        if mode == "crash":
            os._exit(73)
        entered.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            os._exit(74)

    workflow = Workflow(
        "durable",
        (
            Node("first", first, int, int, successors=("second",), state_keys={"first"}),
            Node("second", second, int, int, effect=Effect(effect)),
        ),
        "first",
        frozenset({"second"}),
        int,
    )
    async with sqlite_runtime(database) as runtime:
        if mode == "crash":
            await runtime.run(workflow, input=20, run_id="run")
        else:
            task = asyncio.create_task(runtime.run(workflow, input=20, run_id="run"))
            await entered.wait()
            await runtime.cancel("run")
            await task

asyncio.run(main())
"""


@pytest.mark.parametrize("effect", [Effect.PURE, Effect.EXTERNAL])
async def test_process_exit_replays_only_a_pure_interrupted_attempt(
    tmp_path: Path, effect: Effect
) -> None:
    database = tmp_path / "runs.db"
    process = await child(_INTERRUPT, database, "crash", effect.value)
    assert process.returncode == 73, process.stderr

    calls: list[str] = []
    definition = workflow(calls, effect=effect)
    async with sqlite_runtime(database) as runtime:
        original = await runtime.inspect("run")
        assert original.snapshot.nodes[0].status is NodeStatus.COMPLETED
        assert original.snapshot.attempts[-1].status is AttemptStatus.RUNNING
        if effect is Effect.EXTERNAL:
            with pytest.raises(UncertainEffectError):
                await runtime.resume(definition, run_id="run")
            paused = await runtime.inspect("run")
            assert paused.snapshot.status is RunStatus.PAUSED
            assert paused.snapshot.nodes[-1].status is NodeStatus.SUSPENDED
            assert paused.snapshot.attempts[-1].status is AttemptStatus.UNCERTAIN
            assert (
                paused.snapshot.attempts[-1].attempt_id == original.snapshot.attempts[-1].attempt_id
            )
            assert [event.kind for event in paused.events[-2:]] == [
                EventKind.NODE_SUSPENDED,
                EventKind.RUN_PAUSED,
            ]
            with pytest.raises(UncertainEffectError):
                await runtime.resume(definition, run_id="run")
            assert not await runtime.cancel("run")
            assert await runtime.inspect("run") == paused
            assert calls == []
        else:
            result = await runtime.resume(definition, run_id="run")
            assert result.output == 42
            assert calls == ["second"]
            first, interrupted, replay = result.run.attempts
            assert first == original.snapshot.attempts[0]
            assert interrupted == replace(
                original.snapshot.attempts[-1], status=AttemptStatus.INTERRUPTED
            )
            assert (replay.number, replay.input_json, replay.status) == (
                2,
                b"21",
                AttemptStatus.SUCCEEDED,
            )
            assert replay.attempt_id != interrupted.attempt_id
            event = result.events[len(original.events)]
            assert (event.kind, event.attempt_id) == (
                EventKind.NODE_INTERRUPTED,
                interrupted.attempt_id,
            )


async def test_recovery_finalizes_committed_cancellation_without_dispatch(tmp_path: Path) -> None:
    database = tmp_path / "runs.db"
    process = await child(_INTERRUPT, database, "cancel", Effect.EXTERNAL.value)
    assert process.returncode == 74, process.stderr
    calls: list[str] = []
    async with sqlite_runtime(database) as runtime:
        before = await runtime.inspect("run")
        assert before.snapshot.status is RunStatus.CANCELLING
        with pytest.raises(asyncio.CancelledError):
            await runtime.resume(workflow(calls, effect=Effect.EXTERNAL), run_id="run")
        after = await runtime.inspect("run")
        assert after.snapshot.status is RunStatus.CANCELLED
        assert after.snapshot.cancel_requested
        assert after.snapshot.attempts[-1].status is AttemptStatus.CANCELLED
        assert after.events[: len(before.events)] == before.events
        assert after.events[-1].kind is EventKind.RUN_CANCELLED
        assert calls == []


@pytest.mark.parametrize(
    ("sequence", "revision", "cursor_status", "expected_calls", "reject_candidate"),
    [
        (3, 0, NodeStatus.READY, ["first", "second"], False),
        (8, 4, NodeStatus.READY, ["second"], False),
        (11, 6, NodeStatus.VALIDATING, [], False),
        (11, 6, NodeStatus.VALIDATING, [], True),
    ],
)
async def test_transaction_rollback_and_recovery_from_last_checkpoint(
    tmp_path: Path,
    sequence: int,
    revision: int,
    cursor_status: NodeStatus,
    expected_calls: list[str],
    reject_candidate: bool,
) -> None:
    database = tmp_path / "runs.db"
    async with sqlite_runtime(database):
        pass
    with closing(sqlite3.connect(database, autocommit=True)) as connection:
        connection.execute(f"""
            CREATE TRIGGER reject_event BEFORE INSERT ON run_events
            WHEN NEW.sequence = {sequence}
            BEGIN SELECT RAISE(ABORT, 'injected event failure'); END
            """)
    calls: list[str] = []
    # A failed gate uses the same final sequence as successful terminal completion.
    effect = Effect.EXTERNAL if cursor_status is NodeStatus.VALIDATING else Effect.PURE
    definition = workflow(calls, effect=effect, postconditions=(lambda _: not reject_candidate,))
    async with sqlite_runtime(database) as runtime:
        with pytest.raises(PersistenceError, match="SQLite operation failed"):
            await runtime.run(definition, input=20, run_id="run")
        checkpoint = await runtime.inspect("run")
        assert checkpoint.snapshot.revision == revision
        assert checkpoint.checkpoint.snapshot == checkpoint.snapshot
        assert checkpoint.checkpoint.last_event_sequence == len(checkpoint.events)
        assert checkpoint.events[-1].sequence == {3: 2, 8: 7, 11: 9}[sequence]
        assert checkpoint.snapshot.output_json is None
        assert (
            next(
                node.status
                for node in checkpoint.snapshot.nodes
                if node.node_id == checkpoint.snapshot.cursor
            )
            is cursor_status
        )

    with closing(sqlite3.connect(database, autocommit=True)) as connection:
        connection.execute("DROP TRIGGER reject_event")

    calls.clear()
    async with sqlite_runtime(database) as runtime:
        assert await runtime.inspect("run") == checkpoint
        with pytest.raises(RecoveryError, match="version"):
            await runtime.resume(replace(definition, version="2"), run_id="run")
        with pytest.raises(RecoveryError, match="fingerprint"):
            await runtime.resume(workflow(calls, effect=effect), run_id="run")
        assert await runtime.inspect("run") == checkpoint
        if reject_candidate:
            with pytest.raises(RunExecutionError) as failed:
                await runtime.resume(definition, run_id="run")
            assert failed.value.code == FailureCode.POSTCONDITION
        else:
            result = await runtime.resume(definition, run_id="run")
            assert result.output == 42
        assert calls == expected_calls
        committed = await runtime.inspect("run")
        assert committed.events[: len(checkpoint.events)] == checkpoint.events
        assert committed.snapshot.status is (
            RunStatus.FAILED if reject_candidate else RunStatus.COMPLETED
        )
        assert committed.snapshot.attempts[-1].status is (
            AttemptStatus.FAILED if reject_candidate else AttemptStatus.SUCCEEDED
        )
        if cursor_status is NodeStatus.VALIDATING:
            assert committed.snapshot.attempts[-1].attempt_id == (
                checkpoint.snapshot.attempts[-1].attempt_id
            )
        with pytest.raises(RecoveryError, match="cannot be resumed"):
            await runtime.resume(definition, run_id="run")
    async with sqlite_runtime(database) as runtime:
        assert await runtime.inspect("run") == committed


async def test_concurrent_resume_and_run_cannot_replace_active_driver(tmp_path: Path) -> None:
    entered = asyncio.Event()
    finish = asyncio.Event()

    async def handler(value: int, context: ExecutionContext) -> NodeResult[int]:
        entered.set()
        await finish.wait()
        return NodeResult(value)

    definition = Workflow(
        "active", (Node("node", handler, int, int),), "node", frozenset({"node"}), int
    )
    async with sqlite_runtime(tmp_path / "runs.db") as runtime:
        task = asyncio.create_task(runtime.run(definition, input=20, run_id="run"))
        await entered.wait()
        with pytest.raises(RevisionConflict, match="already active"):
            await runtime.resume(definition, run_id="run")
        with pytest.raises(RevisionConflict, match="already active"):
            await runtime.run(definition, input=20, run_id="run")
        finish.set()
        assert (await task).output == 20


async def test_memory_runtime_rejects_resume() -> None:
    async with local_runtime() as runtime:
        with pytest.raises(RecoveryError, match="sqlite_runtime"):
            await runtime.resume(workflow([]), run_id="run")


async def test_database_ownership_is_exclusive_across_connections_and_processes(
    tmp_path: Path,
) -> None:
    database = tmp_path / "runs.db"
    async with sqlite_runtime(database):
        pass
    async with sqlite_runtime(database):
        with pytest.raises(StoreOwnershipError):
            async with sqlite_runtime(database):
                pytest.fail("Another runtime acquired the same database")
        script = """
import asyncio
import sys
from ortheon import StoreOwnershipError, sqlite_runtime

async def main():
    try:
        async with sqlite_runtime(sys.argv[1]):
            raise SystemExit(1)
    except StoreOwnershipError:
        pass

asyncio.run(main())
"""
        process = await child(script, database)
        assert process.returncode == 0, process.stderr
    async with sqlite_runtime(database):
        pass


async def test_cancelling_store_open_releases_database_ownership(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    database = tmp_path / "runs.db"
    opening = asyncio.Event()
    finish_open = Event()
    loop = asyncio.get_running_loop()
    connect = sqlite3.connect

    def delayed_connect(
        path: Path, *, timeout: float, autocommit: bool, check_same_thread: bool
    ) -> sqlite3.Connection:
        loop.call_soon_threadsafe(opening.set)
        if not finish_open.wait(timeout=10):
            raise TimeoutError("Test did not release the SQLite connection")
        return connect(
            path, timeout=timeout, autocommit=autocommit, check_same_thread=check_same_thread
        )

    async def open_runtime() -> None:
        async with sqlite_runtime(database):
            pytest.fail("Cancelled startup entered the context")

    with monkeypatch.context() as patches:
        patches.setattr(sqlite3, "connect", delayed_connect)
        task = asyncio.create_task(open_runtime())
        await opening.wait()
        task.cancel()
        finish_open.set()
        with pytest.raises(asyncio.CancelledError):
            await task
    async with sqlite_runtime(database):
        pass


async def test_sqlite_competing_commits_publish_one_revision(tmp_path: Path) -> None:
    async with open_sqlite_store(tmp_path / "runs.db") as store:
        initial = WorkflowRun(
            "run",
            "workflow",
            "1",
            "fingerprint",
            RunStatus.CREATED,
            0,
            b"null",
            b"{}",
            (NodeRecord("node", NodeStatus.READY),),
            cursor="node",
        )
        await store.commit(
            initial,
            expected_revision=None,
            events=(EventDraft(EventKind.RUN_CREATED), EventDraft(EventKind.NODE_READY, "node")),
        )
        update = replace(initial, status=RunStatus.RUNNING, revision=1)
        results = await asyncio.gather(
            *(
                store.commit(
                    update, expected_revision=0, events=(EventDraft(EventKind.RUN_STARTED),)
                )
                for _ in range(2)
            ),
            return_exceptions=True,
        )
        committed = await store.get("run")
        assert sum(isinstance(result, RevisionConflict) for result in results) == 1
        assert [result for result in results if isinstance(result, StoredRun)] == [committed]
        assert committed.checkpoint.last_event_sequence == 3


@pytest.mark.parametrize("foreign", [False, True])
async def test_database_format_is_rejected_without_migration(tmp_path: Path, foreign: bool) -> None:
    database = tmp_path / "runs.db"
    if not foreign:
        async with sqlite_runtime(database):
            pass
    with closing(sqlite3.connect(database, autocommit=True)) as connection:
        if foreign:
            connection.execute("CREATE TABLE unrelated (value TEXT)")
        else:
            connection.execute("PRAGMA user_version = 999")
    before = database.read_bytes()
    with pytest.raises(PersistenceError, match="format or nonempty foreign"):
        async with sqlite_runtime(database):
            pytest.fail("An incompatible database was opened")
    assert database.read_bytes() == before
