import asyncio
import sqlite3
from collections.abc import Callable
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from typing import cast

import pytest
from pydantic import BaseModel

from ortheon import (
    Agent,
    AgentLimits,
    AttemptStatus,
    ContextPolicy,
    Effect,
    EventKind,
    EvidenceKind,
    ExecutionContext,
    FailureCode,
    FinalAnswer,
    GraphValidationError,
    Loop,
    ModelRequest,
    ModelResponse,
    Node,
    NodeResult,
    NodeStatus,
    ParallelGroup,
    PersistenceError,
    RunExecutionError,
    RunLimits,
    RunStatus,
    Tool,
    ToolCall,
    ToolInvocation,
    UncertainEffectError,
    Workflow,
    compile_workflow,
    local_runtime,
    sqlite_runtime,
)
from ortheon.core.contracts.run import EventDraft, StoredRun, WorkflowRun
from ortheon.core.contracts.values import JsonValue
from ortheon.features.execution._connectors.memory_run_store import InMemoryRunStore


async def echo(value: str, context: ExecutionContext) -> NodeResult[str]:
    return NodeResult(value)


def concatenate(outputs: tuple[object, ...]) -> str:
    return "".join(cast(tuple[str, ...], outputs))


def parallel_workflow(
    left: Node[str, str], right: Node[str, str], join: Node[str, str] | None = None
) -> Workflow:
    return Workflow(
        "parallel",
        (
            Node("fork", echo, str, str, successors=("left", "right")),
            left,
            right,
            join if join is not None else Node("join", echo, str, str),
        ),
        "fork",
        frozenset({"join"}),
        str,
        parallel_groups=(ParallelGroup("fork", ("left", "right"), "join", concatenate),),
    )


def loop_workflow(exit_at: int) -> Workflow:
    async def increment(value: int, context: ExecutionContext) -> NodeResult[int]:
        return NodeResult(value + 1, {"count": value + 1})

    async def inspect(value: int, context: ExecutionContext) -> NodeResult[int]:
        assert context.state["count"] == value
        return NodeResult(value)

    return Workflow(
        "loop",
        (
            Node(
                "entry",
                increment,
                int,
                int,
                successors=("repeat",),
                state_keys=frozenset({"count"}),
            ),
            Node(
                "repeat",
                inspect,
                int,
                int,
                successors=("entry", "done"),
                router=lambda count: "done" if count >= exit_at else "entry",
            ),
            Node("done", inspect, int, int),
        ),
        "entry",
        frozenset({"done"}),
        int,
        loops=(Loop("entry", "repeat", 3),),
    )


async def test_loop_records_distinct_invocations_and_skips_unused_iterations() -> None:
    workflow = loop_workflow(2)
    async with local_runtime() as runtime:
        result = await runtime.run(workflow, input=0)
    assert result.output == 2
    assert [(a.node_id, a.number) for a in result.run.attempts] == [
        ("entry", 1),
        ("repeat", 1),
        ("entry#2", 1),
        ("repeat#2", 1),
        ("done", 1),
    ]
    assert {node.node_id for node in result.run.nodes if node.status is NodeStatus.SKIPPED} == {
        "entry#3",
        "repeat#3",
    }
    assert (
        compile_workflow(workflow).fingerprint
        != compile_workflow(replace(workflow, loops=(Loop("entry", "repeat", 4),))).fingerprint
    )


async def test_repeating_at_loop_limit_fails_without_another_dispatch() -> None:
    async with local_runtime() as runtime:
        with pytest.raises(RunExecutionError) as raised:
            await runtime.run(loop_workflow(4), input=0, run_id="limited")
        stored = await runtime.inspect("limited")
    assert (raised.value.node_id, raised.value.code) == ("repeat#3", FailureCode.LOOP_LIMIT)
    assert stored.snapshot.state_json == b'{"count":3}'
    assert len(stored.snapshot.attempts) == 6
    assert stored.snapshot.attempts[-1].status is AttemptStatus.FAILED
    assert stored.snapshot.output_json is None


def test_compile_rejects_an_undeclared_cycle_and_join_bypass() -> None:
    with pytest.raises(GraphValidationError, match="cycles"):
        compile_workflow(replace(loop_workflow(2), loops=()))
    workflow = parallel_workflow(
        Node("left", echo, str, str, successors=("join",)),
        Node("right", echo, str, str, successors=("join",)),
    )
    bypass = Node("bypass", echo, str, str, successors=("join",))
    with pytest.raises(GraphValidationError, match="only its fork and join"):
        compile_workflow(replace(workflow, nodes=(bypass, *workflow.nodes)))


class RightCompletionStore(InMemoryRunStore):
    def __init__(self) -> None:
        super().__init__()
        self.right_completed = asyncio.Event()

    async def commit(
        self, run: WorkflowRun, *, expected_revision: int | None, events: tuple[EventDraft, ...]
    ) -> StoredRun:
        stored = await super().commit(run, expected_revision=expected_revision, events=events)
        if any(
            event.kind is EventKind.NODE_COMPLETED and event.node_id == "right" for event in events
        ):
            self.right_completed.set()
        return stored


async def test_join_reduces_committed_results_in_declaration_order() -> None:
    store = RightCompletionStore()
    left_started = asyncio.Event()
    async with local_runtime(store=store) as runtime:

        async def left(value: str, context: ExecutionContext) -> NodeResult[str]:
            assert context.state == {}
            left_started.set()
            await store.right_completed.wait()
            stored = await runtime.inspect(context.run_id)
            assert stored.snapshot.state_json == b"{}"
            assert stored.snapshot.cursor == "join"
            return NodeResult(value + "L", {"shared": "L", "left": True})

        async def right(value: str, context: ExecutionContext) -> NodeResult[str]:
            await left_started.wait()
            assert context.state == {}
            return NodeResult(value + "R", {"shared": "R"})

        async def join(value: str, context: ExecutionContext) -> NodeResult[str]:
            assert context.state == {"left": True, "shared": "LR"}
            assert (await runtime.inspect(context.run_id)).snapshot.state_json == b"{}"
            return NodeResult(value)

        def merge(values: tuple[JsonValue, ...]) -> JsonValue:
            return "".join(cast(tuple[str, ...], values))

        workflow = parallel_workflow(
            Node(
                "left",
                left,
                str,
                str,
                successors=("join",),
                state_keys=frozenset({"shared", "left"}),
            ),
            Node("right", right, str, str, successors=("join",), state_keys=frozenset({"shared"})),
            Node("join", join, str, str),
        )
        group = replace(workflow.parallel_groups[0], state_reducers={"shared": merge})
        async with asyncio.timeout(5):
            result = await runtime.run(replace(workflow, parallel_groups=(group,)), input="")
    assert result.output == "LR"
    assert result.run.state_json == b'{"left":true,"shared":"LR"}'
    assert [event.node_id for event in result.events if event.kind is EventKind.NODE_COMPLETED] == [
        "fork",
        "right",
        "left",
        "join",
    ]
    assert [event.sequence for event in result.events] == list(range(1, len(result.events) + 1))


@pytest.mark.parametrize("reducer", [concatenate, lambda outputs: 42])
async def test_join_conflict_or_invalid_input_fails_without_publishing_branch_state(
    reducer: Callable[[tuple[object, ...]], object],
) -> None:
    async def write(value: str, context: ExecutionContext) -> NodeResult[str]:
        return NodeResult(value, {"shared": value})

    async def join(value: str, context: ExecutionContext) -> NodeResult[str]:
        pytest.fail("An invalid join must fail before dispatch.")

    workflow = parallel_workflow(
        Node("left", write, str, str, successors=("join",), state_keys=frozenset({"shared"})),
        Node(
            "right",
            write if reducer is concatenate else echo,
            str,
            str,
            successors=("join",),
            state_keys=frozenset({"shared"}),
        ),
        Node("join", join, str, str),
    )
    group = replace(workflow.parallel_groups[0], reduce_outputs=reducer)
    async with local_runtime() as runtime:
        with pytest.raises(RunExecutionError) as raised:
            await runtime.run(replace(workflow, parallel_groups=(group,)), input="x", run_id="bad")
        stored = await runtime.inspect("bad")
    assert (raised.value.node_id, raised.value.code) == ("join", FailureCode.JOIN_REDUCTION)
    assert stored.snapshot.state_json == b"{}"
    assert [attempt.status for attempt in stored.snapshot.attempts] == [
        AttemptStatus.SUCCEEDED,
        AttemptStatus.SUCCEEDED,
        AttemptStatus.SUCCEEDED,
        AttemptStatus.FAILED,
    ]


async def test_attempt_budget_and_concurrency_apply_before_dispatch() -> None:
    calls: list[str] = []

    async def branch(value: str, context: ExecutionContext) -> NodeResult[str]:
        calls.append(context.node_id)
        return NodeResult(value)

    workflow = parallel_workflow(
        Node("left", branch, str, str, successors=("join",)),
        Node("right", branch, str, str, successors=("join",)),
    )
    async with local_runtime() as runtime:
        with pytest.raises(RunExecutionError) as raised:
            await runtime.run(replace(workflow, limits=RunLimits(2, 1)), input="x", run_id="budget")
        stored = await runtime.inspect("budget")
        result = await runtime.run(replace(workflow, limits=RunLimits(4, 1)), input="x")
    assert (raised.value.node_id, raised.value.code) == ("right", FailureCode.RUN_BUDGET)
    assert [attempt.node_id for attempt in stored.snapshot.attempts] == ["fork", "left"]
    assert stored.snapshot.state_json == b"{}"
    assert calls == ["left", "left", "right"]
    assert result.output == "xx"
    events = [(event.kind, event.node_id) for event in result.events]
    assert events.index((EventKind.NODE_COMPLETED, "left")) < events.index(
        (EventKind.NODE_STARTED, "right")
    )


@pytest.mark.parametrize("mode", ["caller", "self", "failure"])
async def test_parallel_cancellation_and_failure_join_sibling_cleanup(mode: str) -> None:
    started, stop = asyncio.Event(), asyncio.Event()
    cleanup: list[RunStatus] = []
    async with local_runtime() as runtime:

        async def left(value: str, context: ExecutionContext) -> NodeResult[str]:
            await started.wait()
            await stop.wait()
            if mode == "self":
                raise asyncio.CancelledError
            raise RuntimeError("handler failed")

        async def right(value: str, context: ExecutionContext) -> NodeResult[str]:
            started.set()
            try:
                await asyncio.Future[None]()
            except asyncio.CancelledError:
                cleanup.append((await runtime.inspect(context.run_id)).snapshot.status)
            return NodeResult(value)

        workflow = parallel_workflow(
            Node("left", left, str, str, successors=("join",)),
            Node("right", right, str, str, successors=("join",)),
        )
        async with asyncio.timeout(5):
            task = asyncio.create_task(runtime.run(workflow, input="x", run_id="stopping"))
            await started.wait()
            if mode == "caller":
                task.cancel()
            else:
                stop.set()
            error = RunExecutionError if mode == "failure" else asyncio.CancelledError
            with pytest.raises(error):
                await task
        stored = await runtime.inspect("stopping")
    assert cleanup == [RunStatus.RUNNING if mode == "failure" else RunStatus.CANCELLING]
    assert stored.snapshot.status is (
        RunStatus.FAILED if mode == "failure" else RunStatus.CANCELLED
    )
    assert stored.snapshot.attempts[-1].status is AttemptStatus.CANCELLED
    assert not stored.snapshot.parallel_branches
    assert not any(
        event.node_id == "join" and event.kind is EventKind.NODE_STARTED for event in stored.events
    )


@pytest.mark.parametrize(
    ("effect", "limits"),
    [(Effect.PURE, None), (Effect.PURE, RunLimits(3)), (Effect.EXTERNAL, None)],
)
async def test_sqlite_parallel_rollback_and_recovery(
    tmp_path: Path, effect: Effect, limits: RunLimits | None
) -> None:
    database = tmp_path / "parallel.db"
    async with sqlite_runtime(database):
        pass
    with closing(sqlite3.connect(database, autocommit=True)) as connection:
        connection.execute("""
            CREATE TRIGGER reject_right_completion BEFORE INSERT ON run_events
            WHEN json_extract(NEW.event, '$.node_id') = 'right'
                 AND json_extract(NEW.event, '$.kind') = 'node_completed'
            BEGIN SELECT RAISE(ABORT, 'injected failure'); END
            """)
    left_started = asyncio.Event()
    calls: list[str] = []
    block_left = True

    async def left(value: str, context: ExecutionContext) -> NodeResult[str]:
        calls.append("left")
        left_started.set()
        if block_left:
            await asyncio.Future[None]()
        return NodeResult("L")

    async def right(value: str, context: ExecutionContext) -> NodeResult[str]:
        calls.append("right")
        await left_started.wait()
        return NodeResult("R")

    workflow = parallel_workflow(
        Node("left", left, str, str, successors=("join",), effect=effect),
        Node("right", right, str, str, successors=("join",)),
    )
    workflow = replace(workflow, limits=limits)
    async with asyncio.timeout(5), sqlite_runtime(database) as runtime:
        with pytest.raises(PersistenceError, match="SQLite operation failed"):
            await runtime.run(workflow, input="", run_id="durable")
        checkpoint = await runtime.inspect("durable")
        assert checkpoint.snapshot.parallel_branches == ("left", "right")
        assert [attempt.status for attempt in checkpoint.snapshot.attempts] == [
            AttemptStatus.SUCCEEDED,
            AttemptStatus.RUNNING,
            AttemptStatus.VALIDATING,
        ]
        assert checkpoint.events[-1].kind is EventKind.NODE_VALIDATING

    with closing(sqlite3.connect(database, autocommit=True)) as connection:
        connection.execute("DROP TRIGGER reject_right_completion")

    calls.clear()
    block_left = False
    async with asyncio.timeout(5), sqlite_runtime(database) as runtime:
        assert await runtime.inspect("durable") == checkpoint
        if effect is Effect.EXTERNAL:
            with pytest.raises(UncertainEffectError):
                await runtime.resume(workflow, run_id="durable")
            paused = await runtime.inspect("durable")
            assert paused.snapshot.status is RunStatus.PAUSED
            assert paused.snapshot.attempts[1].status is AttemptStatus.UNCERTAIN
            assert paused.snapshot.attempts[2] == checkpoint.snapshot.attempts[2]
            assert calls == []
        elif limits is not None:
            with pytest.raises(RunExecutionError) as raised:
                await runtime.resume(workflow, run_id="durable")
            assert raised.value.code == FailureCode.RUN_BUDGET
            after = await runtime.inspect("durable")
            assert after.snapshot.attempts[1].status is AttemptStatus.INTERRUPTED
            assert after.snapshot.attempts[2].status is AttemptStatus.SUCCEEDED
            assert len(after.snapshot.attempts) == 3
            assert calls == []
        else:
            result = await runtime.resume(workflow, run_id="durable")
            assert result.output == "LR"
            assert calls == ["left"]
            assert result.run.attempts[0] == checkpoint.snapshot.attempts[0]
            assert result.run.attempts[1].status is AttemptStatus.INTERRUPTED
            assert result.run.attempts[2].attempt_id == checkpoint.snapshot.attempts[2].attempt_id
            assert result.run.attempts[2].status is AttemptStatus.SUCCEEDED
            assert (result.run.attempts[3].node_id, result.run.attempts[3].number) == ("left", 2)


class ToolArguments(BaseModel):
    pass


async def test_subagents_keep_separate_context_and_evidence_under_one_trace() -> None:
    both_entered = asyncio.Event()
    entered: set[str] = set()

    class Provider:
        def __init__(self, name: str) -> None:
            self.name = name

        async def complete(self, request: ModelRequest) -> ModelResponse:
            assert request.instructions == self.name
            assert [tool.name for tool in request.tools] == [self.name]
            if not request.history:
                entered.add(self.name)
                if len(entered) == 2:
                    both_entered.set()
                await both_entered.wait()
                return ToolCall(call_id="same", name=self.name, arguments={})
            assert [exchange.result for exchange in request.history] == [self.name]
            return FinalAnswer(text=self.name)

    async def report(arguments: ToolArguments, invocation: ToolInvocation) -> str:
        return invocation.tool_name

    def agent(name: str) -> Node[str, str]:
        return Agent(
            provider=Provider(name),
            limits=AgentLimits(model_turns=2, tool_calls=1, timeout=5, max_payload_bytes=4096),
            context=ContextPolicy(max_request_bytes=8192, recent_exchanges=1),
            instructions=name,
            tools=(Tool(name, "Return the assigned label.", ToolArguments, str, report),),
            authorize=lambda invocation, arguments: invocation.tool_name == name,
        ).node(name, successors=("join",))

    async with local_runtime() as runtime:
        result = await runtime.run(parallel_workflow(agent("left"), agent("right")), input="start")
    assert result.output == "leftright"
    assert {event.run_id for event in result.events} == {result.run_id}
    attempts = {attempt.node_id: attempt for attempt in result.run.attempts}
    for name in ("left", "right"):
        attempt = attempts[name]
        assert [record.kind for record in attempt.evidence] == [
            EvidenceKind.MODEL_RESPONSE,
            EvidenceKind.TOOL_INTENT,
            EvidenceKind.TOOL_SUCCEEDED,
            EvidenceKind.MODEL_RESPONSE,
        ]
        assert attempt.evidence[2].call_id == "same"
        assert attempt.evidence[2].payload_json == f'"{name}"'.encode()
        [receipt] = [
            event
            for event in result.events
            if event.node_id == name and event.kind is EventKind.TOOL_SUCCEEDED
        ]
        assert receipt.attempt_id == attempt.attempt_id


async def test_parallel_group_inside_loop_uses_distinct_joins_and_branch_attempts() -> None:
    workflow = parallel_workflow(
        Node("left", echo, str, str, successors=("join",)),
        Node("right", echo, str, str, successors=("join",)),
        Node(
            "join",
            echo,
            str,
            str,
            successors=("fork", "done"),
            router=lambda value: "done" if len(value) == 4 else "fork",
        ),
    )
    workflow = replace(
        workflow,
        nodes=(*workflow.nodes, Node("done", echo, str, str)),
        terminals=frozenset({"done"}),
        loops=(Loop("fork", "join", 2),),
    )
    async with local_runtime() as runtime:
        result = await runtime.run(workflow, input="x")
    assert result.output == "xxxx"
    assert [attempt.node_id for attempt in result.run.attempts] == [
        "fork",
        "left",
        "right",
        "join",
        "fork#2",
        "left#2",
        "right#2",
        "join#2",
        "done",
    ]


async def test_join_release_rolls_back_atomically_and_resumes_from_candidates(
    tmp_path: Path,
) -> None:
    database = tmp_path / "join.db"
    async with sqlite_runtime(database):
        pass
    with closing(sqlite3.connect(database, autocommit=True)) as connection:
        connection.execute("""
            CREATE TRIGGER reject_join_ready BEFORE INSERT ON run_events
            WHEN json_extract(NEW.event, '$.node_id') = 'join'
                 AND json_extract(NEW.event, '$.kind') = 'node_ready'
            BEGIN SELECT RAISE(ABORT, 'injected failure'); END
            """)
    calls: list[str] = []

    async def branch(value: str, context: ExecutionContext) -> NodeResult[str]:
        calls.append(context.node_id)
        return NodeResult(value)

    workflow = replace(
        parallel_workflow(
            Node("left", branch, str, str, successors=("join",)),
            Node("right", branch, str, str, successors=("join",)),
        ),
        limits=RunLimits(4),
    )
    async with sqlite_runtime(database) as runtime:
        with pytest.raises(PersistenceError):
            await runtime.run(workflow, input="x", run_id="join-rollback")
        before = await runtime.inspect("join-rollback")
    assert before.snapshot.parallel_branches == ("left", "right")
    assert {attempt.status for attempt in before.snapshot.attempts[1:]} == {
        AttemptStatus.SUCCEEDED,
        AttemptStatus.VALIDATING,
    }
    assert before.snapshot.nodes[-1].status is NodeStatus.PENDING
    assert not any(event.node_id == "join" for event in before.events)

    with closing(sqlite3.connect(database, autocommit=True)) as connection:
        connection.execute("DROP TRIGGER reject_join_ready")
    async with sqlite_runtime(database) as runtime:
        result = await runtime.resume(workflow, run_id="join-rollback")
    assert result.output == "xx"
    assert calls == ["left", "right"]
    assert result.events[: len(before.events)] == before.events
    assert len(result.run.attempts) == 4


async def test_legacy_sequential_checkpoint_loads_without_parallel_field(tmp_path: Path) -> None:
    database = tmp_path / "legacy.db"
    workflow = Workflow("legacy", (Node("echo", echo, str, str),), "echo", frozenset({"echo"}), str)
    async with sqlite_runtime(database) as runtime:
        created = await runtime.submit(workflow, input="old", run_id="legacy")
    with closing(sqlite3.connect(database, autocommit=True)) as connection:
        connection.execute(
            "UPDATE runs SET snapshot = json_remove(snapshot, '$.parallel_branches')"
        )
    async with sqlite_runtime(database) as runtime:
        assert await runtime.inspect("legacy") == created
        assert (await runtime.resume(workflow, run_id="legacy")).output == "old"
