import asyncio
from dataclasses import replace
from datetime import UTC, datetime
from typing import cast

import pytest
from pydantic import BaseModel

from ortheon import (
    AttemptStatus,
    EventKind,
    ExecutionContext,
    FailureCode,
    InputValidationError,
    Node,
    NodeResult,
    NodeStatus,
    PersistenceError,
    RevisionConflict,
    RunExecutionError,
    RunNotFound,
    RunStatus,
    Workflow,
    local_runtime,
)
from ortheon.core.contracts.run import EventDraft, StoredRun, WorkflowRun
from ortheon.core.contracts.values import JsonValue, decode_value
from ortheon.features.execution._connectors.memory_run_store import InMemoryRunStore


async def increment(value: int, context: ExecutionContext) -> NodeResult[int]:
    return NodeResult(value + 1)


def single(node: Node[int, int] | None = None) -> Workflow:
    return Workflow("test", (node or Node("n", increment, int, int),), "n", frozenset({"n"}), int)


async def test_three_node_path_commits_results_state_and_ordered_events() -> None:
    observations: list[tuple[str, object]] = []

    async def step(value: int, context: ExecutionContext) -> NodeResult[int]:
        observations.append((context.node_id, context.state.get("latest")))
        return NodeResult(value + 1, {"latest": context.node_id})

    workflow = Workflow(
        "sequence",
        (
            Node("a", step, int, int, successors=("b",), state_keys=frozenset({"latest"})),
            Node("b", step, int, int, successors=("c",), state_keys=frozenset({"latest"})),
            Node("c", step, int, int, state_keys=frozenset({"latest"})),
        ),
        "a",
        frozenset({"c"}),
        int,
    )
    async with local_runtime() as runtime:
        result = await runtime.run(workflow, input=4)
        stored = await runtime.inspect(result.run_id)
    assert result.output == 7
    assert observations == [("a", None), ("b", "a"), ("c", "b")]
    assert result.run == stored.checkpoint.snapshot == stored.snapshot
    assert result.run.status is RunStatus.COMPLETED
    assert result.run.revision == 10
    assert decode_value(result.run.state_json) == {"latest": "c"}
    assert all(node.status is NodeStatus.COMPLETED for node in result.run.nodes)
    assert all(attempt.status is AttemptStatus.SUCCEEDED for attempt in result.run.attempts)
    assert [decode_value(attempt.output_json or b"null") for attempt in result.run.attempts] == [
        5,
        6,
        7,
    ]
    assert [event.sequence for event in result.events] == list(range(1, len(result.events) + 1))
    assert len({event.event_id for event in result.events}) == len(result.events)
    assert result.events[-1].kind is EventKind.RUN_COMPLETED
    assert stored.checkpoint.last_event_sequence == len(result.events)


@pytest.mark.parametrize("selected", ["left", "right"])
async def test_branch_convergence_executes_only_selected_path(selected: str) -> None:
    calls: list[str] = []

    async def step(value: int, context: ExecutionContext) -> NodeResult[int]:
        calls.append(context.node_id)
        return NodeResult(value + 1)

    workflow = Workflow(
        "branch",
        (
            Node("entry", step, int, int, successors=("left", "right"), router=lambda _: selected),
            Node("left", step, int, int, successors=("end",)),
            Node("right", step, int, int, successors=("end",)),
            Node("end", step, int, int),
        ),
        "entry",
        frozenset({"end"}),
        int,
    )
    async with local_runtime() as runtime:
        result = await runtime.run(workflow, input=0)
    assert calls == ["entry", selected, "end"]
    assert result.output == 3
    assert {node.node_id for node in result.run.nodes if node.status is NodeStatus.SKIPPED} == (
        {"left", "right"} - {selected}
    )


async def test_invalid_workflow_input_creates_no_run() -> None:
    async with local_runtime() as runtime:
        with pytest.raises(InputValidationError):
            await runtime.run(single(), input="1", run_id="invalid")
        with pytest.raises(RunNotFound):
            await runtime.inspect("invalid")


@pytest.mark.parametrize("failure", ["output", "precondition", "postcondition", "state", "handler"])
async def test_failure_never_commits_output_or_state(failure: str) -> None:
    async def handler(value: int, context: ExecutionContext) -> NodeResult[int]:
        if failure == "handler":
            raise LookupError("private-payload")
        if failure == "output":
            return cast(NodeResult[int], NodeResult("wrong"))
        return NodeResult(value, {"undeclared": True} if failure == "state" else {"accepted": True})

    node = Node(
        "n",
        handler,
        int,
        int,
        preconditions=(lambda _: failure != "precondition",),
        postconditions=(lambda _: failure != "postcondition",),
        state_keys=frozenset({"accepted"}),
    )
    expected = {
        "output": FailureCode.OUTPUT_VALIDATION,
        "precondition": FailureCode.PRECONDITION,
        "postcondition": FailureCode.POSTCONDITION,
        "state": FailureCode.STATE_UPDATE,
        "handler": FailureCode.HANDLER,
    }[failure]
    async with local_runtime() as runtime:
        with pytest.raises(RunExecutionError) as error:
            await runtime.run(single(node), input=1, run_id="failure")
        stored = await runtime.inspect("failure")
    assert error.value.code == expected
    assert error.value.__cause__ is not None
    assert stored.snapshot.status is RunStatus.FAILED
    assert stored.snapshot.output_json is None
    assert stored.snapshot.state_json == b"{}"
    assert stored.snapshot.nodes[0].status is NodeStatus.FAILED
    assert stored.snapshot.attempts[0].status is AttemptStatus.FAILED
    assert stored.snapshot.attempts[0].output_json is None
    assert EventKind.NODE_COMPLETED not in [event.kind for event in stored.events]
    assert "private-payload" not in repr(stored)


async def test_invalid_route_fails_before_completing_node() -> None:
    workflow = Workflow(
        "route",
        (
            Node("n", increment, int, int, successors=("end",), router=lambda _: "unknown"),
            Node("end", increment, int, int),
        ),
        "n",
        frozenset({"end"}),
        int,
    )
    async with local_runtime() as runtime:
        with pytest.raises(RunExecutionError) as error:
            await runtime.run(workflow, input=1, run_id="route")
        stored = await runtime.inspect("route")
    assert error.value.code == FailureCode.ROUTING
    assert stored.snapshot.nodes[1].status is NodeStatus.SKIPPED
    assert len(stored.snapshot.attempts) == 1


class RejectBoundaryStore:
    def __init__(self, rejected: EventKind) -> None:
        self.memory = InMemoryRunStore()
        self.rejected = rejected

    async def get(self, run_id: str) -> StoredRun:
        return await self.memory.get(run_id)

    async def commit(
        self, run: WorkflowRun, *, expected_revision: int | None, events: tuple[EventDraft, ...]
    ) -> StoredRun:
        if any(event.kind is self.rejected for event in events):
            raise PersistenceError("Injected atomic rejection")
        return await self.memory.commit(run, expected_revision=expected_revision, events=events)


@pytest.mark.parametrize(
    "boundary,status",
    [
        (EventKind.NODE_STARTED, NodeStatus.READY),
        (EventKind.NODE_VALIDATING, NodeStatus.RUNNING),
        (EventKind.NODE_COMPLETED, NodeStatus.VALIDATING),
    ],
)
async def test_commit_failure_preserves_last_boundary(
    boundary: EventKind, status: NodeStatus
) -> None:
    store = RejectBoundaryStore(boundary)
    calls: list[str] = []

    async def handler(value: int, context: ExecutionContext) -> NodeResult[int]:
        calls.append(context.node_id)
        return NodeResult(value, {"accepted": True})

    async with local_runtime(store=store) as runtime:
        with pytest.raises(PersistenceError, match="Injected"):
            await runtime.run(
                single(Node("n", handler, int, int, state_keys=frozenset({"accepted"}))),
                input=1,
                run_id="reject",
            )
        stored = await runtime.inspect("reject")
    assert stored.snapshot.nodes[0].status is status
    assert stored.snapshot.status is RunStatus.RUNNING
    assert stored.snapshot.state_json == b"{}"
    assert stored.snapshot.output_json is None
    assert stored.checkpoint.snapshot == stored.snapshot
    assert all(event.kind is not boundary for event in stored.events)
    assert calls == ([] if boundary is EventKind.NODE_STARTED else ["n"])


class Payload(BaseModel):
    values: list[int]


async def test_mutable_models_callbacks_and_context_cannot_rewrite_history() -> None:
    original = Payload(values=[1])
    returned: list[Payload] = []
    retained_updates: dict[str, list[int]] = {"items": [3]}

    def mutate_gate(value: Payload) -> bool:
        value.values.append(999)
        return True

    async def first(value: Payload, context: ExecutionContext) -> NodeResult[Payload]:
        value.values.append(2)
        returned.append(value)
        return NodeResult(value, {"items": cast(JsonValue, retained_updates["items"])})

    async def second(value: Payload, context: ExecutionContext) -> NodeResult[Payload]:
        cast(list[int], context.state["items"]).append(999)
        return NodeResult(value)

    workflow = Workflow(
        "isolation",
        (
            Node(
                "a",
                first,
                Payload,
                Payload,
                successors=("b",),
                preconditions=(mutate_gate,),
                postconditions=(mutate_gate,),
                state_keys=frozenset({"items"}),
            ),
            Node("b", second, Payload, Payload),
        ),
        "a",
        frozenset({"b"}),
        Payload,
    )
    async with local_runtime() as runtime:
        result = await runtime.run(workflow, input=original)
        returned[0].values.append(4)
        retained_updates["items"].append(4)
        assert isinstance(result.output, Payload)
        result.output.values.append(5)
        stored = await runtime.inspect(result.run_id)
    assert original.values == [1]
    assert decode_value(stored.snapshot.input_json) == {"values": [1]}
    assert decode_value(stored.snapshot.output_json or b"null") == {"values": [1, 2]}
    assert decode_value(stored.snapshot.state_json) == {"items": [3]}


async def test_null_is_a_committed_output() -> None:
    async def nothing(value: None, context: ExecutionContext) -> NodeResult[None]:
        return NodeResult(None)

    workflow = Workflow(
        "null", (Node("n", nothing, type(None), type(None)),), "n", frozenset({"n"}), type(None)
    )
    async with local_runtime() as runtime:
        result = await runtime.run(workflow, input=None)
    assert result.output is None
    assert result.run.output_json == b"null"
    assert result.run.status is RunStatus.COMPLETED


async def test_competing_runtime_cannot_execute_existing_run_id() -> None:
    store = InMemoryRunStore()
    entered = asyncio.Event()
    release = asyncio.Event()
    calls = 0

    async def handler(value: int, context: ExecutionContext) -> NodeResult[int]:
        nonlocal calls
        calls += 1
        entered.set()
        await release.wait()
        return NodeResult(value)

    workflow = single(Node("n", handler, int, int))
    async with local_runtime(store=store) as first, local_runtime(store=store) as second:
        task = asyncio.create_task(first.run(workflow, input=1, run_id="same"))
        await entered.wait()
        with pytest.raises(RevisionConflict):
            await second.run(workflow, input=2, run_id="same")
        release.set()
        await task
        with pytest.raises(RevisionConflict):
            await first.run(workflow, input=3, run_id="same")
    assert calls == 1


async def test_failure_after_prior_success_preserves_committed_result() -> None:
    async def broken(value: int, context: ExecutionContext) -> NodeResult[int]:
        raise ValueError("failure")

    workflow = replace(
        single(),
        nodes=(
            Node("n", increment, int, int, successors=("broken",)),
            Node("broken", broken, int, int),
        ),
        terminals=frozenset({"broken"}),
    )
    async with local_runtime() as runtime:
        with pytest.raises(RunExecutionError):
            await runtime.run(workflow, input=1, run_id="partial")
        stored = await runtime.inspect("partial")
    assert stored.snapshot.nodes[0].output_json == b"2"
    assert stored.snapshot.attempts[0].status is AttemptStatus.SUCCEEDED
    assert stored.snapshot.nodes[1].status is NodeStatus.FAILED


async def test_handler_raising_framework_error_is_still_a_handler_failure() -> None:
    async def broken(value: int, context: ExecutionContext) -> NodeResult[int]:
        raise PersistenceError("An application-owned IO operation failed")

    async with local_runtime() as runtime:
        with pytest.raises(RunExecutionError) as error:
            await runtime.run(single(Node("n", broken, int, int)), input=1, run_id="handler-io")
        stored = await runtime.inspect("handler-io")
    assert error.value.code == FailureCode.HANDLER
    assert isinstance(error.value.__cause__, PersistenceError)
    assert stored.snapshot.status is RunStatus.FAILED


async def test_structured_output_preserves_datetime_and_nested_values() -> None:
    class Report(BaseModel):
        created_at: datetime
        counts: dict[str, list[int]]

    timestamp = datetime(2026, 1, 1, tzinfo=UTC)

    async def produce(value: int, context: ExecutionContext) -> NodeResult[Report]:
        return NodeResult(Report(created_at=timestamp, counts={"items": [value]}))

    graph = Workflow("report", (Node("n", produce, int, Report),), "n", frozenset({"n"}), int)
    async with local_runtime() as runtime:
        result = await runtime.run(graph, input=3)
    assert isinstance(result.output, Report)
    assert result.output.created_at == timestamp
    assert result.output.counts == {"items": [3]}
    assert decode_value(result.run.output_json or b"null") == {
        "created_at": "2026-01-01T00:00:00Z",
        "counts": {"items": [3]},
    }


async def test_failed_failure_commit_leaves_unresolved_attempt() -> None:
    async def broken(value: int, context: ExecutionContext) -> NodeResult[int]:
        raise ValueError("handler failed")

    async with local_runtime(store=RejectBoundaryStore(EventKind.RUN_FAILED)) as runtime:
        with pytest.raises(PersistenceError):
            await runtime.run(single(Node("n", broken, int, int)), input=1, run_id="failed-commit")
        stored = await runtime.inspect("failed-commit")
    assert stored.snapshot.status is RunStatus.RUNNING
    assert stored.snapshot.attempts[0].status is AttemptStatus.RUNNING
    assert stored.snapshot.failure is None
