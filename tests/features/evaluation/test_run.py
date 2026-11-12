import asyncio
from collections.abc import Awaitable, Callable, Mapping
from pathlib import Path
from types import NoneType
from typing import cast

import pytest
from pydantic import BaseModel

from ortheon import (
    Agent,
    AgentLimits,
    ContextPolicy,
    EvaluationError,
    ExecutionContext,
    FinalAnswer,
    JudgeRequest,
    ModelJudge,
    ModelRequest,
    ModelResponse,
    Node,
    NodeResult,
    NodeStatus,
    RunCheck,
    RunExecutionError,
    RunStatus,
    StoredRun,
    Tool,
    ToolCall,
    ToolInvocation,
    Workflow,
    evaluate_run,
    expect_node_status,
    expect_output,
    expect_status,
    expect_tool_success,
    local_runtime,
    sqlite_runtime,
)


@pytest.fixture
def workflow() -> Workflow:
    async def identity(value: int, context: ExecutionContext) -> NodeResult[int]:
        return NodeResult(value, {"checked": True})

    return Workflow(
        "test",
        (Node("n", identity, int, int, state_keys=frozenset({"checked"})),),
        "n",
        frozenset({"n"}),
        int,
    )


@pytest.fixture
async def committed(workflow: Workflow) -> StoredRun:
    async with local_runtime() as runtime:
        await runtime.run(workflow, input=1, run_id="test")
        return await runtime.inspect("test")


async def test_deterministic_report_is_ordered_and_leaves_the_committed_run_intact(
    workflow: Workflow,
) -> None:
    async with local_runtime() as runtime:
        await runtime.run(workflow, input=1, run_id="test")
        before = await runtime.inspect("test")
        report = await evaluate_run(
            before,
            [
                expect_status(RunStatus.COMPLETED),
                expect_output(True),
                expect_node_status("n", NodeStatus.COMPLETED),
                expect_node_status("missing", NodeStatus.COMPLETED),
                RunCheck("state", lambda run: run.snapshot.state_json == b'{"checked":true}'),
            ],
        )
        assert await runtime.inspect("test") == before
    assert not report.passed
    assert (report.run_id, report.revision) == ("test", before.checkpoint.snapshot.revision)
    assert (report.workflow_id, report.workflow_version) == (workflow.id, workflow.version)
    assert [(check.name, check.passed) for check in report.checks] == [
        ("run_status", True),
        ("run_output", False),
        ("node_status:n", True),
        ("node_status:missing", False),
        ("state", True),
    ]
    assert (await evaluate_run(before, [expect_output(1)])).passed
    assert not (await evaluate_run(before, [expect_output(1.0)])).passed


async def test_committed_null_is_distinct_from_a_rejected_null_candidate() -> None:
    async def null(value: int, context: ExecutionContext) -> NodeResult[None]:
        return NodeResult(None)

    accepted = Node("n", null, int, NoneType)
    rejected = Node("n", null, int, NoneType, postconditions=(lambda _: False,))
    async with local_runtime() as runtime:
        await runtime.run(
            Workflow("accept", (accepted,), "n", frozenset({"n"}), int), input=1, run_id="accepted"
        )
        with pytest.raises(RunExecutionError):
            await runtime.run(
                Workflow("reject", (rejected,), "n", frozenset({"n"}), int),
                input=1,
                run_id="rejected",
            )
        completed = await runtime.inspect("accepted")
        failed = await runtime.inspect("rejected")
    assert failed.snapshot.attempts[0].candidate_json == b"null"
    assert (await evaluate_run(completed, [expect_output(None)])).passed
    assert not (await evaluate_run(failed, [expect_output(None)])).passed
    assert (await evaluate_run(failed, [expect_status(RunStatus.FAILED)])).passed


async def test_nonterminal_run_is_rejected_before_checks_start(workflow: Workflow) -> None:
    def unexpected(run: StoredRun) -> bool:
        pytest.fail("Check ran on a nonterminal snapshot")

    async with local_runtime() as runtime:
        created = await runtime.submit(workflow, input=1, run_id="created")
        with pytest.raises(EvaluationError, match="terminal"):
            await evaluate_run(created, [RunCheck("unexpected", unexpected)])


async def test_invalid_check_configuration_and_return_are_rejected(committed: StoredRun) -> None:
    check = RunCheck("check", lambda _: True)
    for checks in ([], [check, check], [RunCheck(" ", check.predicate)]):
        with pytest.raises(ValueError, match="unique, nonempty names"):
            await evaluate_run(committed, checks)
    with pytest.raises(EvaluationError, match="return a bool"):
        await evaluate_run(committed, [RunCheck("wrong", lambda _: cast(bool, 1))])


@pytest.mark.parametrize("mode", ["receipt", "claim", "unverified"])
async def test_tool_check_reads_verified_receipts_from_reopened_sqlite(
    tmp_path: Path, mode: str
) -> None:
    class Args(BaseModel):
        pass

    class Provider:
        async def complete(self, request: ModelRequest) -> ModelResponse:
            if mode != "claim" and not request.history:
                return ToolCall(call_id="one", name="lookup", arguments={})
            return FinalAnswer(text="Lookup succeeded")

    async def lookup(arguments: BaseModel, invocation: ToolInvocation) -> None:
        if mode == "unverified":
            raise LookupError("Unavailable")

    agent = Agent(
        provider=Provider(),
        limits=AgentLimits(model_turns=2, tool_calls=1, timeout=5, max_payload_bytes=4096),
        context=ContextPolicy(max_request_bytes=8192, recent_exchanges=1),
        tools=(Tool("lookup", "Look up a record.", Args, NoneType, lookup),),
        authorize=lambda *_: True,
    )
    node = agent.node("ask", postconditions=(lambda _: False,))
    workflow = Workflow("agent", (node,), "ask", frozenset({"ask"}), str)
    database = tmp_path / "runs.db"
    async with sqlite_runtime(database) as runtime:
        with pytest.raises(RunExecutionError):
            await runtime.run(workflow, input="Look up a record", run_id="agent")
        before = await runtime.inspect("agent")

    async with sqlite_runtime(database) as runtime:
        after = await runtime.inspect("agent")
        report = await evaluate_run(
            after,
            [
                expect_tool_success("lookup", node_id="ask"),
                expect_tool_success("lookup", node_id="other"),
                expect_tool_success("unrelated"),
                expect_status(RunStatus.FAILED),
            ],
        )
        assert await runtime.inspect("agent") == before == after
    assert [check.passed for check in report.checks] == [mode == "receipt", False, False, True]


def model_judge(
    assess: Callable[[JudgeRequest], Awaitable[object]],
    *,
    timeout: float = 5,
    select_evidence: Callable[[StoredRun], Mapping[str, str]] = lambda _: {"output": "1"},
) -> ModelJudge:
    return ModelJudge(
        name="quality",
        rubric="Assess the result.",
        rubric_version="1",
        select_evidence=select_evidence,
        assess=assess,
        minimum_score=0.75,
        timeout=timeout,
    )


async def test_model_judge_reports_score_uncertainty_and_selected_evidence(
    committed: StoredRun,
) -> None:
    selected = {"public": "reviewable excerpt"}

    async def assess(request: JudgeRequest) -> object:
        assert request.run_id == committed.snapshot.run_id
        assert request.rubric == "Assess the result."
        assert request.rubric_version == "1"
        selected["added"] = "later mutation"
        assert request.evidence == {"public": "reviewable excerpt"}
        return {"score": 0.75, "uncertainty": 0.1, "evidence_ids": ["public"]}

    report = await evaluate_run(
        committed, [model_judge(assess, select_evidence=lambda _: selected)]
    )
    assert report.passed
    judgment = report.checks[0].judge
    assert judgment is not None
    assert (judgment.score, judgment.uncertainty, judgment.rubric_version) == (0.75, 0.1, "1")
    assert judgment.evidence_ids == ("public",)
    assert "reviewable excerpt" not in repr(report)


async def test_low_model_score_fails_the_check_and_empty_evidence_skips_dispatch(
    committed: StoredRun,
) -> None:
    async def assess(request: JudgeRequest) -> object:
        return {"score": 0.2, "uncertainty": 0.9, "evidence_ids": ["output"]}

    report = await evaluate_run(committed, [model_judge(assess)])
    assert not report.passed
    assert report.checks[0].judge is not None

    async def unexpected(request: JudgeRequest) -> object:
        pytest.fail("Judge was dispatched without evidence")

    with pytest.raises(EvaluationError, match="text evidence"):
        await evaluate_run(committed, [model_judge(unexpected, select_evidence=lambda _: {})])


@pytest.mark.parametrize(
    ("override", "match"),
    [
        ({"score": "0.75"}, "failed validation"),
        ({"score": True}, "failed validation"),
        ({"score": float("nan")}, "failed validation"),
        ({"uncertainty": 1.1}, "failed validation"),
        ({"evidence_ids": []}, "failed validation"),
        ({"unexpected": "untrusted response text"}, "failed validation"),
        ({"evidence_ids": ["invented"]}, "supplied evidence"),
        ({"evidence_ids": ["output", "output"]}, "distinct IDs"),
    ],
)
async def test_model_judge_rejects_malformed_or_unsupported_assessments(
    committed: StoredRun, override: dict[str, object], match: str
) -> None:
    async def assess(request: JudgeRequest) -> object:
        return {"score": 0.8, "uncertainty": 0.1, "evidence_ids": ["output"], **override}

    with pytest.raises(EvaluationError, match=match):
        await evaluate_run(committed, [model_judge(assess)])


async def test_judge_deadline_and_caller_cancellation_stop_the_adapter(
    committed: StoredRun,
) -> None:
    started = asyncio.Event()
    stopped = asyncio.Event()

    async def assess(request: JudgeRequest) -> object:
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()
        pytest.fail("Blocked assessor returned")

    with pytest.raises(EvaluationError, match="deadline expired"):
        await evaluate_run(committed, [model_judge(assess, timeout=0.01)])
    assert started.is_set() and stopped.is_set()

    started.clear()
    stopped.clear()
    task = asyncio.create_task(evaluate_run(committed, [model_judge(assess)]))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert stopped.is_set()
