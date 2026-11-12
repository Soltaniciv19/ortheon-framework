import asyncio
from dataclasses import replace

import pytest
from pydantic import BaseModel, model_validator

from ortheon import (
    EvaluationCase,
    ExecutionContext,
    InputValidationError,
    JudgeRequest,
    ModelJudge,
    Node,
    NodeResult,
    RunStatus,
    Workflow,
    compare_suites,
    evaluate_run,
    evaluate_suite,
    expect_output,
    expect_status,
    local_runtime,
)


def workflow(version: str, increment: int) -> Workflow:
    async def step(value: int, context: ExecutionContext) -> NodeResult[int]:
        return NodeResult(value + increment)

    node = Node("step", step, int, int, preconditions=(lambda value: value >= 0,))
    return Workflow("suite", (node,), "step", frozenset({"step"}), int, version=version)


async def test_suite_compares_workflow_variants_and_keeps_expected_failures() -> None:
    async def assess(request: JudgeRequest) -> object:
        score = 1.0 if request.evidence["result"] == "2" else 0.8
        return {"score": score, "uncertainty": 0.2, "evidence_ids": ["result"]}

    judge = ModelJudge(
        name="quality",
        rubric="Score the increment.",
        rubric_version="1",
        select_evidence=lambda run: {"result": (run.snapshot.output_json or b"").decode()},
        assess=assess,
        minimum_score=0.75,
        timeout=5,
    )
    normal = EvaluationCase("positive", 1, (expect_output(2), judge))
    rejection = EvaluationCase("negative", -1, (expect_status(RunStatus.FAILED),))
    async with local_runtime() as runtime:
        baseline = await evaluate_suite(runtime, workflow("1", 1), [normal, rejection])
        candidate = await evaluate_suite(
            runtime,
            workflow("2", 2),
            [rejection, replace(normal, checks=(judge, expect_output(2)))],
        )
        run_ids = {case.evaluation.run_id for case in (*baseline.cases, *candidate.cases)}
        assert len(run_ids) == 4
        stored = await runtime.inspect(candidate.cases[1].evaluation.run_id)
        assert stored.snapshot.output_json == b"3"
        assert stored.snapshot.status is RunStatus.COMPLETED

    assert baseline.passed
    assert not candidate.passed
    assert candidate.cases[0].evaluation.passed
    assert compare_suites(baseline, baseline) == ()
    assert compare_suites(candidate, baseline) == ()
    regressions = compare_suites(baseline, candidate)
    assert [(regression.case_name, regression.baseline.name) for regression in regressions] == [
        ("positive", "run_output"),
        ("positive", "quality"),
    ]
    assert regressions[1].baseline.passed and regressions[1].candidate.passed

    with pytest.raises(ValueError, match="same case names"):
        compare_suites(baseline, replace(candidate, cases=(candidate.cases[1],)))
    async with local_runtime() as runtime:
        different_rubric = await evaluate_suite(
            runtime,
            workflow("2", 2),
            [
                replace(normal, checks=(expect_output(2), replace(judge, rubric_version="2"))),
                rejection,
            ],
        )
        different_checks = await evaluate_suite(
            runtime,
            workflow("2", 2),
            [
                replace(normal, checks=(expect_status(RunStatus.COMPLETED),)),
                rejection,
            ],
        )
    with pytest.raises(ValueError, match="same rubric version"):
        compare_suites(baseline, different_rubric)
    with pytest.raises(ValueError, match="same check names"):
        compare_suites(baseline, different_checks)


async def test_suite_validates_cases_and_propagates_admission_errors() -> None:
    valid = EvaluationCase("valid", 1, (expect_output(2),))
    async with local_runtime() as runtime:
        for cases in ([], [valid, valid], [replace(valid, name=" ")]):
            with pytest.raises(ValueError, match="unique, nonempty names"):
                await evaluate_suite(runtime, workflow("1", 1), cases)
        with pytest.raises(InputValidationError):
            invalid = replace(valid, name="invalid", input="1")
            await evaluate_suite(runtime, workflow("1", 1), [invalid, valid])


async def test_fixture_isolated_from_mutating_input_validation() -> None:
    class Inputs(BaseModel):
        values: list[int]

        @model_validator(mode="before")
        @classmethod
        def consume_fixture(cls, value: object) -> object:
            if isinstance(value, dict) and "fixture_only" in value:
                value["values"].append(value.pop("fixture_only"))
            return value

    async def total(value: Inputs, context: ExecutionContext) -> NodeResult[int]:
        return NodeResult(sum(value.values))

    definition = Workflow(
        "fixture",
        (Node("sum", total, Inputs, int),),
        "sum",
        frozenset({"sum"}),
        Inputs,
    )
    fixture = {"values": [1], "fixture_only": 2}
    cases = (EvaluationCase("isolated", fixture, (expect_output(3),)),)
    async with local_runtime() as runtime:
        for _ in range(2):
            assert (await evaluate_suite(runtime, definition, cases)).passed
    assert fixture == {"values": [1], "fixture_only": 2}


async def test_suite_cancellation_uses_runtime_cleanup() -> None:
    started = asyncio.Event()
    calls: list[str] = []

    async def blocked(value: int, context: ExecutionContext) -> NodeResult[int]:
        calls.append(context.run_id)
        started.set()
        await asyncio.Event().wait()
        return NodeResult(value)

    definition = Workflow(
        "cancel",
        (Node("blocked", blocked, int, int),),
        "blocked",
        frozenset({"blocked"}),
        int,
    )
    cases = [EvaluationCase(name, 1, (expect_output(1),)) for name in ("one", "two")]
    async with local_runtime() as runtime:
        task = asyncio.create_task(evaluate_suite(runtime, definition, cases))
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert len(calls) == 1
        cancelled = await runtime.inspect(calls[0])
        assert (await evaluate_run(cancelled, [expect_status(RunStatus.CANCELLED)])).passed
