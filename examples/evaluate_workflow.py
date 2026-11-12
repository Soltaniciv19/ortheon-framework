"""Evaluate a committed result and compare two versions on fixed cases."""

import asyncio

from ortheon import (
    EvaluationCase,
    ExecutionContext,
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


def calculator(version: str, factor: int) -> Workflow:
    async def multiply(value: int, context: ExecutionContext) -> NodeResult[int]:
        return NodeResult(value * factor)

    return Workflow(
        "double",
        (Node("multiply", multiply, int, int),),
        "multiply",
        frozenset({"multiply"}),
        int,
        version=version,
    )


async def main() -> None:
    baseline_workflow = calculator("1", 2)
    checks = (expect_status(RunStatus.COMPLETED), expect_output(42))
    cases = (EvaluationCase("double_21", 21, checks),)

    async with local_runtime() as runtime:
        run = await runtime.run(baseline_workflow, input=21)
        report = await evaluate_run(await runtime.inspect(run.run_id), checks)
        assert report.passed

        baseline = await evaluate_suite(runtime, baseline_workflow, cases)
        candidate = await evaluate_suite(runtime, calculator("2", 3), cases)

    regressions = compare_suites(baseline, candidate)
    assert baseline.passed and not candidate.passed
    assert len(regressions) == 1
    for regression in regressions:
        print(f"Regression in {regression.case_name}: {regression.candidate.name}")


if __name__ == "__main__":
    asyncio.run(main())
