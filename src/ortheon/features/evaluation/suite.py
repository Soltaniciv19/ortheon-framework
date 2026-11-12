"""Offline cases and comparisons across workflow configurations."""

from collections.abc import Sequence
from copy import deepcopy
from dataclasses import dataclass
from typing import Protocol
from uuid import uuid4

from ortheon.core.contracts.run import StoredRun
from ortheon.core.contracts.workflow import Workflow
from ortheon.core.errors import RunExecutionError
from ortheon.features.evaluation.checks import RunCheck
from ortheon.features.evaluation.run import (
    CheckResult,
    EvaluationReport,
    ModelJudge,
    _require_unique_names,
    evaluate_run,
)


class _EvaluationRuntime(Protocol):
    async def run(self, workflow: Workflow, *, input: object, run_id: str) -> object: ...

    async def inspect(self, run_id: str) -> StoredRun: ...


@dataclass(frozen=True, slots=True)
class EvaluationCase:
    """Named input fixture and assertions to reuse across workflow variants."""

    name: str
    input: object
    checks: tuple[RunCheck | ModelJudge, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "checks", tuple(self.checks))
        _require_unique_names("check", tuple(check.name for check in self.checks))


@dataclass(frozen=True, slots=True)
class CaseReport:
    """The evaluation of one named fixture."""

    name: str
    evaluation: EvaluationReport


@dataclass(frozen=True, slots=True)
class SuiteReport:
    """Case evaluations from one workflow configuration, in declaration order."""

    cases: tuple[CaseReport, ...]

    @property
    def passed(self) -> bool:
        """Whether every case passed."""
        return all(case.evaluation.passed for case in self.cases)


@dataclass(frozen=True, slots=True)
class EvaluationRegression:
    """A check that started failing or received a lower judge score."""

    case_name: str
    baseline: CheckResult
    candidate: CheckResult


async def evaluate_suite(
    runtime: _EvaluationRuntime, workflow: Workflow, cases: Sequence[EvaluationCase]
) -> SuiteReport:
    """Run fixed cases sequentially with fresh run IDs and copies of the fixtures.

    Evaluate committed failures as well as successes. Admission, persistence,
    and evaluation errors abort the suite. Cancellation propagates.
    """
    cases = tuple(cases)
    _require_unique_names("case", tuple(case.name for case in cases))
    reports = []
    for case in cases:
        run_id = str(uuid4())
        case_input = deepcopy(case.input)
        try:
            await runtime.run(workflow, input=case_input, run_id=run_id)
        except RunExecutionError as exc:
            if exc.run_id != run_id:
                raise
        evaluation = await evaluate_run(await runtime.inspect(run_id), case.checks)
        reports.append(CaseReport(case.name, evaluation))
    return SuiteReport(tuple(reports))


def compare_suites(
    baseline: SuiteReport, candidate: SuiteReport
) -> tuple[EvaluationRegression, ...]:
    """Find pass-to-fail changes and judge score drops across compatible reports.

    Match by name, allowing order and workflow identity to differ. Compare
    the same fixture/check definitions and judge rubric versions and thresholds.
    """
    candidate_cases = {case.name: case.evaluation for case in candidate.cases}
    if candidate_cases.keys() != {case.name for case in baseline.cases}:
        raise ValueError("Suite reports must contain the same case names.")

    regressions = []
    for case in baseline.cases:
        candidate_checks = {check.name: check for check in candidate_cases[case.name].checks}
        if candidate_checks.keys() != {check.name for check in case.evaluation.checks}:
            raise ValueError("Matching cases must contain the same check names.")
        for previous in case.evaluation.checks:
            current = candidate_checks[previous.name]
            if _regressed(previous, current):
                regressions.append(EvaluationRegression(case.name, previous, current))
    return tuple(regressions)


def _regressed(previous: CheckResult, current: CheckResult) -> bool:
    if previous.judge is None and current.judge is None:
        return previous.passed and not current.passed
    if (
        previous.judge is None
        or current.judge is None
        or previous.judge.rubric_version != current.judge.rubric_version
        or previous.judge.minimum_score != current.judge.minimum_score
    ):
        raise ValueError("Matching judges must use the same rubric version and minimum score.")
    return current.judge.score < previous.judge.score
