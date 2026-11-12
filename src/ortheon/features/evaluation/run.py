"""Read-only reports over committed terminal runs."""

import asyncio
import math
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from ortheon.core.contracts.run import RunStatus, StoredRun
from ortheon.core.errors import OrtheonError
from ortheon.features.evaluation.checks import RunCheck


class EvaluationError(OrtheonError):
    """A run could not be evaluated or an evaluator returned an invalid response."""


@dataclass(frozen=True, slots=True)
class JudgeRequest:
    """Versioned rubric and the evidence explicitly selected for the adapter."""

    run_id: str
    rubric: str
    rubric_version: str
    evidence: Mapping[str, str]


@dataclass(frozen=True, slots=True, kw_only=True)
class ModelJudge:
    """Opt-in async evaluator with a score threshold and a cooperative deadline."""

    name: str
    rubric: str
    rubric_version: str
    select_evidence: Callable[[StoredRun], Mapping[str, str]]
    assess: Callable[[JudgeRequest], Awaitable[object]]
    minimum_score: float
    timeout: float

    def __post_init__(self) -> None:
        if not self.rubric.strip() or not self.rubric_version.strip():
            raise ValueError("Judge rubric and version must be nonempty.")
        if not 0 <= self.minimum_score <= 1:
            raise ValueError("Judge minimum_score must be between 0 and 1.")
        if not math.isfinite(self.timeout) or self.timeout <= 0:
            raise ValueError("Judge timeout must be positive and finite.")


@dataclass(frozen=True, slots=True)
class JudgeResult:
    """A model assessment with references to the evidence supplied to the judge."""

    rubric_version: str
    minimum_score: float
    score: float
    uncertainty: float
    evidence_ids: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class CheckResult:
    """A named pass or fail, with an assessment for model judges."""

    name: str
    passed: bool
    judge: JudgeResult | None = None


@dataclass(frozen=True, slots=True)
class EvaluationReport:
    """Checks in declaration order, tied to one committed run revision."""

    run_id: str
    revision: int
    workflow_id: str
    workflow_version: str
    checks: tuple[CheckResult, ...]

    @property
    def passed(self) -> bool:
        """Whether every check passed."""
        return all(check.passed for check in self.checks)


class _JudgeResponse(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", revalidate_instances="always")

    score: float = Field(ge=0, le=1)
    uncertainty: float = Field(ge=0, le=1)
    evidence_ids: list[str] = Field(min_length=1)


async def evaluate_run(run: StoredRun, checks: Sequence[RunCheck | ModelJudge]) -> EvaluationReport:
    """Evaluate an inspected terminal run without changing its committed outcome.

    Checks run in declaration order. A failed check is reported and evaluation
    continues. Callback errors and cancellation propagate to the caller.
    """
    checks = tuple(checks)
    _require_unique_names("check", tuple(check.name for check in checks))
    snapshot = run.snapshot
    if snapshot.status not in (RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED):
        raise EvaluationError("Evaluation requires a terminal run.")

    results: list[CheckResult] = []
    for check in checks:
        if isinstance(check, ModelJudge):
            assessment = await _assess(run, check)
            results.append(
                CheckResult(check.name, assessment.score >= check.minimum_score, assessment)
            )
        else:
            passed = check.predicate(run)
            if not isinstance(passed, bool):
                raise EvaluationError("A deterministic check must return a bool.")
            results.append(CheckResult(check.name, passed))
    return EvaluationReport(
        snapshot.run_id,
        snapshot.revision,
        snapshot.workflow_id,
        snapshot.workflow_version,
        tuple(results),
    )


async def _assess(run: StoredRun, judge: ModelJudge) -> JudgeResult:
    evidence = dict(judge.select_evidence(run))
    if not evidence or any(
        not isinstance(key, str) or not key.strip() or not isinstance(value, str)
        for key, value in evidence.items()
    ):
        raise EvaluationError("A model judge requires text evidence with nonempty IDs.")
    request = JudgeRequest(
        run.snapshot.run_id, judge.rubric, judge.rubric_version, MappingProxyType(evidence)
    )
    deadline = asyncio.timeout(judge.timeout)
    try:
        async with deadline:
            response = await judge.assess(request)
    except TimeoutError as exc:
        if not deadline.expired():
            raise
        raise EvaluationError("Model judge deadline expired.") from exc
    if deadline.expired():
        raise EvaluationError("Model judge deadline expired.")

    try:
        assessment = _JudgeResponse.model_validate(response)
    except ValidationError:
        raise EvaluationError("Model judge response failed validation.") from None
    references = set(assessment.evidence_ids)
    if len(references) != len(assessment.evidence_ids) or not references <= evidence.keys():
        raise EvaluationError("Model judge must cite distinct IDs from the supplied evidence.")
    return JudgeResult(
        judge.rubric_version,
        judge.minimum_score,
        assessment.score,
        assessment.uncertainty,
        tuple(assessment.evidence_ids),
    )


def _require_unique_names(kind: str, names: Sequence[str]) -> None:
    if not names or any(not name.strip() for name in names) or len(set(names)) != len(names):
        raise ValueError(f"Supply at least one {kind} with unique, nonempty names.")
