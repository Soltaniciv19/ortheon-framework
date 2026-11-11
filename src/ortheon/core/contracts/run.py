"""Immutable execution records; payloads are detached JSON bytes."""

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum


class RunStatus(StrEnum):
    CREATED = "created"
    RUNNING = "running"
    CANCELLING = "cancelling"
    PAUSED = "paused"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


class NodeStatus(StrEnum):
    PENDING = "pending"
    READY = "ready"
    RUNNING = "running"
    VALIDATING = "validating"
    SUSPENDED = "suspended"
    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"
    CANCELLED = "cancelled"


class AttemptStatus(StrEnum):
    RUNNING = "running"
    VALIDATING = "validating"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    INTERRUPTED = "interrupted"
    UNCERTAIN = "uncertain"


class FailureCode(StrEnum):
    INPUT_VALIDATION = "input_validation"
    OUTPUT_VALIDATION = "output_validation"
    PRECONDITION = "precondition"
    POSTCONDITION = "postcondition"
    HANDLER = "handler"
    TIMEOUT = "timeout"
    ROUTING = "routing"
    STATE_UPDATE = "state_update"


@dataclass(frozen=True, slots=True)
class Failure:
    """A safe failure category, without exception messages or user payloads."""

    code: FailureCode
    node_id: str | None = None


@dataclass(frozen=True, slots=True)
class NodeRecord:
    node_id: str
    status: NodeStatus
    output_json: bytes | None = None

    def __post_init__(self) -> None:
        _check_json_bytes(self.output_json)


@dataclass(frozen=True, slots=True)
class NodeAttempt:
    attempt_id: str
    node_id: str
    number: int
    status: AttemptStatus
    input_json: bytes | None = None
    candidate_json: bytes | None = None
    candidate_state_json: bytes | None = None
    output_json: bytes | None = None
    failure: Failure | None = None

    def __post_init__(self) -> None:
        _check_json_bytes(
            self.input_json, self.candidate_json, self.candidate_state_json, self.output_json
        )


@dataclass(frozen=True, slots=True)
class WorkflowRun:
    run_id: str
    workflow_id: str
    workflow_version: str
    fingerprint: str
    status: RunStatus
    revision: int
    input_json: bytes
    state_json: bytes
    nodes: tuple[NodeRecord, ...]
    attempts: tuple[NodeAttempt, ...] = ()
    cursor: str | None = None
    output_json: bytes | None = None
    failure: Failure | None = None
    cancel_requested: bool = False

    def __post_init__(self) -> None:
        _check_json_bytes(self.input_json, self.state_json, self.output_json)
        object.__setattr__(self, "nodes", tuple(self.nodes))
        object.__setattr__(self, "attempts", tuple(self.attempts))


class EventKind(StrEnum):
    RUN_CREATED = "run_created"
    RUN_STARTED = "run_started"
    NODE_READY = "node_ready"
    NODE_STARTED = "node_started"
    NODE_VALIDATING = "node_validating"
    NODE_COMPLETED = "node_completed"
    NODE_FAILED = "node_failed"
    NODE_SKIPPED = "node_skipped"
    NODE_CANCELLED = "node_cancelled"
    NODE_INTERRUPTED = "node_interrupted"
    NODE_SUSPENDED = "node_suspended"
    RUN_CANCELLING = "run_cancelling"
    RUN_PAUSED = "run_paused"
    RUN_COMPLETED = "run_completed"
    RUN_FAILED = "run_failed"
    RUN_CANCELLED = "run_cancelled"


@dataclass(frozen=True, slots=True)
class EventDraft:
    kind: EventKind
    node_id: str | None = None
    attempt_id: str | None = None


@dataclass(frozen=True, slots=True)
class ExecutionEvent:
    event_id: str
    run_id: str
    kind: EventKind
    sequence: int
    revision: int
    timestamp: datetime
    node_id: str | None = None
    attempt_id: str | None = None


@dataclass(frozen=True, slots=True)
class Checkpoint:
    """Latest committed boundary, not a resumable Python continuation."""

    snapshot: WorkflowRun
    last_event_sequence: int
    timestamp: datetime
    schema_version: int = 1


@dataclass(frozen=True, slots=True)
class StoredRun:
    snapshot: WorkflowRun
    checkpoint: Checkpoint
    events: tuple[ExecutionEvent, ...]


def _check_json_bytes(*values: bytes | None) -> None:
    if any(value is not None and not isinstance(value, bytes) for value in values):
        raise TypeError("Snapshot payloads must be immutable JSON bytes")
