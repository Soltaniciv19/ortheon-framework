"""Pure guards for engine-proposed transitions and atomic aggregates."""

from ortheon.core.contracts.run import (
    AttemptStatus,
    EventDraft,
    EventKind,
    NodeAttempt,
    NodeStatus,
    RunStatus,
    WorkflowRun,
)
from ortheon.core.errors import StateTransitionError

_RUN_TRANSITIONS = frozenset(
    {
        (RunStatus.CREATED, RunStatus.RUNNING),
        (RunStatus.CREATED, RunStatus.CANCELLING),
        (RunStatus.RUNNING, RunStatus.COMPLETED),
        (RunStatus.RUNNING, RunStatus.FAILED),
        (RunStatus.RUNNING, RunStatus.CANCELLING),
        (RunStatus.RUNNING, RunStatus.PAUSED),
        (RunStatus.CANCELLING, RunStatus.CANCELLED),
    }
)
_NODE_TRANSITIONS = frozenset(
    {
        (NodeStatus.PENDING, NodeStatus.READY),
        (NodeStatus.PENDING, NodeStatus.SKIPPED),
        (NodeStatus.PENDING, NodeStatus.CANCELLED),
        (NodeStatus.READY, NodeStatus.RUNNING),
        (NodeStatus.READY, NodeStatus.CANCELLED),
        (NodeStatus.RUNNING, NodeStatus.VALIDATING),
        (NodeStatus.RUNNING, NodeStatus.FAILED),
        (NodeStatus.RUNNING, NodeStatus.CANCELLED),
        (NodeStatus.RUNNING, NodeStatus.READY),
        (NodeStatus.RUNNING, NodeStatus.SUSPENDED),
        (NodeStatus.VALIDATING, NodeStatus.COMPLETED),
        (NodeStatus.VALIDATING, NodeStatus.FAILED),
        (NodeStatus.VALIDATING, NodeStatus.CANCELLED),
    }
)
_ATTEMPT_TRANSITIONS = frozenset(
    {
        (AttemptStatus.RUNNING, AttemptStatus.VALIDATING),
        (AttemptStatus.RUNNING, AttemptStatus.FAILED),
        (AttemptStatus.RUNNING, AttemptStatus.CANCELLED),
        (AttemptStatus.RUNNING, AttemptStatus.INTERRUPTED),
        (AttemptStatus.RUNNING, AttemptStatus.UNCERTAIN),
        (AttemptStatus.VALIDATING, AttemptStatus.SUCCEEDED),
        (AttemptStatus.VALIDATING, AttemptStatus.FAILED),
        (AttemptStatus.VALIDATING, AttemptStatus.CANCELLED),
    }
)
_TERMINAL_RUNS = frozenset({RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED})
_TERMINAL_NODES = frozenset(
    {NodeStatus.COMPLETED, NodeStatus.FAILED, NodeStatus.CANCELLED, NodeStatus.SKIPPED}
)
_TERMINAL_ATTEMPTS = frozenset(
    {
        AttemptStatus.SUCCEEDED,
        AttemptStatus.FAILED,
        AttemptStatus.CANCELLED,
        AttemptStatus.INTERRUPTED,
        AttemptStatus.UNCERTAIN,
    }
)
_RUN_EVENTS = {
    RunStatus.CREATED: EventKind.RUN_CREATED,
    RunStatus.RUNNING: EventKind.RUN_STARTED,
    RunStatus.CANCELLING: EventKind.RUN_CANCELLING,
    RunStatus.PAUSED: EventKind.RUN_PAUSED,
    RunStatus.COMPLETED: EventKind.RUN_COMPLETED,
    RunStatus.FAILED: EventKind.RUN_FAILED,
    RunStatus.CANCELLED: EventKind.RUN_CANCELLED,
}
_NODE_EVENTS = {
    NodeStatus.READY: EventKind.NODE_READY,
    NodeStatus.RUNNING: EventKind.NODE_STARTED,
    NodeStatus.VALIDATING: EventKind.NODE_VALIDATING,
    NodeStatus.COMPLETED: EventKind.NODE_COMPLETED,
    NodeStatus.FAILED: EventKind.NODE_FAILED,
    NodeStatus.SKIPPED: EventKind.NODE_SKIPPED,
    NodeStatus.CANCELLED: EventKind.NODE_CANCELLED,
    NodeStatus.SUSPENDED: EventKind.NODE_SUSPENDED,
}
_ATTEMPT_NODE_STATES = {
    AttemptStatus.RUNNING: {NodeStatus.RUNNING},
    AttemptStatus.VALIDATING: {NodeStatus.VALIDATING},
    AttemptStatus.SUCCEEDED: {NodeStatus.COMPLETED},
    AttemptStatus.FAILED: {NodeStatus.FAILED},
    AttemptStatus.CANCELLED: {NodeStatus.CANCELLED},
    AttemptStatus.INTERRUPTED: {NodeStatus.READY, NodeStatus.CANCELLED},
    AttemptStatus.UNCERTAIN: {NodeStatus.SUSPENDED},
}


def guard_run_transition(before: RunStatus, after: RunStatus) -> None:
    """Reject every run transition not explicitly supported by this slice."""
    if (before, after) not in _RUN_TRANSITIONS:
        raise StateTransitionError(f"Illegal run transition: {before} -> {after}")


def guard_node_transition(before: NodeStatus, after: NodeStatus) -> None:
    """Reject illegal node transitions, including reopening terminal nodes."""
    if (before, after) not in _NODE_TRANSITIONS:
        raise StateTransitionError(f"Illegal node transition: {before} -> {after}")


def guard_attempt_transition(before: AttemptStatus, after: AttemptStatus) -> None:
    """Reject illegal transitions, including reuse of an interrupted attempt."""
    if (before, after) not in _ATTEMPT_TRANSITIONS:
        raise StateTransitionError(f"Illegal attempt transition: {before} -> {after}")


def validate_commit(
    before: WorkflowRun | None,
    after: WorkflowRun,
    events: tuple[EventDraft, ...],
) -> None:
    """Check aggregate invariants and require exactly the resulting lifecycle events."""
    validate_snapshot(after)
    if before is None:
        if after.status != RunStatus.CREATED or after.revision != 0 or after.attempts:
            raise StateTransitionError("New runs must be CREATED at revision zero without attempts")
        if any(node.status not in {NodeStatus.PENDING, NodeStatus.READY} for node in after.nodes):
            raise StateTransitionError("A new run can contain only pending and ready nodes")
        if after.state_json != b"{}":
            raise StateTransitionError("A new run must begin with empty state")
    else:
        _validate_changes(before, after)
    expected = _required_events(before, after)
    if not expected:
        raise StateTransitionError("A commit must contain a lifecycle change")
    if len(events) != len(set(events)) or set(events) != expected:
        raise StateTransitionError("Commit events must match every lifecycle change exactly")


def validate_snapshot(run: WorkflowRun) -> None:
    """Check the internal consistency of a committed or proposed snapshot."""
    if not all((run.run_id, run.workflow_id, run.workflow_version, run.fingerprint)):
        raise StateTransitionError("Run identity and workflow version must be nonempty")
    if run.status == RunStatus.CREATED and run.attempts:
        raise StateTransitionError("Attempts cannot start before the run is RUNNING")
    node_ids = {node.node_id for node in run.nodes}
    if not node_ids or len(node_ids) != len(run.nodes) or "" in node_ids:
        raise StateTransitionError("A run must contain unique, nonempty node IDs")
    attempts = _latest_attempts(run.attempts, node_ids)
    eligible = [
        node
        for node in run.nodes
        if node.status in {NodeStatus.READY, NodeStatus.RUNNING, NodeStatus.VALIDATING}
    ]
    if len(eligible) > 1:
        raise StateTransitionError("Only one node may be eligible or active")
    suspended = [node.node_id for node in run.nodes if node.status == NodeStatus.SUSPENDED]
    if run.status in {RunStatus.CREATED, RunStatus.RUNNING}:
        if len(eligible) != 1 or run.cursor != eligible[0].node_id:
            raise StateTransitionError("An active run cursor must identify its only eligible node")
    elif run.status in _TERMINAL_RUNS:
        if run.cursor is not None or any(node.status not in _TERMINAL_NODES for node in run.nodes):
            raise StateTransitionError("A terminal run has no cursor or unfinished nodes")
    elif run.status == RunStatus.PAUSED:
        if eligible or suspended != [run.cursor]:
            raise StateTransitionError("A paused run must identify its suspended node")
    elif len(eligible) != 1 or run.cursor != eligible[0].node_id:
        raise StateTransitionError("Cancellation cursor must identify the eligible node")
    if suspended and run.status != RunStatus.PAUSED:
        raise StateTransitionError("Suspended nodes require a paused run")
    if (
        run.attempts
        and run.attempts[-1].status
        in {
            AttemptStatus.RUNNING,
            AttemptStatus.VALIDATING,
            AttemptStatus.INTERRUPTED,
            AttemptStatus.UNCERTAIN,
        }
        and run.status != RunStatus.CANCELLED
        and run.attempts[-1].node_id != run.cursor
    ):
        raise StateTransitionError("The latest unfinished node attempt must match the cursor")
    if run.cancel_requested != (run.status in {RunStatus.CANCELLING, RunStatus.CANCELLED}):
        raise StateTransitionError("Cancellation intent and run status disagree")
    if (run.output_json is not None) != (run.status == RunStatus.COMPLETED):
        raise StateTransitionError("Only a completed run has a committed output")
    if (run.failure is not None) != (run.status == RunStatus.FAILED):
        raise StateTransitionError("Only a failed run has a failure record")
    if run.status == RunStatus.COMPLETED:
        if any(node.status not in {NodeStatus.COMPLETED, NodeStatus.SKIPPED} for node in run.nodes):
            raise StateTransitionError("A completed run contains failed or cancelled work")
        if not any(node.output_json == run.output_json for node in run.nodes):
            raise StateTransitionError("Run output must reference a committed node result")
    if run.status == RunStatus.FAILED and not any(
        attempt.failure == run.failure for attempt in run.attempts
    ):
        raise StateTransitionError("Run failure must match a failed attempt")
    for node in run.nodes:
        if node.status == NodeStatus.FAILED and run.status != RunStatus.FAILED:
            raise StateTransitionError("Node failure must atomically fail the run")
        if node.status == NodeStatus.CANCELLED and not run.cancel_requested:
            raise StateTransitionError("Node cancellation requires committed cancellation intent")
        if (node.output_json is not None) != (node.status == NodeStatus.COMPLETED):
            raise StateTransitionError("Only completed nodes have committed outputs")
        attempt = attempts.get(node.node_id)
        if attempt is None:
            if node.status not in {
                NodeStatus.PENDING,
                NodeStatus.READY,
                NodeStatus.SKIPPED,
                NodeStatus.CANCELLED,
            }:
                raise StateTransitionError("Executed nodes must have an attempt")
            continue
        if (
            node.status not in _ATTEMPT_NODE_STATES[attempt.status]
            or node.output_json != attempt.output_json
        ):
            raise StateTransitionError("Node state and attempt evidence disagree")


def _latest_attempts(
    history: tuple[NodeAttempt, ...], node_ids: set[str]
) -> dict[str, NodeAttempt]:
    attempt_ids: set[str] = set()
    latest: dict[str, NodeAttempt] = {}
    for attempt in history:
        if not attempt.attempt_id or attempt.attempt_id in attempt_ids:
            raise StateTransitionError("Attempt IDs must be unique and nonempty")
        if attempt.node_id not in node_ids:
            raise StateTransitionError("An attempt must identify a declared node")
        previous = latest.get(attempt.node_id)
        if previous is None:
            if attempt.number != 1:
                raise StateTransitionError("The first attempt must be numbered one")
        elif (
            previous.status != AttemptStatus.INTERRUPTED
            or attempt.number != previous.number + 1
            or attempt.input_json != previous.input_json
        ):
            raise StateTransitionError(
                "Only interrupted attempts can be replayed with the same input"
            )
        _validate_attempt(attempt)
        attempt_ids.add(attempt.attempt_id)
        latest[attempt.node_id] = attempt
    return latest


def _validate_attempt(attempt: NodeAttempt) -> None:
    if attempt.input_json is None:
        raise StateTransitionError("Every attempt must record its input before execution")
    if (attempt.output_json is not None) != (attempt.status == AttemptStatus.SUCCEEDED):
        raise StateTransitionError("Only successful attempts have committed outputs")
    if (attempt.failure is not None) != (attempt.status == AttemptStatus.FAILED):
        raise StateTransitionError("Only failed attempts have failure records")
    if attempt.failure is not None and attempt.failure.node_id != attempt.node_id:
        raise StateTransitionError("Attempt failure must identify its node")
    if attempt.status in {AttemptStatus.VALIDATING, AttemptStatus.SUCCEEDED}:
        if attempt.candidate_json is None or attempt.candidate_state_json is None:
            raise StateTransitionError("Validation requires a complete provisional candidate")
    if attempt.status in {
        AttemptStatus.RUNNING,
        AttemptStatus.INTERRUPTED,
        AttemptStatus.UNCERTAIN,
    } and (attempt.candidate_json is not None or attempt.candidate_state_json is not None):
        raise StateTransitionError("An attempt interrupted before validation has no candidate")


def _validate_changes(before: WorkflowRun, after: WorkflowRun) -> None:
    if before.status in _TERMINAL_RUNS:
        raise StateTransitionError("Terminal runs are immutable")
    if before.status == RunStatus.PAUSED:
        raise StateTransitionError("Paused runs require a reconciliation policy")
    if after.revision != before.revision + 1:
        raise StateTransitionError("A commit must increment the revision by exactly one")
    if (
        before.run_id,
        before.workflow_id,
        before.workflow_version,
        before.fingerprint,
        before.input_json,
        tuple(node.node_id for node in before.nodes),
    ) != (
        after.run_id,
        after.workflow_id,
        after.workflow_version,
        after.fingerprint,
        after.input_json,
        tuple(node.node_id for node in after.nodes),
    ):
        raise StateTransitionError("Run identity, input, and node definitions are immutable")
    if before.status != after.status:
        guard_run_transition(before.status, after.status)
    completed_outputs: list[bytes | None] = []
    for old_node, new_node in zip(before.nodes, after.nodes, strict=True):
        if old_node.status != new_node.status:
            guard_node_transition(old_node.status, new_node.status)
            if after.status == RunStatus.CANCELLING:
                raise StateTransitionError("Cancellation intent must commit without node changes")
            if before.status == RunStatus.CANCELLING and new_node.status != NodeStatus.CANCELLED:
                raise StateTransitionError("Cancellation intent prevents further node execution")
            if new_node.status == NodeStatus.COMPLETED:
                completed_outputs.append(new_node.output_json)
        elif old_node != new_node:
            raise StateTransitionError("Node evidence may change only with its lifecycle state")
    if before.state_json != after.state_json and not completed_outputs:
        raise StateTransitionError("Workflow state changes only with committed node completion")
    if after.status == RunStatus.COMPLETED and after.output_json not in completed_outputs:
        raise StateTransitionError("Run completion must commit its final node result atomically")
    if len(after.attempts) < len(before.attempts):
        raise StateTransitionError("Attempt history cannot be removed")
    for old_attempt, new_attempt in zip(before.attempts, after.attempts, strict=False):
        _validate_attempt_change(old_attempt, new_attempt)
    for attempt in after.attempts[len(before.attempts) :]:
        if attempt.status != AttemptStatus.RUNNING:
            raise StateTransitionError("New attempts must begin RUNNING")
        if not any(
            node.node_id == attempt.node_id and node.status == NodeStatus.READY
            for node in before.nodes
        ):
            raise StateTransitionError("An attempt must start from a committed ready node")
    if before.status == RunStatus.CANCELLING and len(after.attempts) != len(before.attempts):
        raise StateTransitionError("Cancellation intent prevents new attempts")


def _validate_attempt_change(before: NodeAttempt, after: NodeAttempt) -> None:
    if before == after:
        return
    if before.status in _TERMINAL_ATTEMPTS:
        raise StateTransitionError("Terminal attempts are immutable")
    if (before.attempt_id, before.node_id, before.number, before.input_json) != (
        after.attempt_id,
        after.node_id,
        after.number,
        after.input_json,
    ):
        raise StateTransitionError("Attempt identity and input are immutable")
    guard_attempt_transition(before.status, after.status)
    if before.status == AttemptStatus.VALIDATING and (
        before.candidate_json,
        before.candidate_state_json,
    ) != (after.candidate_json, after.candidate_state_json):
        raise StateTransitionError("Provisional candidates are immutable after handler return")


def _required_events(before: WorkflowRun | None, after: WorkflowRun) -> set[EventDraft]:
    required: set[EventDraft] = set()
    if before is None or before.status != after.status:
        required.add(EventDraft(_RUN_EVENTS[after.status]))
    old_states = {} if before is None else {node.node_id: node.status for node in before.nodes}
    attempts = {attempt.node_id: attempt for attempt in after.attempts}
    for node in after.nodes:
        if node.status != old_states.get(node.node_id, NodeStatus.PENDING):
            attempt = attempts.get(node.node_id)
            kind = (
                EventKind.NODE_INTERRUPTED
                if old_states.get(node.node_id) == NodeStatus.RUNNING
                and node.status == NodeStatus.READY
                else _NODE_EVENTS[node.status]
            )
            required.add(
                EventDraft(kind, node.node_id, attempt.attempt_id if attempt is not None else None)
            )
    return required
