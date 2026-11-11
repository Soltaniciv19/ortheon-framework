import pytest

from ortheon.core.contracts.run import AttemptStatus, NodeStatus, RunStatus
from ortheon.core.errors import StateTransitionError
from ortheon.core.state_machine import (
    guard_attempt_transition,
    guard_node_transition,
    guard_run_transition,
)


def test_success_requires_validation_before_completion() -> None:
    guard_run_transition(RunStatus.CREATED, RunStatus.RUNNING)
    guard_node_transition(NodeStatus.PENDING, NodeStatus.READY)
    guard_node_transition(NodeStatus.READY, NodeStatus.RUNNING)
    guard_node_transition(NodeStatus.RUNNING, NodeStatus.VALIDATING)
    guard_attempt_transition(AttemptStatus.RUNNING, AttemptStatus.VALIDATING)
    guard_node_transition(NodeStatus.VALIDATING, NodeStatus.COMPLETED)
    guard_attempt_transition(AttemptStatus.VALIDATING, AttemptStatus.SUCCEEDED)
    guard_run_transition(RunStatus.RUNNING, RunStatus.COMPLETED)
    with pytest.raises(StateTransitionError):
        guard_node_transition(NodeStatus.RUNNING, NodeStatus.COMPLETED)
    with pytest.raises(StateTransitionError):
        guard_attempt_transition(AttemptStatus.RUNNING, AttemptStatus.SUCCEEDED)


@pytest.mark.parametrize("status", [RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED])
def test_terminal_run_cannot_transition(status: RunStatus) -> None:
    for target in RunStatus:
        with pytest.raises(StateTransitionError):
            guard_run_transition(status, target)


@pytest.mark.parametrize(
    "status", [NodeStatus.COMPLETED, NodeStatus.FAILED, NodeStatus.SKIPPED, NodeStatus.CANCELLED]
)
def test_terminal_node_cannot_transition(status: NodeStatus) -> None:
    for target in NodeStatus:
        with pytest.raises(StateTransitionError):
            guard_node_transition(status, target)


@pytest.mark.parametrize(
    "status", [AttemptStatus.SUCCEEDED, AttemptStatus.FAILED, AttemptStatus.CANCELLED]
)
def test_terminal_attempt_cannot_transition(status: AttemptStatus) -> None:
    for target in AttemptStatus:
        with pytest.raises(StateTransitionError):
            guard_attempt_transition(status, target)


def test_cancellation_intent_precedes_cancelled_status() -> None:
    with pytest.raises(StateTransitionError):
        guard_run_transition(RunStatus.RUNNING, RunStatus.CANCELLED)
    guard_run_transition(RunStatus.RUNNING, RunStatus.CANCELLING)
    guard_node_transition(NodeStatus.RUNNING, NodeStatus.CANCELLED)
    guard_attempt_transition(AttemptStatus.RUNNING, AttemptStatus.CANCELLED)
    guard_run_transition(RunStatus.CANCELLING, RunStatus.CANCELLED)


@pytest.mark.parametrize("status", [NodeStatus.RUNNING, NodeStatus.VALIDATING])
def test_execution_and_validation_can_fail(status: NodeStatus) -> None:
    guard_node_transition(status, NodeStatus.FAILED)
    guard_run_transition(RunStatus.RUNNING, RunStatus.FAILED)
