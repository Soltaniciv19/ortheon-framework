"""Scheduling and dispatch budgets from committed state."""

from ortheon.core.contracts.run import NodeStatus, RunStatus, WorkflowRun
from ortheon.core.contracts.workflow import CompiledWorkflow
from ortheon.core.errors import StateTransitionError


def next_node(run: WorkflowRun) -> str:
    """Select the committed sequential cursor for dispatch or validation."""
    eligible = tuple(
        node.node_id
        for node in run.nodes
        if node.status in {NodeStatus.READY, NodeStatus.VALIDATING}
    )
    if run.status is not RunStatus.RUNNING or eligible != (run.cursor,):
        raise StateTransitionError("A sequential workflow must have one eligible cursor.")
    return eligible[0]


def remaining_attempts(graph: CompiledWorkflow, run: WorkflowRun) -> int | None:
    """Count every committed start, including interrupted attempts."""
    limits = graph.workflow.limits
    return None if limits is None else max(0, limits.max_attempts - len(run.attempts))
