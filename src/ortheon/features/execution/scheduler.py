"""Scheduling from committed state for a single selected path."""

from ortheon.core.contracts.run import NodeStatus, RunStatus, WorkflowRun
from ortheon.core.contracts.workflow import CompiledWorkflow, NodeSpec
from ortheon.core.errors import StateTransitionError


def next_node(graph: CompiledWorkflow, run: WorkflowRun) -> NodeSpec:
    """Select the one ready cursor; never dispatch from an uncommitted candidate."""
    ready = tuple(node.node_id for node in run.nodes if node.status is NodeStatus.READY)
    if run.status is not RunStatus.RUNNING or ready != (run.cursor,):
        raise StateTransitionError("A running workflow must have one ready cursor.")
    return graph.nodes[ready[0]]
