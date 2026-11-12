"""Deterministic assertions about committed workflow records."""

from collections.abc import Callable
from dataclasses import dataclass
from itertools import pairwise

from ortheon.core.contracts.run import EvidenceKind, NodeStatus, RunStatus, StoredRun
from ortheon.core.contracts.values import decode_value, encode_value


@dataclass(frozen=True, slots=True)
class RunCheck:
    """A named, synchronous predicate that reads a committed run."""

    name: str
    predicate: Callable[[StoredRun], bool]


def expect_status(status: RunStatus) -> RunCheck:
    """Check the committed run status."""
    return RunCheck("run_status", lambda run: run.snapshot.status is status)


def expect_output(expected: object) -> RunCheck:
    """Check the canonical JSON output, including an explicitly committed null."""
    expected_json = encode_value(expected)
    return RunCheck("run_output", lambda run: run.snapshot.output_json == expected_json)


def expect_node_status(node_id: str, status: NodeStatus) -> RunCheck:
    """Check one invocation by its exact ID, including a loop suffix if present."""

    def matches(run: StoredRun) -> bool:
        return any(node.node_id == node_id and node.status is status for node in run.snapshot.nodes)

    return RunCheck(f"node_status:{node_id}", matches)


def expect_tool_success(tool_name: str, *, node_id: str | None = None) -> RunCheck:
    """Require a committed receipt for a named tool, optionally on one node invocation."""

    def has_receipt(run: StoredRun) -> bool:
        for attempt in run.snapshot.attempts:
            if node_id is not None and attempt.node_id != node_id:
                continue
            for intent, outcome in pairwise(attempt.evidence):
                if (
                    intent.kind is EvidenceKind.TOOL_INTENT
                    and outcome.kind is EvidenceKind.TOOL_SUCCEEDED
                    and intent.call_id == outcome.call_id
                    and intent.payload_json is not None
                ):
                    payload = decode_value(intent.payload_json)
                    if isinstance(payload, dict) and payload.get("name") == tool_name:
                        return True
        return False

    name = f"tool_success:{tool_name!r}"
    if node_id is not None:
        name = f"{name}@{node_id!r}"
    return RunCheck(name, has_receipt)
