"""Join inputs and state from validated, committed branch results."""

from typing import cast

from ortheon.core.contracts.run import WorkflowRun
from ortheon.core.contracts.values import (
    JsonValue,
    decode_typed,
    decode_value,
    encode_value,
    validate_value,
)
from ortheon.core.contracts.workflow import CompiledWorkflow, ParallelGroup
from ortheon.core.errors import ValueEncodingError


def join_inputs(run: WorkflowRun, group: ParallelGroup) -> bytes:
    """Snapshot the branch results in declaration order before running reducers."""
    outputs = {node.node_id: node.output_json for node in run.nodes}
    values: list[JsonValue] = []
    for branch in group.branches:
        payload = outputs[branch]
        assert payload is not None
        values.append(decode_value(payload))
    return encode_value(values)


def reduce_join_input(graph: CompiledWorkflow, group: ParallelGroup, bundle: bytes) -> bytes:
    """Apply the output reducer to detached typed values and validate the join input."""
    inputs = cast(list[JsonValue], decode_value(bundle))
    outputs = tuple(
        decode_typed(cast(type[object], graph.nodes[branch].output_schema), encode_value(value))
        for branch, value in zip(group.branches, inputs, strict=True)
    )
    return encode_value(
        validate_value(
            cast(type[object], graph.nodes[group.join].input_schema),
            group.reduce_outputs(outputs),
        )
    )


def merge_join_state(run: WorkflowRun, group: ParallelGroup) -> bytes:
    """Reduce collisions on a detached copy of the state at the fork boundary."""
    state = cast(dict[str, JsonValue], decode_value(run.state_json))
    latest = {attempt.node_id: attempt for attempt in run.attempts}
    replacements: dict[str, list[JsonValue]] = {}
    for branch in group.branches:
        updates = latest[branch].candidate_state_json
        assert updates is not None
        for key, value in cast(dict[str, JsonValue], decode_value(updates)).items():
            replacements.setdefault(key, []).append(value)
    for key, values in replacements.items():
        if len(values) == 1:
            state[key] = values[0]
        elif key in group.state_reducers:
            state[key] = group.state_reducers[key](tuple(values))
        else:
            raise ValueEncodingError(f"Parallel state key {key!r} requires a reducer.")
    return encode_value(state)
