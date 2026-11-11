"""Compilation for sequential and single-choice conditional graphs."""

import hashlib
import inspect
import math
from collections import deque
from typing import cast

from pydantic import BaseModel, TypeAdapter
from pydantic.errors import PydanticInvalidForJsonSchema, PydanticSchemaGenerationError

from ortheon.core.contracts.values import encode_value
from ortheon.core.contracts.workflow import CompiledWorkflow, Effect, NodeSpec, Workflow
from ortheon.core.errors import GraphValidationError


def compile_workflow(workflow: Workflow) -> CompiledWorkflow:
    """Check graph structure and schema bindings before allocating a run.

    Edges bind the complete upstream output to the downstream input. Schema
    classes must match exactly; explicit conversion nodes handle type changes.
    """
    if (
        not isinstance(workflow.id, str)
        or not workflow.id
        or not isinstance(workflow.version, str)
        or not workflow.version
    ):
        raise GraphValidationError("Workflow ID and version must be nonempty.")
    if not workflow.nodes:
        raise GraphValidationError("A workflow must contain at least one node.")
    nodes: dict[str, NodeSpec] = {}
    for node in workflow.nodes:
        if not isinstance(node.id, str) or not node.id or node.id in nodes:
            raise GraphValidationError("Node IDs must be nonempty and unique.")
        _check_node(node)
        nodes[node.id] = node
    if workflow.entry not in nodes:
        raise GraphValidationError("The entry node must exist.")
    if not workflow.terminals or not workflow.terminals <= nodes.keys():
        raise GraphValidationError(
            "At least one terminal is required, and all terminals must exist."
        )
    _check_schema(workflow.input_schema)
    if workflow.input_schema is not nodes[workflow.entry].input_schema:
        raise GraphValidationError("Workflow and entry input schemas must match exactly.")
    for node in nodes.values():
        _check_edges(node, nodes, workflow.terminals)
    _check_dag(nodes)
    reachable = {workflow.entry}
    pending = [workflow.entry]
    while pending:
        for successor in nodes[pending.pop()].successors:
            if successor not in reachable:
                reachable.add(successor)
                pending.append(successor)
    if reachable != nodes.keys():
        raise GraphValidationError("All nodes must be reachable from the entry.")
    return CompiledWorkflow(workflow, nodes, _fingerprint(workflow))


def _check_schema(schema: object) -> None:
    if schema not in (int, float, str, bool, type(None)) and not (
        isinstance(schema, type) and issubclass(schema, BaseModel)
    ):
        raise GraphValidationError("Schemas must be scalar types or Pydantic model classes.")
    try:
        TypeAdapter(cast(type[object], schema)).json_schema()
    except (PydanticSchemaGenerationError, PydanticInvalidForJsonSchema) as exc:
        raise GraphValidationError("Schema must support JSON representation.") from exc


def _is_async(call: object) -> bool:
    return inspect.iscoroutinefunction(call) or (
        callable(call) and inspect.iscoroutinefunction(call.__call__)
    )


def _check_node(node: NodeSpec) -> None:
    if not _is_async(node.handler):
        raise GraphValidationError(f"Node {node.id!r} requires an async handler.")
    if node.effect is not Effect.PURE:
        raise GraphValidationError("Only explicitly pure handlers are supported in this slice.")
    if node.timeout is not None and (
        isinstance(node.timeout, bool) or not math.isfinite(node.timeout) or node.timeout < 0
    ):
        raise GraphValidationError("Node timeout must be finite and nonnegative.")
    if len(node.successors) != len(set(node.successors)):
        raise GraphValidationError(f"Node {node.id!r} repeats a successor.")
    if any(not isinstance(key, str) or not key for key in node.state_keys):
        raise GraphValidationError("Declared state keys must be nonempty strings.")
    for callback in (*node.preconditions, *node.postconditions):
        if not callable(callback) or _is_async(callback):
            raise GraphValidationError("Preconditions and postconditions must be synchronous.")
    if node.router is not None and (not callable(node.router) or _is_async(node.router)):
        raise GraphValidationError("Routers must be synchronous.")
    _check_schema(node.input_schema)
    _check_schema(node.output_schema)


def _check_edges(node: NodeSpec, nodes: dict[str, NodeSpec], terminals: frozenset[str]) -> None:
    if node.id in terminals:
        if node.successors or node.router is not None:
            raise GraphValidationError("Terminal nodes cannot have successors or routers.")
    elif not node.successors:
        raise GraphValidationError("Every nonterminal node requires a successor.")
    if len(node.successors) > 1 and node.router is None:
        raise GraphValidationError(
            "Multiple successors require a router; parallel fan-out is unsupported."
        )
    for successor in node.successors:
        if successor not in nodes:
            raise GraphValidationError(f"Node {node.id!r} references an unknown successor.")
        if node.output_schema is not nodes[successor].input_schema:
            raise GraphValidationError("Connected output and input schemas must match exactly.")


def _check_dag(nodes: dict[str, NodeSpec]) -> None:
    indegree = dict.fromkeys(nodes, 0)
    for node in nodes.values():
        for successor in node.successors:
            indegree[successor] += 1
    pending = deque(node_id for node_id, count in indegree.items() if count == 0)
    visited = 0
    while pending:
        visited += 1
        for successor in nodes[pending.popleft()].successors:
            indegree[successor] -= 1
            if indegree[successor] == 0:
                pending.append(successor)
    if visited != len(nodes):
        raise GraphValidationError("Workflow cycles are unsupported.")


def _fingerprint(workflow: Workflow) -> str:
    definition = {
        "id": workflow.id,
        "version": workflow.version,
        "entry": workflow.entry,
        "terminals": sorted(workflow.terminals),
        "input_schema": TypeAdapter(workflow.input_schema).json_schema(),
        "nodes": [
            {
                "id": node.id,
                "input_schema": TypeAdapter(cast(type[object], node.input_schema)).json_schema(),
                "output_schema": TypeAdapter(cast(type[object], node.output_schema)).json_schema(),
                "successors": list(node.successors),
                "has_router": node.router is not None,
                "preconditions": len(node.preconditions),
                "postconditions": len(node.postconditions),
                "state_keys": sorted(node.state_keys),
                "effect": node.effect.value,
                "timeout": node.timeout,
            }
            for node in sorted(workflow.nodes, key=lambda node: node.id)
        ],
    }
    return hashlib.sha256(encode_value(definition)).hexdigest()
