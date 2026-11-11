"""Validate workflow structure and compile bounded loops to distinct invocations."""

import hashlib
import inspect
import math
from collections import deque
from dataclasses import replace
from typing import cast

from pydantic import BaseModel, TypeAdapter
from pydantic.errors import PydanticInvalidForJsonSchema, PydanticSchemaGenerationError

from ortheon.core.contracts.values import encode_value
from ortheon.core.contracts.workflow import (
    CompiledWorkflow,
    Effect,
    Loop,
    NodeSpec,
    ParallelGroup,
    Workflow,
)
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
    forks, branches = _check_parallel(workflow, nodes)
    for node in nodes.values():
        _check_edges(node, nodes, workflow.terminals, forks, branches)
    successors = {node.id: node.successors for node in nodes.values()}
    if _reachable(successors, workflow.entry) != nodes.keys():
        raise GraphValidationError("All nodes must be reachable from the entry.")
    regions = _loop_regions(workflow, successors)
    for group in forks.values():
        members = {group.fork, *group.branches, group.join}
        if any(region & members and not members <= region for _, region in regions):
            raise GraphValidationError(
                "A parallel group must be entirely inside or outside a loop."
            )
    return _expand(workflow, nodes, regions)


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
    if not isinstance(node.effect, Effect):
        raise GraphValidationError("A node must declare a supported Effect.")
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


def _check_edges(
    node: NodeSpec,
    nodes: dict[str, NodeSpec],
    terminals: frozenset[str],
    forks: dict[str, ParallelGroup],
    branches: set[str],
) -> None:
    if node.id in terminals:
        if node.successors or node.router is not None:
            raise GraphValidationError("Terminal nodes cannot have successors or routers.")
    elif not node.successors:
        raise GraphValidationError("Every nonterminal node requires a successor.")
    if len(node.successors) > 1 and node.router is None and node.id not in forks:
        raise GraphValidationError(
            "Multiple successors require a router or an explicit parallel fan-out."
        )
    for successor in node.successors:
        if successor not in nodes:
            raise GraphValidationError(f"Node {node.id!r} references an unknown successor.")
        if node.id not in branches and node.output_schema is not nodes[successor].input_schema:
            raise GraphValidationError("Connected output and input schemas must match exactly.")


def _check_parallel(
    workflow: Workflow, nodes: dict[str, NodeSpec]
) -> tuple[dict[str, ParallelGroup], set[str]]:
    forks: dict[str, ParallelGroup] = {}
    branches: set[str] = set()
    joins: set[str] = set()
    incoming = _predecessors({node.id: node.successors for node in nodes.values()})
    for group in workflow.parallel_groups:
        members = {group.fork, *group.branches, group.join}
        if len(group.branches) < 2 or len(members) != len(group.branches) + 2:
            raise GraphValidationError(
                "A parallel group requires distinct fork, branches and join."
            )
        if (
            not members <= nodes.keys()
            or group.fork in forks
            or group.join in joins
            or branches & members
            or set(group.branches) & (forks.keys() | joins)
            or workflow.entry in {*group.branches, group.join}
        ):
            raise GraphValidationError(
                "Parallel groups may only share a join and a subsequent fork."
            )
        fork = nodes[group.fork]
        if fork.successors != group.branches or fork.router is not None:
            raise GraphValidationError(
                "A fork must declare its branches in order without a router."
            )
        if incoming[group.join] != set(group.branches) or any(
            incoming[branch] != {group.fork}
            or nodes[branch].successors != (group.join,)
            or nodes[branch].router is not None
            for branch in group.branches
        ):
            raise GraphValidationError("Each parallel branch must connect only its fork and join.")
        keys = {key for branch in group.branches for key in nodes[branch].state_keys}
        if group.state_reducers.keys() - keys or any(
            not callable(reducer) or _is_async(reducer)
            for reducer in (group.reduce_outputs, *group.state_reducers.values())
        ):
            raise GraphValidationError(
                "Parallel reducers must be synchronous and use declared keys."
            )
        forks[group.fork] = group
        joins.add(group.join)
        branches.update(group.branches)
    return forks, branches


def _predecessors(successors: dict[str, tuple[str, ...]]) -> dict[str, set[str]]:
    incoming: dict[str, set[str]] = {node_id: set() for node_id in successors}
    for node_id, targets in successors.items():
        for target in targets:
            if target in incoming:
                incoming[target].add(node_id)
    return incoming


def _reachable(edges: dict[str, tuple[str, ...]] | dict[str, set[str]], start: str) -> set[str]:
    visited = {start}
    pending = [start]
    while pending:
        for target in edges[pending.pop()]:
            if target not in visited:
                visited.add(target)
                pending.append(target)
    return visited


def _loop_regions(
    workflow: Workflow, successors: dict[str, tuple[str, ...]]
) -> list[tuple[Loop, set[str]]]:
    forward = successors.copy()
    for loop in workflow.loops:
        if (
            type(loop.max_iterations) is not int
            or loop.max_iterations < 1
            or loop.entry not in forward.get(loop.repeat_from, ())
        ):
            raise GraphValidationError(
                "A bounded loop requires a unique back edge and positive limit."
            )
        forward[loop.repeat_from] = tuple(
            target for target in forward[loop.repeat_from] if target != loop.entry
        )
    _check_dag(forward)
    incoming = _predecessors(forward)
    regions: list[tuple[Loop, set[str]]] = []
    used: set[str] = set()
    for loop in workflow.loops:
        reachable = _reachable(forward, loop.entry)
        if loop.repeat_from not in reachable or not reachable & workflow.terminals:
            raise GraphValidationError("A loop needs a forward path to its back edge and an exit.")
        region = reachable & _reachable(incoming, loop.repeat_from)
        if (
            region & used
            or workflow.entry in region - {loop.entry}
            or any(incoming[node_id] - region for node_id in region - {loop.entry})
        ):
            raise GraphValidationError("Loops must be disjoint and entered through their entry.")
        used.update(region)
        regions.append((loop, region))
    return regions


def _check_dag(successors: dict[str, tuple[str, ...]]) -> None:
    indegree = dict.fromkeys(successors, 0)
    for targets in successors.values():
        for successor in targets:
            indegree[successor] += 1
    pending = deque(node_id for node_id, count in indegree.items() if count == 0)
    visited = 0
    while pending:
        visited += 1
        for successor in successors[pending.popleft()]:
            indegree[successor] -= 1
            if indegree[successor] == 0:
                pending.append(successor)
    if visited != len(successors):
        raise GraphValidationError("Workflow cycles require an explicitly bounded back edge.")


def _iteration_id(node_id: str, iteration: int) -> str:
    return node_id if iteration == 1 else f"{node_id}#{iteration}"


def _expand(
    workflow: Workflow, nodes: dict[str, NodeSpec], regions: list[tuple[Loop, set[str]]]
) -> CompiledWorkflow:
    loops = {node_id: (loop, region) for loop, region in regions for node_id in region}
    groups = {group.fork: group for group in workflow.parallel_groups}
    invocations: dict[str, NodeSpec] = {}
    routes: dict[tuple[str, str], str | None] = {}
    forks: dict[str, ParallelGroup] = {}
    joins: dict[str, ParallelGroup] = {}
    for node_id, node in nodes.items():
        loop, region = loops.get(node_id, (None, set()))
        for iteration in range(1, (loop.max_iterations if loop else 1) + 1):
            invocation = _iteration_id(node_id, iteration)
            if invocation in invocations:
                raise GraphValidationError("A generated loop invocation conflicts with a node ID.")
            invocations[invocation] = node
            for target in node.successors:
                if loop and (node_id, target) == (loop.repeat_from, loop.entry):
                    routes[invocation, target] = (
                        _iteration_id(target, iteration + 1)
                        if iteration < loop.max_iterations
                        else None
                    )
                else:
                    routes[invocation, target] = _iteration_id(
                        target, iteration if target in region else 1
                    )
            if node_id in groups:
                group = groups[node_id]
                compiled = replace(
                    group,
                    fork=invocation,
                    branches=tuple(_iteration_id(branch, iteration) for branch in group.branches),
                    join=_iteration_id(group.join, iteration),
                )
                forks[invocation] = joins[compiled.join] = compiled
    return CompiledWorkflow(workflow, invocations, _fingerprint(workflow), routes, forks, joins)


def _fingerprint(workflow: Workflow) -> str:
    definition: dict[str, object] = {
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
    if workflow.loops:
        definition["loops"] = [
            list(loop)
            for loop in sorted(
                (loop.entry, loop.repeat_from, loop.max_iterations) for loop in workflow.loops
            )
        ]
    if workflow.parallel_groups:
        definition["parallel_groups"] = [
            [group.fork, list(group.branches), group.join, sorted(group.state_reducers)]
            for group in sorted(workflow.parallel_groups, key=lambda group: group.fork)
        ]
    if workflow.limits is not None:
        definition["limits"] = [workflow.limits.max_attempts, workflow.limits.max_parallelism]
    return hashlib.sha256(encode_value(definition)).hexdigest()
