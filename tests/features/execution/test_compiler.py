from collections.abc import Awaitable, Callable
from dataclasses import FrozenInstanceError, replace
from types import MappingProxyType
from typing import cast

import pytest
from pydantic import BaseModel, ConfigDict, Field

from ortheon.core.contracts.values import decode_typed, decode_value, encode_value
from ortheon.core.contracts.workflow import (
    ExecutionContext,
    Node,
    NodeResult,
    Workflow,
)
from ortheon.core.errors import (
    ContractError,
    GraphValidationError,
    InputValidationError,
    OutputValidationError,
    RoutingError,
    ValueEncodingError,
)
from ortheon.features.execution.compiler import compile_workflow


async def identity(value: int, context: ExecutionContext) -> NodeResult[int]:
    return NodeResult(value)


def linear_workflow() -> Workflow:
    return Workflow(
        "linear",
        (
            Node("first", identity, int, int, successors=("second",)),
            Node("second", identity, int, int, successors=("last",)),
            Node("last", identity, int, int),
        ),
        "first",
        frozenset({"last"}),
        int,
    )


def test_compiles_linear_graph_with_stable_structural_fingerprint() -> None:
    workflow = linear_workflow()
    compiled = compile_workflow(workflow)
    assert tuple(compiled.nodes) == ("first", "second", "last")
    assert isinstance(compiled.nodes, MappingProxyType)
    assert compiled.fingerprint == compile_workflow(workflow).fingerprint
    assert compiled.fingerprint != compile_workflow(replace(workflow, version="2")).fingerprint
    assert (
        compiled.fingerprint
        == compile_workflow(replace(workflow, nodes=tuple(reversed(workflow.nodes)))).fingerprint
    )


def test_compiles_branches_converging_without_a_parallel_join() -> None:
    workflow = Workflow(
        "branch",
        (
            Node(
                "choose", identity, int, int, successors=("left", "right"), router=lambda n: "left"
            ),
            Node("left", identity, int, int, successors=("finish",)),
            Node("right", identity, int, int, successors=("finish",)),
            Node("finish", identity, int, int),
        ),
        "choose",
        frozenset({"finish"}),
        int,
    )
    assert compile_workflow(workflow).nodes["choose"].select_successor(3) == "left"


@pytest.mark.parametrize(
    "workflow,match",
    [
        (replace(linear_workflow(), id=""), "ID and version"),
        (replace(linear_workflow(), version=""), "ID and version"),
        (replace(linear_workflow(), nodes=()), "at least one node"),
        (replace(linear_workflow(), nodes=linear_workflow().nodes * 2), "unique"),
        (replace(linear_workflow(), entry="unknown"), "entry node"),
        (replace(linear_workflow(), terminals=frozenset()), "terminal"),
        (replace(linear_workflow(), terminals=frozenset({"unknown"})), "terminal"),
        (replace(linear_workflow(), terminals=frozenset({"first", "last"})), "Terminal"),
        (replace(linear_workflow(), input_schema=str), "entry input schemas"),
        (replace(linear_workflow(), input_schema=dict), "scalar types"),
        (
            replace(linear_workflow(), nodes=(Node("first", identity, int, int),)),
            "terminals must exist",
        ),
    ],
)
def test_rejects_invalid_workflow_structure(workflow: Workflow, match: str) -> None:
    with pytest.raises(GraphValidationError, match=match):
        compile_workflow(workflow)


@pytest.mark.parametrize(
    "first,match",
    [
        (Node("first", identity, int, int), "nonterminal"),
        (Node("first", identity, int, int, successors=("missing",)), "unknown successor"),
        (Node("first", identity, int, int, successors=("second", "second")), "repeats"),
        (Node("first", identity, int, int, successors=("second", "last")), "parallel fan-out"),
        (Node("first", identity, int, int, successors=("last",)), "reachable"),
        (Node("first", identity, int, int, successors=("second",), timeout=-1), "timeout"),
        (
            Node("first", identity, int, int, successors=("second",), timeout=float("nan")),
            "timeout",
        ),
        (
            Node("first", identity, int, int, successors=("second",), timeout=float("inf")),
            "timeout",
        ),
        (
            Node("first", identity, int, int, successors=("second",), state_keys=frozenset({""})),
            "keys",
        ),
    ],
)
def test_rejects_invalid_nodes(first: Node[int, int], match: str) -> None:
    workflow = linear_workflow()
    with pytest.raises(GraphValidationError, match=match):
        compile_workflow(replace(workflow, nodes=(first, *workflow.nodes[1:])))


def test_rejects_cycle_even_when_a_terminal_is_reachable() -> None:
    workflow = linear_workflow()
    middle = Node(
        "second", identity, int, int, successors=("first", "last"), router=lambda value: "last"
    )
    with pytest.raises(GraphValidationError, match="cycles"):
        compile_workflow(replace(workflow, nodes=(workflow.nodes[0], middle, workflow.nodes[2])))


def test_rejects_incompatible_edge_schema() -> None:
    async def stringify(value: str, context: ExecutionContext) -> NodeResult[int]:
        return NodeResult(len(value))

    workflow = linear_workflow()
    middle = Node("second", stringify, str, int, successors=("last",))
    with pytest.raises(GraphValidationError, match="Connected output"):
        compile_workflow(replace(workflow, nodes=(workflow.nodes[0], middle, workflow.nodes[2])))


def test_rejects_sync_handler() -> None:
    handler = cast(
        Callable[[int, ExecutionContext], Awaitable[NodeResult[int]]],
        lambda value, context: NodeResult(value),
    )
    node = Node("node", handler, int, int)
    with pytest.raises(GraphValidationError, match="async handler"):
        compile_workflow(Workflow("sync", (node,), "node", frozenset({"node"}), int))


def test_accepts_async_callable_handler_and_zero_timeout() -> None:
    class Echo:
        async def __call__(self, value: int, context: ExecutionContext) -> NodeResult[int]:
            return NodeResult(value)

    node = Node("node", Echo(), int, int, timeout=0)
    assert compile_workflow(Workflow("callable", (node,), "node", frozenset({"node"}), int))


def test_definitions_are_frozen() -> None:
    workflow = linear_workflow()
    with pytest.raises(FrozenInstanceError):
        workflow.__setattr__("entry", "last")
    with pytest.raises(FrozenInstanceError):
        workflow.nodes[0].__setattr__("id", "changed")


def test_scalar_validation_is_strict_and_route_is_constrained() -> None:
    node = Node("node", identity, int, int, successors=("done",), router=lambda value: "missing")
    for invalid in ("1", True, 1.5):
        with pytest.raises(InputValidationError):
            node.validate_input(invalid)
        with pytest.raises(OutputValidationError):
            node.validate_output(invalid)
    with pytest.raises(RoutingError, match="undeclared"):
        node.select_successor(1)


class Counter(BaseModel):
    model_config = ConfigDict(extra="forbid")
    count: int = Field(ge=0)


async def counter_identity(value: Counter, context: ExecutionContext) -> NodeResult[Counter]:
    return NodeResult(value)


def test_revalidates_untrusted_model_instances() -> None:
    node = Node("counter", counter_identity, Counter, Counter)
    bad = Counter.model_construct(count=-1)
    with pytest.raises(InputValidationError):
        node.validate_input(bad)
    with pytest.raises(OutputValidationError):
        node.validate_output(bad)
    validated = node.validate_input({"count": 2})
    assert validated == Counter(count=2)
    assert decode_typed(Counter, encode_value(validated)) == validated


def test_invalid_model_fields_do_not_leak_through_serialization_warnings(
    recwarn: pytest.WarningsRecorder,
) -> None:
    node = Node("counter", counter_identity, Counter, Counter)
    invalid = Counter.model_construct(count="private-value")
    with pytest.raises(OutputValidationError):
        node.validate_output(invalid)
    encode_value(invalid)
    assert not recwarn.list


def test_gates_and_router_cannot_mutate_validated_candidate() -> None:
    def mutate(value: Counter) -> bool:
        value.count = -1
        return True

    def route(value: Counter) -> str:
        value.count = -2
        return "done"

    node = Node(
        "counter",
        counter_identity,
        Counter,
        Counter,
        successors=("done",),
        preconditions=(mutate,),
        postconditions=(mutate,),
        router=route,
    )
    candidate = Counter(count=3)
    node.check_preconditions(candidate)
    node.check_postconditions(candidate)
    assert node.select_successor(candidate) == "done"
    assert candidate.count == 3


def test_conditions_reject_failed_gate() -> None:
    node = Node(
        "node",
        identity,
        int,
        int,
        preconditions=(lambda n: n > 0,),
        postconditions=(lambda n: n < 0,),
    )
    with pytest.raises(ContractError, match="Precondition"):
        node.check_preconditions(0)
    with pytest.raises(ContractError, match="Postcondition"):
        node.check_postconditions(0)


@pytest.mark.parametrize("invalid", [float("nan"), float("inf"), {1: "value"}, object(), (1, 2)])
def test_snapshot_rejects_non_json_values(invalid: object) -> None:
    with pytest.raises(ValueEncodingError, match="finite JSON"):
        encode_value(invalid)


def test_snapshot_detaches_nested_values_and_is_canonical() -> None:
    value = {"nested": [1, {"x": True}], "text": "é"}
    payload = encode_value(value)
    assert decode_value(payload) == value
    assert encode_value({"text": "é", "nested": [1, {"x": True}]}) == payload
    value["nested"] = []
    assert decode_value(payload) != value
