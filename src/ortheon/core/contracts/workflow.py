"""Immutable workflow definitions and typed handler contracts."""

from collections.abc import Awaitable, Callable, Mapping
from copy import deepcopy
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import Protocol, cast

from pydantic import ValidationError

from ortheon.core.contracts.run import AttemptEvidence
from ortheon.core.contracts.values import (
    JsonValue,
    validate_value,
)
from ortheon.core.errors import (
    ContractError,
    InputValidationError,
    OutputValidationError,
    RoutingError,
)


class Effect(StrEnum):
    """Declare whether replay could repeat an external effect."""

    PURE = "pure"
    EXTERNAL = "external"


@dataclass(frozen=True, slots=True)
class ExecutionContext:
    """Invocation identity and an isolated snapshot of committed workflow state."""

    run_id: str
    node_id: str
    attempt_id: str
    state: Mapping[str, JsonValue]
    _publish_evidence: Callable[[AttemptEvidence], Awaitable[None]] | None = field(
        default=None, kw_only=True, repr=False, compare=False
    )

    async def record_evidence(self, record: AttemptEvidence) -> None:
        """Append evidence through the engine while this invocation is active."""
        if self._publish_evidence is None:
            raise ContractError("Evidence requires an active runtime invocation.")
        await self._publish_evidence(record)


@dataclass(frozen=True, slots=True)
class NodeResult[T]:
    """Candidate output and declared top-level state replacements, pending validation."""

    output: T
    state_updates: Mapping[str, JsonValue] = field(default_factory=dict)


class NodeSpec(Protocol):
    """Type-erased boundary for a graph containing differently typed nodes."""

    @property
    def id(self) -> str: ...

    @property
    def input_schema(self) -> object: ...

    @property
    def output_schema(self) -> object: ...

    @property
    def effect(self) -> Effect: ...

    @property
    def timeout(self) -> float | None: ...

    @property
    def successors(self) -> tuple[str, ...]: ...

    @property
    def state_keys(self) -> frozenset[str]: ...

    @property
    def handler(self) -> object: ...

    @property
    def router(self) -> object: ...

    @property
    def preconditions(self) -> tuple[object, ...]: ...

    @property
    def postconditions(self) -> tuple[object, ...]: ...

    def validate_input(self, value: object) -> object: ...

    def check_preconditions(self, value: object) -> None: ...

    async def invoke(self, value: object, context: ExecutionContext) -> NodeResult[object]: ...

    def validate_output(self, value: object) -> object: ...

    def check_postconditions(self, value: object) -> None: ...

    def select_successor(self, value: object) -> str | None: ...


@dataclass(frozen=True, slots=True)
class Node[I, O]:
    """An async operation with strict schemas and optional deterministic gates.

    A router selects one of ``successors``. A nonterminal node without a router
    has one successor or serves as a declared parallel fork. The caller declares
    whether replay could repeat an external effect.
    """

    id: str
    handler: Callable[[I, ExecutionContext], Awaitable[NodeResult[O]]]
    input_schema: type[I]
    output_schema: type[O]
    effect: Effect = field(default=Effect.PURE, kw_only=True)
    timeout: float | None = field(default=None, kw_only=True)
    successors: tuple[str, ...] = field(default=(), kw_only=True)
    router: Callable[[O], str] | None = field(default=None, kw_only=True)
    preconditions: tuple[Callable[[I], bool], ...] = field(default=(), kw_only=True)
    postconditions: tuple[Callable[[O], bool], ...] = field(default=(), kw_only=True)
    state_keys: frozenset[str] = field(default=frozenset(), kw_only=True)

    def __post_init__(self) -> None:
        object.__setattr__(self, "successors", tuple(self.successors))
        object.__setattr__(self, "preconditions", tuple(self.preconditions))
        object.__setattr__(self, "postconditions", tuple(self.postconditions))
        object.__setattr__(self, "state_keys", frozenset(self.state_keys))

    def validate_input(self, value: object) -> object:
        """Validate node input without accepting coercions."""
        try:
            return validate_value(self.input_schema, value)
        except ValidationError as exc:
            raise InputValidationError(f"Input validation failed for node {self.id!r}.") from exc

    def check_preconditions(self, value: object) -> None:
        """Apply input gates without allowing callbacks to mutate handler input."""
        for condition in self.preconditions:
            if condition(cast(I, deepcopy(value))) is not True:
                raise ContractError(f"Precondition failed for node {self.id!r}.")

    async def invoke(self, value: object, context: ExecutionContext) -> NodeResult[object]:
        """Invoke the handler after the engine has validated its input."""
        return cast(NodeResult[object], await self.handler(cast(I, value), context))

    def validate_output(self, value: object) -> object:
        """Validate a handler candidate before any successful state transition."""
        try:
            return validate_value(self.output_schema, value)
        except ValidationError as exc:
            raise OutputValidationError(f"Output validation failed for node {self.id!r}.") from exc

    def check_postconditions(self, value: object) -> None:
        """Apply output gates to detached values, preserving the validated candidate."""
        for condition in self.postconditions:
            if condition(cast(O, deepcopy(value))) is not True:
                raise ContractError(f"Postcondition failed for node {self.id!r}.")

    def select_successor(self, value: object) -> str | None:
        """Choose one declared successor; terminal nodes have no successor."""
        if self.router is None:
            return self.successors[0] if self.successors else None
        selected = self.router(cast(O, deepcopy(value)))
        if selected not in self.successors:
            raise RoutingError(f"Router selected an undeclared successor for node {self.id!r}.")
        return selected


@dataclass(frozen=True, slots=True)
class ParallelGroup:
    """Run the declared branches concurrently and reduce results in declaration order."""

    fork: str
    branches: tuple[str, ...]
    join: str
    reduce_outputs: Callable[[tuple[object, ...]], object]
    state_reducers: Mapping[str, Callable[[tuple[JsonValue, ...]], JsonValue]] = field(
        default_factory=dict, kw_only=True
    )

    def __post_init__(self) -> None:
        object.__setattr__(self, "branches", tuple(self.branches))
        object.__setattr__(self, "state_reducers", MappingProxyType(dict(self.state_reducers)))


@dataclass(frozen=True, slots=True)
class Loop:
    """Allow a back edge from ``repeat_from`` to ``entry`` up to a total iteration limit."""

    entry: str
    repeat_from: str
    max_iterations: int


@dataclass(frozen=True, slots=True)
class RunLimits:
    """Bound handler dispatches (including replays) and concurrent parallel branches."""

    max_attempts: int
    max_parallelism: int = 4

    def __post_init__(self) -> None:
        for count in (self.max_attempts, self.max_parallelism):
            if type(count) is not int or count < 1:
                raise ValueError("Run limits must be positive integers.")


@dataclass(frozen=True, slots=True)
class Workflow:
    """A versioned single-entry graph with optional parallel groups and bounded loops."""

    id: str
    nodes: tuple[NodeSpec, ...]
    entry: str
    terminals: frozenset[str]
    input_schema: type[object]
    version: str = "1"
    parallel_groups: tuple[ParallelGroup, ...] = field(default=(), kw_only=True)
    loops: tuple[Loop, ...] = field(default=(), kw_only=True)
    limits: RunLimits | None = field(default=None, kw_only=True)

    def __post_init__(self) -> None:
        object.__setattr__(self, "nodes", tuple(self.nodes))
        object.__setattr__(self, "terminals", frozenset(self.terminals))
        object.__setattr__(self, "parallel_groups", tuple(self.parallel_groups))
        object.__setattr__(self, "loops", tuple(self.loops))


@dataclass(frozen=True, slots=True)
class CompiledWorkflow:
    """Validated graph and structural fingerprint; callable code is versioned by its author."""

    workflow: Workflow
    nodes: Mapping[str, NodeSpec]
    fingerprint: str
    routes: Mapping[tuple[str, str], str | None] = field(default_factory=dict)
    forks: Mapping[str, ParallelGroup] = field(default_factory=dict)
    joins: Mapping[str, ParallelGroup] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "nodes", MappingProxyType(dict(self.nodes)))
        object.__setattr__(self, "routes", MappingProxyType(dict(self.routes)))
        object.__setattr__(self, "forks", MappingProxyType(dict(self.forks)))
        object.__setattr__(self, "joins", MappingProxyType(dict(self.joins)))
