"""Registered tool schemas and typed async invocation."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from math import isfinite
from typing import Protocol, cast

from pydantic import BaseModel, TypeAdapter

from ortheon.core.contracts.values import encode_value, validate_value
from ortheon.features.agents.messages import ToolDescription


@dataclass(frozen=True, slots=True)
class ToolInvocation:
    """Identity of an authorized call; use with application-owned reconciliation."""

    run_id: str
    node_id: str
    attempt_id: str
    call_id: str
    tool_name: str


type ToolAuthorizer = Callable[[ToolInvocation, BaseModel], bool]


class ToolSpec(Protocol):
    """Type-erased boundary for a registry of tools with different schemas."""

    @property
    def name(self) -> str: ...

    @property
    def timeout(self) -> float | None: ...

    def describe(self) -> ToolDescription: ...

    def validate_arguments(self, arguments: object) -> BaseModel: ...

    async def invoke(self, arguments: BaseModel, invocation: ToolInvocation) -> object: ...

    def encode_result(self, result: object) -> bytes: ...


@dataclass(frozen=True, slots=True)
class Tool[A: BaseModel, R]:
    """A registered async callable with strict Pydantic arguments and a result schema."""

    name: str
    description: str
    input_schema: type[A]
    output_schema: type[R]
    handler: Callable[[A, ToolInvocation], Awaitable[R]]
    timeout: float | None = None

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("Tool names must be nonempty.")
        if not isinstance(self.input_schema, type) or not issubclass(self.input_schema, BaseModel):
            raise ValueError("Tool arguments require a Pydantic model.")
        if self.timeout is not None and (not isfinite(self.timeout) or self.timeout <= 0):
            raise ValueError("Tool timeout must be positive and finite.")

    def describe(self) -> ToolDescription:
        """Expose the argument schema used for model proposals."""
        parameters = self.input_schema.model_json_schema()
        if parameters.get("type", "object") != "object":
            raise ValueError("Tool argument schemas must describe a JSON object.")
        if "properties" in parameters:
            parameters["additionalProperties"] = False
        return ToolDescription(
            name=self.name,
            description=self.description,
            parameters=parameters,
        )

    def validate_arguments(self, arguments: object) -> A:
        """Reject unknown keys and coercions at the argument boundary."""
        return TypeAdapter(self.input_schema).validate_json(
            encode_value(arguments), strict=True, extra="forbid"
        )

    async def invoke(self, arguments: BaseModel, invocation: ToolInvocation) -> R:
        """Invoke the handler with the argument object prepared by the agent."""
        return await self.handler(cast(A, arguments), invocation)

    def encode_result(self, result: object) -> bytes:
        """Validate the returned value and detach it as finite JSON."""
        return encode_value(validate_value(self.output_schema, result))
