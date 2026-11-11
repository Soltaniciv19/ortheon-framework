"""Provider-neutral model requests, tool exchanges, and responses."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue


class FinalAnswer(BaseModel):
    """Text returned as the agent node's candidate output."""

    model_config = ConfigDict(frozen=True, extra="forbid", revalidate_instances="always")

    text: str
    kind: Literal["answer"] = "answer"


class ToolCall(BaseModel):
    """One proposed tool call with an attempt-local provider correlation ID."""

    model_config = ConfigDict(frozen=True, extra="forbid", revalidate_instances="always")

    call_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    arguments: dict[str, JsonValue]
    kind: Literal["tool_call"] = "tool_call"


type ModelResponse = FinalAnswer | ToolCall


class ToolDescription(BaseModel):
    """A tool name, description, and argument JSON Schema for a model adapter."""

    model_config = ConfigDict(frozen=True)

    name: str
    description: str
    parameters: dict[str, JsonValue]


class ToolExchange(BaseModel):
    """A paired tool proposal and validated result visible to the model."""

    model_config = ConfigDict(frozen=True)

    call: ToolCall
    result: JsonValue


class ModelRequest(BaseModel):
    """The protected prompt and instructions, tool schema, and projected context."""

    model_config = ConfigDict(frozen=True)

    prompt: str
    instructions: str
    tools: tuple[ToolDescription, ...]
    history: tuple[ToolExchange, ...]
    summary: str | None
