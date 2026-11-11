"""Bounded model and tool execution within an ordinary workflow node."""

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from math import isfinite
from types import MappingProxyType

from pydantic import BaseModel, TypeAdapter, ValidationError

from ortheon.core.contracts.run import AttemptEvidence, EvidenceKind, FailureCode
from ortheon.core.contracts.values import decode_value, encode_value
from ortheon.core.contracts.workflow import Effect, ExecutionContext, Node, NodeResult
from ortheon.core.errors import AgentExecutionError, NodeTimeoutError, ValueEncodingError
from ortheon.features.agents._ports.model import ModelProvider
from ortheon.features.agents.context import ContextPolicy
from ortheon.features.agents.messages import (
    FinalAnswer,
    ModelRequest,
    ModelResponse,
    ToolCall,
    ToolDescription,
    ToolExchange,
)
from ortheon.features.agents.tools import ToolAuthorizer, ToolInvocation, ToolSpec

_RESPONSE = TypeAdapter[ModelResponse](ModelResponse)


@dataclass(frozen=True, slots=True)
class AgentLimits:
    """Per-attempt limits for model turns, tool calls, wall time, and journal payloads."""

    model_turns: int
    tool_calls: int
    timeout: float
    max_payload_bytes: int

    def __post_init__(self) -> None:
        for count in (self.model_turns, self.max_payload_bytes):
            if type(count) is not int or count < 1:
                raise ValueError("Model turns and evidence byte limit must be positive integers.")
        if type(self.tool_calls) is not int or self.tool_calls < 0:
            raise ValueError("Tool call limit must be a nonnegative integer.")
        if not isfinite(self.timeout) or self.timeout <= 0:
            raise ValueError("Agent timeout must be positive and finite.")


@dataclass(frozen=True, slots=True)
class Agent:
    """Compose a model and optional authorized tools as a text-in/text-out workflow node."""

    provider: ModelProvider
    limits: AgentLimits
    context: ContextPolicy
    instructions: str = ""
    tools: tuple[ToolSpec, ...] = ()
    authorize: ToolAuthorizer | None = None
    _registry: Mapping[str, ToolSpec] = field(init=False, repr=False, compare=False)
    _descriptions: tuple[ToolDescription, ...] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        tools = tuple(self.tools)
        registry = {tool.name: tool for tool in tools}
        if len(registry) != len(tools):
            raise ValueError("Agent tool names must be unique.")
        object.__setattr__(self, "tools", tools)
        object.__setattr__(self, "_registry", MappingProxyType(registry))
        object.__setattr__(self, "_descriptions", tuple(tool.describe() for tool in tools))

    def node(
        self,
        node_id: str,
        *,
        successors: tuple[str, ...] = (),
        router: Callable[[str], str] | None = None,
        preconditions: tuple[Callable[[str], bool], ...] = (),
        postconditions: tuple[Callable[[str], bool], ...] = (),
    ) -> Node[str, str]:
        """Build an external-effect node using the workflow's ordinary gates and routing."""
        return Node(
            node_id,
            self._run,
            str,
            str,
            effect=Effect.EXTERNAL,
            timeout=self.limits.timeout,
            successors=successors,
            router=router,
            preconditions=preconditions,
            postconditions=postconditions,
        )

    async def _run(self, prompt: str, context: ExecutionContext) -> NodeResult[str]:
        deadline = asyncio.get_running_loop().time() + self.limits.timeout
        history: list[ToolExchange] = []
        summary: str | None = None
        call_ids: set[str] = set()
        for turn in range(1, self.limits.model_turns + 1):
            if len(history) > self.context.recent_exchanges:
                summary = await self.context.summarize(summary, history.pop(0))
            request = ModelRequest(
                prompt=prompt,
                instructions=self.instructions,
                tools=self._descriptions,
                history=tuple(history),
                summary=summary,
            )
            self.context.check_request(request)
            _check_deadline(deadline)
            response = await self._complete(request)
            _check_deadline(deadline)
            call_id = response.call_id if isinstance(response, ToolCall) else None
            try:
                payload = self._encode(response)
            except ValueEncodingError:
                raise AgentExecutionError(
                    FailureCode.AGENT_RESPONSE, "Invalid model payload."
                ) from None
            await context.record_evidence(
                AttemptEvidence(EvidenceKind.MODEL_RESPONSE, call_id, payload)
            )
            if isinstance(response, FinalAnswer):
                return NodeResult(response.text)
            if turn == self.limits.model_turns or len(call_ids) >= self.limits.tool_calls:
                raise AgentExecutionError(
                    FailureCode.AGENT_BUDGET, "Agent tool or turn limit reached."
                )
            if response.call_id in call_ids:
                raise AgentExecutionError(
                    FailureCode.AGENT_RESPONSE, "Duplicate model tool call ID."
                )
            call_ids.add(response.call_id)
            history.append(await self._call_tool(response, context, deadline))
        raise AssertionError("A bounded agent loop must return or fail.")

    async def _complete(self, request: ModelRequest) -> ModelResponse:
        try:
            response = await self.provider.complete(request.model_copy(deep=True))
        except Exception as exc:
            raise AgentExecutionError(FailureCode.AGENT_PROVIDER, "Model provider failed.") from exc
        try:
            if not isinstance(response, (FinalAnswer, ToolCall)):
                raise TypeError("Expected a normalized model response.")
            return _RESPONSE.validate_python(response, strict=True)
        except TypeError, ValidationError:
            raise AgentExecutionError(
                FailureCode.AGENT_RESPONSE, "Invalid model response."
            ) from None

    async def _call_tool(
        self, call: ToolCall, context: ExecutionContext, deadline: float
    ) -> ToolExchange:
        tool = self._registry.get(call.name)
        if tool is None:
            raise AgentExecutionError(
                FailureCode.TOOL_INPUT, "Model requested an unregistered tool."
            )
        try:
            arguments = tool.validate_arguments(call.arguments)
        except Exception:
            raise AgentExecutionError(
                FailureCode.TOOL_INPUT, "Tool arguments failed validation."
            ) from None
        invocation = ToolInvocation(
            context.run_id, context.node_id, context.attempt_id, call.call_id, tool.name
        )
        try:
            allowed = self.authorize is not None and self.authorize(
                invocation, arguments.model_copy(deep=True)
            )
        except Exception as exc:
            raise AgentExecutionError(
                FailureCode.TOOL_AUTHORIZATION, "Tool authorization failed."
            ) from exc
        if allowed is not True:
            raise AgentExecutionError(FailureCode.TOOL_AUTHORIZATION, "Tool call was denied.")
        try:
            intent = self._encode({"name": tool.name, "arguments": arguments})
        except ValueEncodingError:
            raise AgentExecutionError(
                FailureCode.TOOL_INPUT, "Tool arguments are not finite JSON."
            ) from None
        _check_deadline(deadline)
        await context.record_evidence(
            AttemptEvidence(EvidenceKind.TOOL_INTENT, call.call_id, intent)
        )
        _check_deadline(deadline)
        try:
            result = await _invoke_tool(tool, arguments, invocation)
            _check_deadline(deadline)
            receipt = tool.encode_result(result)
            self._check_payload_size(receipt)
        except NodeTimeoutError:
            raise
        except AgentExecutionError:
            await context.record_evidence(
                AttemptEvidence(EvidenceKind.TOOL_UNVERIFIED, call.call_id)
            )
            raise
        except Exception:
            await context.record_evidence(
                AttemptEvidence(EvidenceKind.TOOL_UNVERIFIED, call.call_id)
            )
            raise AgentExecutionError(
                FailureCode.TOOL_OUTPUT, "Tool result failed validation."
            ) from None
        await context.record_evidence(
            AttemptEvidence(EvidenceKind.TOOL_SUCCEEDED, call.call_id, receipt)
        )
        return ToolExchange.model_validate({"call": call, "result": decode_value(receipt)})

    def _encode(self, value: object) -> bytes:
        payload = encode_value(value)
        self._check_payload_size(payload)
        return payload

    def _check_payload_size(self, payload: bytes) -> None:
        if len(payload) > self.limits.max_payload_bytes:
            raise AgentExecutionError(
                FailureCode.AGENT_BUDGET, "Agent evidence byte limit exceeded."
            )


def _check_deadline(deadline: float) -> None:
    task = asyncio.current_task()
    if task is not None and task.cancelling():
        raise asyncio.CancelledError
    if asyncio.get_running_loop().time() >= deadline:
        raise NodeTimeoutError("Agent exceeded its execution deadline.")


async def _invoke_tool(tool: ToolSpec, arguments: BaseModel, invocation: ToolInvocation) -> object:
    deadline = asyncio.timeout(tool.timeout)
    try:
        async with deadline:
            result = await tool.invoke(arguments, invocation)
    except Exception as exc:
        if deadline.expired():
            raise AgentExecutionError(FailureCode.TOOL_TIMEOUT, "Tool deadline exceeded.") from exc
        raise AgentExecutionError(FailureCode.TOOL_EXECUTION, "Tool execution failed.") from exc
    if deadline.expired():
        raise AgentExecutionError(FailureCode.TOOL_TIMEOUT, "Tool deadline exceeded.")
    return result
