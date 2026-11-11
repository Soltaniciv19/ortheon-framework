"""Model-facing context projection for agent nodes."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from ortheon.core.contracts.run import FailureCode
from ortheon.core.contracts.values import encode_value
from ortheon.core.errors import AgentExecutionError, ValueEncodingError
from ortheon.features.agents.messages import ModelRequest, ToolExchange

type Summarizer = Callable[[str | None, ToolExchange], Awaitable[str]]
type TokenCounter = Callable[[ModelRequest], int]


@dataclass(frozen=True, slots=True)
class ContextPolicy:
    """Bound model requests while preserving the task and recent paired exchanges.

    An optional summarizer folds each removed exchange into the prior summary.
    A provider-specific token counter can add a token limit to the JSON byte limit.
    """

    max_request_bytes: int
    recent_exchanges: int
    summarizer: Summarizer | None = None
    max_input_tokens: int | None = None
    count_tokens: TokenCounter | None = None

    def __post_init__(self) -> None:
        for limit in (self.max_request_bytes, self.recent_exchanges):
            if type(limit) is not int or limit < 1:
                raise ValueError("Context byte limit and recent exchange count must be positive.")
        if (self.max_input_tokens is None) != (self.count_tokens is None):
            raise ValueError("A context token limit requires a token counter and vice versa.")
        if self.max_input_tokens is not None and (
            type(self.max_input_tokens) is not int or self.max_input_tokens < 1
        ):
            raise ValueError("Context token limit must be a positive integer.")

    async def summarize(self, summary: str | None, removed: ToolExchange) -> str | None:
        """Produce a separate, untrusted summary of dropped context."""
        if self.summarizer is None:
            return None
        try:
            updated = await self.summarizer(summary, removed.model_copy(deep=True))
        except Exception as exc:
            raise AgentExecutionError(
                FailureCode.AGENT_CONTEXT, "Context summarization failed."
            ) from exc
        if not isinstance(updated, str):
            raise AgentExecutionError(FailureCode.AGENT_CONTEXT, "Context summary must be text.")
        return updated

    def check_request(self, request: ModelRequest) -> None:
        """Fail before dispatch when protected context exceeds a configured limit."""
        try:
            size = len(encode_value(request))
        except ValueEncodingError as exc:
            raise AgentExecutionError(
                FailureCode.AGENT_CONTEXT, "Context is not finite JSON."
            ) from exc
        if size > self.max_request_bytes:
            raise AgentExecutionError(
                FailureCode.AGENT_BUDGET, "Model request byte limit exceeded."
            )
        if self.count_tokens is not None and self.max_input_tokens is not None:
            try:
                tokens = self.count_tokens(request.model_copy(deep=True))
            except Exception as exc:
                raise AgentExecutionError(
                    FailureCode.AGENT_CONTEXT, "Token counting failed."
                ) from exc
            if type(tokens) is not int or tokens < 0:
                raise AgentExecutionError(FailureCode.AGENT_CONTEXT, "Invalid input token count.")
            if tokens > self.max_input_tokens:
                raise AgentExecutionError(
                    FailureCode.AGENT_BUDGET, "Model input token limit exceeded."
                )
