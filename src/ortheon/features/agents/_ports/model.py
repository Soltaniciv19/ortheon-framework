"""The model boundary owned by the agent feature."""

from typing import Protocol

from ortheon.features.agents.messages import ModelRequest, ModelResponse


class ModelProvider(Protocol):
    async def complete(self, request: ModelRequest) -> ModelResponse:
        """Return one normalized response. Adapters own transport and resource lifetime."""
        ...
