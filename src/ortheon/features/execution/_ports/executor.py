"""Replaceable execution boundary; lifecycle decisions remain with the engine."""

from typing import Protocol

from ortheon.core.contracts.workflow import ExecutionContext, NodeResult, NodeSpec


class Executor(Protocol):
    async def execute(
        self, node: NodeSpec, value: object, context: ExecutionContext
    ) -> NodeResult[object]: ...
