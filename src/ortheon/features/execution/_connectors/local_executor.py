"""Cooperative async handler invocation in the current event loop."""

import asyncio

from ortheon.core.contracts.workflow import ExecutionContext, NodeResult, NodeSpec
from ortheon.core.errors import NodeTimeoutError


class LocalExecutor:
    async def execute(
        self, node: NodeSpec, value: object, context: ExecutionContext
    ) -> NodeResult[object]:
        """Invoke a handler, distinguishing its own TimeoutError from deadline expiry."""
        deadline = asyncio.timeout(node.timeout)
        try:
            async with deadline:
                result = await node.invoke(value, context)
        except TimeoutError as exc:
            if deadline.expired():
                raise NodeTimeoutError(f"Node {node.id!r} exceeded its deadline.") from exc
            raise
        if deadline.expired():
            raise NodeTimeoutError(f"Node {node.id!r} suppressed deadline cancellation.")
        return result
