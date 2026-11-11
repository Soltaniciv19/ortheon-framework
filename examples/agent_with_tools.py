"""Run an agent with a scripted model, typed tool, and committed evidence."""

import asyncio

from pydantic import BaseModel

from ortheon import (
    Agent,
    AgentLimits,
    ContextPolicy,
    FinalAnswer,
    ModelRequest,
    ModelResponse,
    Tool,
    ToolCall,
    ToolInvocation,
    Workflow,
    local_runtime,
)


class StockQuery(BaseModel):
    sku: str


async def lookup_stock(query: StockQuery, invocation: ToolInvocation) -> int:
    return {"BOOK-42": 7}.get(query.sku, 0)


def authorize(invocation: ToolInvocation, arguments: BaseModel) -> bool:
    return (
        invocation.tool_name == "lookup_stock"
        and isinstance(arguments, StockQuery)
        and arguments.sku == "BOOK-42"
    )


class StockModel:
    async def complete(self, request: ModelRequest) -> ModelResponse:
        if request.history:
            return FinalAnswer(text=f"In stock: {request.history[-1].result}")
        return ToolCall(call_id="stock-1", name="lookup_stock", arguments={"sku": "BOOK-42"})


async def main() -> None:
    agent = Agent(
        provider=StockModel(),
        limits=AgentLimits(model_turns=2, tool_calls=1, timeout=5, max_payload_bytes=4096),
        context=ContextPolicy(max_request_bytes=8192, recent_exchanges=1),
        instructions="Use the stock lookup before reporting availability.",
        tools=(
            Tool(
                "lookup_stock",
                "Look up the number of units in stock.",
                StockQuery,
                int,
                lookup_stock,
            ),
        ),
        authorize=authorize,
    )
    workflow = Workflow("stock", (agent.node("agent"),), "agent", frozenset({"agent"}), str)
    async with local_runtime() as runtime:
        result = await runtime.run(workflow, input="How many copies of BOOK-42 are in stock?")
        stored = await runtime.inspect(result.run_id)
        evidence = stored.snapshot.attempts[0].evidence
        print(result.output)
        print(f"Status: {stored.snapshot.status}")
        print("Evidence: " + " → ".join(record.kind for record in evidence))


if __name__ == "__main__":
    asyncio.run(main())
