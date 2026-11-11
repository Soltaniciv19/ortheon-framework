"""Run two isolated reviewers and combine their answers in one workflow."""

import asyncio
from typing import cast

from ortheon import (
    Agent,
    AgentLimits,
    ContextPolicy,
    EventKind,
    ExecutionContext,
    FinalAnswer,
    ModelRequest,
    Node,
    NodeResult,
    ParallelGroup,
    RunLimits,
    Workflow,
    local_runtime,
)


class ScriptedReviewer:
    def __init__(self, answer: str) -> None:
        self.answer = answer

    async def complete(self, request: ModelRequest) -> FinalAnswer:
        return FinalAnswer(text=f"{request.instructions}: {self.answer}")


def reviewer(name: str, instructions: str, answer: str) -> Node[str, str]:
    return Agent(
        provider=ScriptedReviewer(answer),
        limits=AgentLimits(model_turns=1, tool_calls=0, timeout=5, max_payload_bytes=4096),
        context=ContextPolicy(max_request_bytes=4096, recent_exchanges=1),
        instructions=instructions,
    ).node(name, successors=("report",))


async def relay(value: str, context: ExecutionContext) -> NodeResult[str]:
    return NodeResult(value)


def report(outputs: tuple[object, ...]) -> str:
    return "\n".join(cast(tuple[str, ...], outputs))


workflow = Workflow(
    id="release-review",
    nodes=(
        Node("dispatch", relay, str, str, successors=("testing", "operations")),
        reviewer("testing", "Testing", "Verify the rollback path."),
        reviewer("operations", "Operations", "Monitor error rates during rollout."),
        Node("report", relay, str, str),
    ),
    entry="dispatch",
    terminals=frozenset({"report"}),
    input_schema=str,
    parallel_groups=(ParallelGroup("dispatch", ("testing", "operations"), "report", report),),
    limits=RunLimits(max_attempts=4, max_parallelism=2),
)


async def main() -> None:
    async with local_runtime() as runtime:
        result = await runtime.run(workflow, input="Review the planned release.")
    print(result.output)
    model_nodes = sorted(
        event.node_id
        for event in result.events
        if event.kind is EventKind.MODEL_RESPONSE and event.node_id is not None
    )
    print(f"Model evidence in one run: {', '.join(model_nodes)}")


if __name__ == "__main__":
    asyncio.run(main())
