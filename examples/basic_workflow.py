"""Run a typed three-node path with one conditional choice, entirely locally."""

import asyncio

from pydantic import BaseModel, ConfigDict, Field

from ortheon import Effect, ExecutionContext, Node, NodeResult, Workflow, local_runtime


class Number(BaseModel):
    model_config = ConfigDict(extra="forbid")
    value: int = Field(ge=0)


async def double(number: Number, context: ExecutionContext) -> NodeResult[Number]:
    return NodeResult(Number(value=number.value * 2), {"doubled": True})


async def describe(number: Number, context: ExecutionContext) -> NodeResult[str]:
    return NodeResult(f"{context.node_id}: {number.value}")


async def finish(description: str, context: ExecutionContext) -> NodeResult[str]:
    return NodeResult(f"Result — {description}")


workflow = Workflow(
    id="number_summary",
    version="1",
    nodes=(
        Node(
            "double",
            double,
            Number,
            Number,
            effect=Effect.PURE,
            successors=("large", "small"),
            router=lambda number: "large" if number.value >= 40 else "small",
            state_keys=frozenset({"doubled"}),
            postconditions=(lambda number: number.value % 2 == 0,),
        ),
        Node("large", describe, Number, str, successors=("finish",)),
        Node("small", describe, Number, str, successors=("finish",)),
        Node("finish", finish, str, str),
    ),
    entry="double",
    terminals=frozenset({"finish"}),
    input_schema=Number,
)


async def main() -> None:
    async with local_runtime() as runtime:
        result = await runtime.run(workflow, input={"value": 21})
        print(result.output)
        print(f"Status: {result.run.status}; revision: {result.run.revision}")
        print("Nodes: " + ", ".join(f"{node.node_id}={node.status}" for node in result.run.nodes))
        print("Events: " + " → ".join(event.kind.value for event in result.events))


if __name__ == "__main__":
    asyncio.run(main())
