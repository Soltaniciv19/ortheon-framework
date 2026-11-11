"""Run the same workflow through the PostgreSQL submitter and a RabbitMQ worker."""

import argparse
import asyncio
import os
from uuid import UUID

from ortheon import ExecutionContext, Node, NodeResult, Workflow
from ortheon.core.contracts.values import decode_value
from ortheon.hosts.worker import distributed_client, run_relay, run_worker


async def double(value: int, context: ExecutionContext) -> NodeResult[int]:
    return NodeResult(value * 2)


workflow = Workflow(
    id="double",
    entry="double",
    terminals=frozenset({"double"}),
    input_schema=int,
    nodes=(Node("double", double, int, int),),
)


async def main(args: argparse.Namespace) -> None:
    dsn = os.environ["ORTHEON_POSTGRES"]
    if args.command == "relay":
        await run_relay(dsn, os.environ["ORTHEON_RABBITMQ"], queue=args.queue)
    elif args.command == "worker":
        await run_worker(dsn, os.environ["ORTHEON_RABBITMQ"], (workflow,), queue=args.queue)
    else:
        async with distributed_client(dsn) as client:
            if args.command == "submit":
                print(await client.submit(workflow, input=args.value, run_id=args.run_id))
            else:
                stored = await client.inspect(str(args.run_id))
                print(f"Status: {stored.snapshot.status}; revision: {stored.snapshot.revision}")
                if stored.snapshot.output_json is not None:
                    print(f"Output: {decode_value(stored.snapshot.output_json)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--queue", default="ortheon")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("relay")
    commands.add_parser("worker")
    submit = commands.add_parser("submit")
    submit.add_argument("value", type=int)
    submit.add_argument("--run-id", type=UUID)
    inspect = commands.add_parser("inspect")
    inspect.add_argument("run_id", type=UUID)
    asyncio.run(main(parser.parse_args()))
