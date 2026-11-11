"""Run the branching example, then reopen the file and inspect its checkpoint."""

import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory

from basic_workflow import workflow

from ortheon import sqlite_runtime


async def main(database: Path) -> None:
    async with sqlite_runtime(database) as runtime:
        result = await runtime.run(workflow, input={"value": 21}, run_id="number-summary")
        print(result.output)

    async with sqlite_runtime(database) as runtime:
        stored = await runtime.inspect("number-summary")
        print(f"Reopened run: {stored.snapshot.status}; revision: {stored.snapshot.revision}")
        print(f"Checkpoint event sequence: {stored.checkpoint.last_event_sequence}")


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        asyncio.run(main(Path(directory) / "ortheon.db"))
