"""Local SDK composition; policy stays in the execution feature."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from ortheon.core.ports.run_store import RunStore
from ortheon.features.execution._connectors.local_executor import LocalExecutor
from ortheon.features.execution._connectors.memory_run_store import InMemoryRunStore
from ortheon.features.execution._connectors.sqlite_run_store import open_sqlite_store
from ortheon.features.execution.service import OrtheonRuntime


def local_runtime(*, store: RunStore | None = None) -> OrtheonRuntime:
    """Create an async local runtime, using a fresh in-memory store by default."""
    return OrtheonRuntime(store if store is not None else InMemoryRunStore(), LocalExecutor())


@asynccontextmanager
async def sqlite_runtime(database: str | Path) -> AsyncIterator[OrtheonRuntime]:
    """Own a local SQLite database for the context and enable checkpoint recovery."""
    async with open_sqlite_store(Path(database)) as store:
        async with OrtheonRuntime(store, LocalExecutor(), exclusive_store=True) as runtime:
            yield runtime
