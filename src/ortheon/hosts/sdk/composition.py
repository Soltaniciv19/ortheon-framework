"""Local SDK composition; policy stays in the execution feature."""

from ortheon.core.ports.run_store import RunStore
from ortheon.features.execution._connectors.local_executor import LocalExecutor
from ortheon.features.execution._connectors.memory_run_store import InMemoryRunStore
from ortheon.features.execution.service import OrtheonRuntime


def local_runtime(*, store: RunStore | None = None) -> OrtheonRuntime:
    """Create an async local runtime, using a fresh in-memory store by default."""
    return OrtheonRuntime(store if store is not None else InMemoryRunStore(), LocalExecutor())
