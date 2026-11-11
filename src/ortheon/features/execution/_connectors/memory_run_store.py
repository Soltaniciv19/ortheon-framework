"""Single-process atomic storage without restart durability."""

from threading import Lock

from ortheon.core.contracts.run import EventDraft, EventPage, StoredRun, WorkflowRun
from ortheon.core.errors import RunNotFound
from ortheon.features.execution._connectors.commit_records import prepare_commit


class InMemoryRunStore:
    """Publish immutable aggregates under a short, in-process compare-and-swap lock."""

    def __init__(self) -> None:
        self._runs: dict[str, StoredRun] = {}
        self._lock = Lock()

    async def commit(
        self,
        run: WorkflowRun,
        *,
        expected_revision: int | None,
        events: tuple[EventDraft, ...],
    ) -> StoredRun:
        """Commit everything or nothing; stale writers raise RevisionConflict."""
        with self._lock:
            stored = prepare_commit(self._runs.get(run.run_id), run, expected_revision, events)
            self._runs[run.run_id] = stored
            return stored

    async def get(self, run_id: str) -> StoredRun:
        """Read an immutable snapshot and its matching checkpoint and event history."""
        with self._lock:
            try:
                return self._runs[run_id]
            except KeyError as exc:
                raise RunNotFound(f"Run not found: {run_id}") from exc

    async def read_events(self, run_id: str, *, after: int, limit: int) -> EventPage:
        stored = await self.get(run_id)
        return EventPage(stored.events[after : after + limit], stored.events[-1])
