"""The sole write boundary for authoritative execution state."""

from typing import Protocol, runtime_checkable

from ortheon.core.contracts.run import EventDraft, EventPage, StoredRun, WorkflowRun


class RunStore(Protocol):
    async def commit(
        self,
        run: WorkflowRun,
        *,
        expected_revision: int | None,
        events: tuple[EventDraft, ...],
    ) -> StoredRun:
        """Atomically publish state, attempts, results, checkpoint, and events.

        Creation requires expected_revision=None and revision=0. Updates require
        the current revision and propose its successor. Rejected proposals publish
        nothing. A lost remote commit response may require inspecting the run to
        determine the outcome. Terminal records are immutable.
        """
        ...

    async def get(self, run_id: str) -> StoredRun:
        """Return an immutable committed view, or raise RunNotFound."""
        ...


@runtime_checkable
class RunEventReader(Protocol):
    """Optional paged read capability for a run store."""

    async def read_events(self, run_id: str, *, after: int, limit: int) -> EventPage:
        """Read a bounded page after an exclusive sequence cursor, or raise RunNotFound."""
        ...
