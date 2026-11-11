"""The sole write boundary for authoritative execution state."""

from typing import Protocol

from ortheon.core.contracts.run import EventDraft, StoredRun, WorkflowRun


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
        the current revision and propose its successor. A conflict or failed
        commit publishes nothing; implementations must not report failure after
        publication. Terminal records are immutable.
        """
        ...

    async def get(self, run_id: str) -> StoredRun:
        """Return an immutable committed view, or raise RunNotFound."""
        ...
