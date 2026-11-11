"""Single-process atomic storage without restart durability."""

from datetime import UTC, datetime
from threading import Lock
from uuid import uuid4

from ortheon.core.contracts.run import (
    Checkpoint,
    EventDraft,
    ExecutionEvent,
    StoredRun,
    WorkflowRun,
)
from ortheon.core.errors import RevisionConflict, RunNotFound
from ortheon.core.state_machine import validate_commit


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
            previous = self._runs.get(run.run_id)
            actual_revision = None if previous is None else previous.snapshot.revision
            if actual_revision != expected_revision:
                raise RevisionConflict("Run revision does not match the expected revision")
            validate_commit(None if previous is None else previous.snapshot, run, events)
            history = () if previous is None else previous.events
            timestamp = datetime.now(UTC)
            committed_events = tuple(
                ExecutionEvent(
                    event_id=str(uuid4()),
                    run_id=run.run_id,
                    kind=draft.kind,
                    sequence=len(history) + offset,
                    revision=run.revision,
                    timestamp=timestamp,
                    node_id=draft.node_id,
                    attempt_id=draft.attempt_id,
                )
                for offset, draft in enumerate(events, start=1)
            )
            complete_history = history + committed_events
            stored = StoredRun(
                snapshot=run,
                checkpoint=Checkpoint(run, len(complete_history), timestamp),
                events=complete_history,
            )
            self._runs[run.run_id] = stored
            return stored

    async def get(self, run_id: str) -> StoredRun:
        """Read an immutable snapshot and its matching checkpoint and event history."""
        with self._lock:
            try:
                return self._runs[run_id]
            except KeyError as exc:
                raise RunNotFound(f"Run not found: {run_id}") from exc
