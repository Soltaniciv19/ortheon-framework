from datetime import UTC, datetime
from uuid import uuid4

from ortheon.core.contracts.run import (
    Checkpoint,
    EventDraft,
    ExecutionEvent,
    StoredRun,
    WorkflowRun,
)
from ortheon.core.errors import RevisionConflict
from ortheon.core.state_machine import validate_commit


def prepare_commit(
    previous: StoredRun | None,
    run: WorkflowRun,
    expected_revision: int | None,
    events: tuple[EventDraft, ...],
) -> StoredRun:
    """Build the same guarded checkpoint and event records for either connector."""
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
    return StoredRun(run, Checkpoint(run, len(complete_history), timestamp), complete_history)
