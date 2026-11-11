import asyncio
import json
from dataclasses import FrozenInstanceError, replace
from threading import Barrier
from typing import cast

import pytest

from ortheon.core.contracts.run import (
    AttemptStatus,
    EventDraft,
    EventKind,
    Failure,
    FailureCode,
    NodeAttempt,
    NodeRecord,
    NodeStatus,
    RunStatus,
    StoredRun,
    WorkflowRun,
)
from ortheon.core.errors import RevisionConflict, RunNotFound, StateTransitionError
from ortheon.features.execution._connectors.memory_run_store import InMemoryRunStore


def created_run(node_ids: tuple[str, ...] = ("first",)) -> WorkflowRun:
    return WorkflowRun(
        run_id="run",
        workflow_id="workflow",
        workflow_version="1",
        fingerprint="fingerprint",
        status=RunStatus.CREATED,
        revision=0,
        input_json=b"21",
        state_json=b"{}",
        nodes=tuple(
            NodeRecord(node_id, NodeStatus.READY if index == 0 else NodeStatus.PENDING)
            for index, node_id in enumerate(node_ids)
        ),
        cursor=node_ids[0],
    )


async def start_attempt(store: InMemoryRunStore, run: WorkflowRun) -> WorkflowRun:
    await store.commit(
        run,
        expected_revision=None,
        events=(EventDraft(EventKind.RUN_CREATED), EventDraft(EventKind.NODE_READY, "first")),
    )
    running = replace(run, revision=1, status=RunStatus.RUNNING)
    await store.commit(running, expected_revision=0, events=(EventDraft(EventKind.RUN_STARTED),))
    started = replace(
        running,
        revision=2,
        nodes=(NodeRecord("first", NodeStatus.RUNNING), *run.nodes[1:]),
        attempts=(NodeAttempt("attempt", "first", 1, AttemptStatus.RUNNING, b"21"),),
    )
    await store.commit(
        started,
        expected_revision=1,
        events=(EventDraft(EventKind.NODE_STARTED, "first", "attempt"),),
    )
    return started


async def finish_first(store: InMemoryRunStore, run: WorkflowRun) -> StoredRun:
    validating = replace(
        run,
        revision=3,
        nodes=(NodeRecord("first", NodeStatus.VALIDATING), *run.nodes[1:]),
        attempts=(
            replace(
                run.attempts[0],
                status=AttemptStatus.VALIDATING,
                candidate_json=b"42",
                candidate_state_json=b"{}",
            ),
        ),
    )
    await store.commit(
        validating,
        expected_revision=2,
        events=(EventDraft(EventKind.NODE_VALIDATING, "first", "attempt"),),
    )
    tail = tuple(NodeRecord(node.node_id, NodeStatus.READY) for node in run.nodes[1:])
    completed = replace(
        validating,
        revision=4,
        status=RunStatus.RUNNING if tail else RunStatus.COMPLETED,
        cursor=tail[0].node_id if tail else None,
        output_json=None if tail else b"42",
        nodes=(NodeRecord("first", NodeStatus.COMPLETED, b"42"), *tail),
        attempts=(
            replace(validating.attempts[0], status=AttemptStatus.SUCCEEDED, output_json=b"42"),
        ),
    )
    next_event = (
        EventDraft(EventKind.NODE_READY, tail[0].node_id)
        if tail
        else EventDraft(EventKind.RUN_COMPLETED)
    )
    return await store.commit(
        completed,
        expected_revision=3,
        events=(EventDraft(EventKind.NODE_COMPLETED, "first", "attempt"), next_event),
    )


async def test_success_publishes_matching_results_checkpoint_and_ordered_events() -> None:
    store = InMemoryRunStore()
    started = await start_attempt(store, created_run())
    stored = await finish_first(store, started)
    assert stored.snapshot.status == RunStatus.COMPLETED
    assert stored.snapshot.output_json == b"42"
    assert stored.snapshot.attempts[0].output_json == b"42"
    assert stored.checkpoint.snapshot == stored.snapshot
    assert stored.checkpoint.last_event_sequence == len(stored.events)
    assert [event.sequence for event in stored.events] == list(range(1, 8))
    assert [event.revision for event in stored.events] == [0, 0, 1, 2, 3, 4, 4]
    assert len({event.event_id for event in stored.events}) == 7
    assert all(event.timestamp.tzinfo is not None for event in stored.events)


async def test_rejected_commit_does_not_publish_any_part() -> None:
    store = InMemoryRunStore()
    started = await start_attempt(store, created_run())
    before = await store.get("run")
    invalid = replace(
        started,
        revision=3,
        state_json=b'{"leaked":true}',
    )
    with pytest.raises(StateTransitionError, match="state changes"):
        await store.commit(invalid, expected_revision=2, events=())
    assert await store.get("run") == before


async def test_missing_or_forged_lifecycle_events_are_rejected_atomically() -> None:
    store = InMemoryRunStore()
    run = created_run()
    for events in (
        (),
        (EventDraft(EventKind.RUN_CREATED),),
        (EventDraft(EventKind.RUN_COMPLETED), EventDraft(EventKind.NODE_READY, "first")),
    ):
        with pytest.raises(StateTransitionError, match="events"):
            await store.commit(run, expected_revision=None, events=events)
        with pytest.raises(RunNotFound):
            await store.get("run")


async def test_competing_writers_publish_exactly_one_revision() -> None:
    store = InMemoryRunStore()
    run = created_run()
    await store.commit(
        run,
        expected_revision=None,
        events=(EventDraft(EventKind.RUN_CREATED), EventDraft(EventKind.NODE_READY, "first")),
    )
    barrier = Barrier(2)
    update = replace(run, revision=1, status=RunStatus.RUNNING)

    def compete() -> StoredRun | RevisionConflict:
        barrier.wait(timeout=5)
        try:
            return asyncio.run(
                store.commit(
                    update, expected_revision=0, events=(EventDraft(EventKind.RUN_STARTED),)
                )
            )
        except RevisionConflict as exc:
            return exc

    results = await asyncio.gather(asyncio.to_thread(compete), asyncio.to_thread(compete))
    assert sum(isinstance(result, StoredRun) for result in results) == 1
    assert sum(isinstance(result, RevisionConflict) for result in results) == 1
    stored = await store.get("run")
    assert stored.snapshot.revision == 1
    assert stored.checkpoint.snapshot.revision == 1
    assert [event.kind for event in stored.events].count(EventKind.RUN_STARTED) == 1


async def test_wrong_revision_or_duplicate_creation_leaves_original_run() -> None:
    store = InMemoryRunStore()
    started = await start_attempt(store, created_run())
    before = await store.get("run")
    with pytest.raises(RevisionConflict):
        await store.commit(created_run(), expected_revision=None, events=())
    with pytest.raises(RevisionConflict):
        await store.commit(replace(started, revision=3), expected_revision=1, events=())
    with pytest.raises(StateTransitionError, match="increment"):
        await store.commit(replace(started, revision=10), expected_revision=2, events=())
    assert await store.get("run") == before


async def test_terminal_attempt_evidence_cannot_be_edited_in_later_commit() -> None:
    store = InMemoryRunStore()
    started = await start_attempt(store, created_run(("first", "second")))
    before = await finish_first(store, started)
    modified_attempt = replace(before.snapshot.attempts[0], candidate_json=b"999")
    update = replace(before.snapshot, revision=5, attempts=(modified_attempt,))
    with pytest.raises(StateTransitionError, match="Terminal attempts"):
        await store.commit(update, expected_revision=4, events=())
    assert await store.get("run") == before


async def test_terminal_run_cannot_be_reopened() -> None:
    store = InMemoryRunStore()
    started = await start_attempt(store, created_run())
    before = await finish_first(store, started)
    with pytest.raises(StateTransitionError, match="Terminal runs"):
        await store.commit(replace(before.snapshot, revision=5), expected_revision=4, events=())
    assert await store.get("run") == before


async def test_returned_snapshot_cannot_mutate_authoritative_history() -> None:
    store = InMemoryRunStore()
    await start_attempt(store, created_run())
    stored = await store.get("run")
    with pytest.raises(FrozenInstanceError):
        stored.snapshot.revision = 100  # type: ignore[misc]
    detached = json.loads(stored.snapshot.state_json)
    detached["injected"] = True
    assert (await store.get("run")).snapshot.state_json == b"{}"


async def test_handler_failure_commits_failure_without_success_output() -> None:
    store = InMemoryRunStore()
    started = await start_attempt(store, created_run())
    failure = Failure(FailureCode.HANDLER, "first")
    failed = replace(
        started,
        revision=3,
        status=RunStatus.FAILED,
        cursor=None,
        failure=failure,
        nodes=(NodeRecord("first", NodeStatus.FAILED),),
        attempts=(replace(started.attempts[0], status=AttemptStatus.FAILED, failure=failure),),
    )
    stored = await store.commit(
        failed,
        expected_revision=2,
        events=(
            EventDraft(EventKind.NODE_FAILED, "first", "attempt"),
            EventDraft(EventKind.RUN_FAILED),
        ),
    )
    assert stored.snapshot.output_json is None
    assert stored.snapshot.nodes[0].output_json is None
    assert stored.snapshot.attempts[0].failure == failure
    assert not any(event.kind == EventKind.NODE_COMPLETED for event in stored.events)


async def test_cancellation_intent_and_final_outcome_are_separate_commits() -> None:
    store = InMemoryRunStore()
    started = await start_attempt(store, created_run())
    cancelling = replace(started, revision=3, status=RunStatus.CANCELLING, cancel_requested=True)
    await store.commit(
        cancelling, expected_revision=2, events=(EventDraft(EventKind.RUN_CANCELLING),)
    )
    cancelled = replace(
        cancelling,
        revision=4,
        status=RunStatus.CANCELLED,
        cursor=None,
        nodes=(NodeRecord("first", NodeStatus.CANCELLED),),
        attempts=(replace(started.attempts[0], status=AttemptStatus.CANCELLED),),
    )
    stored = await store.commit(
        cancelled,
        expected_revision=3,
        events=(
            EventDraft(EventKind.NODE_CANCELLED, "first", "attempt"),
            EventDraft(EventKind.RUN_CANCELLED),
        ),
    )
    assert stored.snapshot.cancel_requested
    assert stored.snapshot.output_json is None
    assert [event.kind for event in stored.events][-3:] == [
        EventKind.RUN_CANCELLING,
        EventKind.NODE_CANCELLED,
        EventKind.RUN_CANCELLED,
    ]


def test_snapshot_takes_ownership_of_node_sequence() -> None:
    nodes = [NodeRecord("first", NodeStatus.READY)]
    run = replace(created_run(), nodes=cast(tuple[NodeRecord, ...], nodes))
    nodes.clear()
    assert run.nodes == (NodeRecord("first", NodeStatus.READY),)


def test_snapshot_rejects_mutable_payload_buffers() -> None:
    mutable_payload = cast(bytes, bytearray(b"21"))
    with pytest.raises(TypeError, match="immutable JSON bytes"):
        replace(created_run(), input_json=mutable_payload)
    with pytest.raises(TypeError, match="immutable JSON bytes"):
        NodeRecord("first", NodeStatus.COMPLETED, mutable_payload)
    with pytest.raises(TypeError, match="immutable JSON bytes"):
        NodeAttempt("attempt", "first", 1, AttemptStatus.RUNNING, mutable_payload)


async def test_cancellation_intent_rejects_later_handler_result() -> None:
    store = InMemoryRunStore()
    started = await start_attempt(store, created_run())
    cancelling = replace(started, revision=3, status=RunStatus.CANCELLING, cancel_requested=True)
    before = await store.commit(
        cancelling, expected_revision=2, events=(EventDraft(EventKind.RUN_CANCELLING),)
    )
    late_result = replace(
        cancelling,
        revision=4,
        nodes=(NodeRecord("first", NodeStatus.VALIDATING),),
        attempts=(
            replace(
                started.attempts[0],
                status=AttemptStatus.VALIDATING,
                candidate_json=b"42",
                candidate_state_json=b"{}",
            ),
        ),
    )
    with pytest.raises(StateTransitionError, match="Cancellation intent"):
        await store.commit(
            late_result,
            expected_revision=3,
            events=(EventDraft(EventKind.NODE_VALIDATING, "first", "attempt"),),
        )
    assert await store.get("run") == before


async def test_cancellation_intent_cannot_commit_with_node_progress() -> None:
    store = InMemoryRunStore()
    started = await start_attempt(store, created_run())
    before = await store.get("run")
    invalid = replace(
        started,
        revision=3,
        status=RunStatus.CANCELLING,
        cancel_requested=True,
        nodes=(NodeRecord("first", NodeStatus.VALIDATING),),
        attempts=(
            replace(
                started.attempts[0],
                status=AttemptStatus.VALIDATING,
                candidate_json=b"42",
                candidate_state_json=b"{}",
            ),
        ),
    )
    with pytest.raises(StateTransitionError, match="without node changes"):
        await store.commit(
            invalid,
            expected_revision=2,
            events=(
                EventDraft(EventKind.RUN_CANCELLING),
                EventDraft(EventKind.NODE_VALIDATING, "first", "attempt"),
            ),
        )
    assert await store.get("run") == before


async def test_attempt_cannot_start_while_run_remains_created() -> None:
    store = InMemoryRunStore()
    initial = created_run()
    before = await store.commit(
        initial,
        expected_revision=None,
        events=(
            EventDraft(EventKind.RUN_CREATED),
            EventDraft(EventKind.NODE_READY, "first"),
        ),
    )
    invalid = replace(
        initial,
        revision=1,
        nodes=(NodeRecord("first", NodeStatus.RUNNING),),
        attempts=(NodeAttempt("attempt", "first", 1, AttemptStatus.RUNNING, b"21"),),
    )
    with pytest.raises(StateTransitionError, match="before the run"):
        await store.commit(
            invalid,
            expected_revision=0,
            events=(EventDraft(EventKind.NODE_STARTED, "first", "attempt"),),
        )
    assert await store.get("run") == before
