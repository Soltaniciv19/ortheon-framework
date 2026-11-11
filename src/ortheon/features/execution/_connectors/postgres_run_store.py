"""PostgreSQL checkpoints and a leased, co-located dispatch outbox."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import cast
from uuid import uuid4

from psycopg import AsyncConnection, Error
from psycopg.rows import TupleRow
from pydantic import TypeAdapter, ValidationError
from pydantic_core import PydanticSerializationError

from ortheon.core.contracts.run import (
    Checkpoint,
    EventDraft,
    EventKind,
    EventPage,
    ExecutionEvent,
    RunStatus,
    StoredRun,
    WorkflowRun,
)
from ortheon.core.errors import (
    LeaseLostError,
    PersistenceError,
    RevisionConflict,
    RunNotFound,
    StateTransitionError,
)
from ortheon.core.state_machine import validate_snapshot
from ortheon.features.execution._connectors.commit_records import prepare_commit

_RUN = TypeAdapter[WorkflowRun](WorkflowRun)
_EVENT = TypeAdapter[ExecutionEvent](ExecutionEvent)
_SETTLED = {RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED, RunStatus.PAUSED}
_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS ortheon_format ("
    "singleton boolean PRIMARY KEY DEFAULT TRUE CHECK (singleton), version integer NOT NULL)",
    "INSERT INTO ortheon_format (version) VALUES (1) ON CONFLICT DO NOTHING",
    """
    CREATE TABLE IF NOT EXISTS ortheon_runs (
        run_id text PRIMARY KEY,
        revision bigint NOT NULL,
        status text NOT NULL,
        last_event_sequence bigint NOT NULL,
        snapshot bytea NOT NULL,
        dispatch_at timestamptz DEFAULT clock_timestamp(),
        lease_token text,
        lease_until timestamptz,
        CHECK ((lease_token IS NULL) = (lease_until IS NULL))
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS ortheon_events (
        run_id text NOT NULL REFERENCES ortheon_runs(run_id),
        sequence bigint NOT NULL,
        event bytea NOT NULL,
        PRIMARY KEY (run_id, sequence)
    )
    """,
    "CREATE INDEX IF NOT EXISTS ortheon_dispatch ON ortheon_runs (dispatch_at, run_id)"
    " WHERE dispatch_at IS NOT NULL",
)


@asynccontextmanager
async def open_postgres_store(dsn: str) -> AsyncIterator[PostgresRunStore]:
    """Open one process-local session and initialize the versioned store."""
    try:
        connection = await AsyncConnection.connect(dsn, autocommit=True, connect_timeout=5)
    except Error:
        raise PersistenceError("Could not connect to PostgreSQL.") from None
    async with connection:
        store = PostgresRunStore(_Session(connection))
        await store.initialize()
        yield store


class _Session:
    def __init__(self, connection: AsyncConnection[TupleRow]) -> None:
        self.connection = connection
        self.lock = asyncio.Lock()

    @asynccontextmanager
    async def access(self) -> AsyncIterator[AsyncConnection[TupleRow]]:
        async with self.lock:
            try:
                yield self.connection
            except Error:
                raise PersistenceError("PostgreSQL operation failed. Inspect the run.") from None


class PostgresRunStore:
    """One session with a submitter view or an exclusive per-run worker view."""

    def __init__(self, session: _Session, *, lease: tuple[str, str] | None = None) -> None:
        self._session = session
        self._lease = lease
        self._fenced = False

    async def initialize(self) -> None:
        async with self._session.access() as db, db.transaction():
            await db.execute("SET statement_timeout = '5s'")
            await db.execute("SET idle_in_transaction_session_timeout = '10s'")
            # Serialize schema creation when multiple hosts open a fresh database.
            await db.execute("SELECT pg_advisory_xact_lock(1330795592)")
            await db.execute(_SCHEMA[0])
            await db.execute(_SCHEMA[1])
            version = await (await db.execute("SELECT version FROM ortheon_format")).fetchone()
            if version != (1,):
                raise PersistenceError("Unsupported Ortheon PostgreSQL format.")
            for statement in _SCHEMA[2:]:
                await db.execute(statement)

    def for_lease(self, run_id: str, token: str) -> PostgresRunStore:
        return PostgresRunStore(self._session, lease=(run_id, token))

    def fence(self) -> None:
        """Stop this view from writing before interrupting its driver locally."""
        self._fenced = True

    async def claim(self, run_id: str, lease_seconds: float) -> tuple[str, RunStatus] | None:
        token = str(uuid4())
        async with self._session.access() as db:
            row = await (
                await db.execute(
                    """
                    UPDATE ortheon_runs SET lease_token = %s,
                        lease_until = clock_timestamp() + %s * interval '1 second'
                    WHERE run_id = %s AND dispatch_at IS NOT NULL
                        AND (lease_until IS NULL OR lease_until <= clock_timestamp())
                    RETURNING status
                    """,
                    (token, lease_seconds, run_id),
                )
            ).fetchone()
        return None if row is None else (token, RunStatus(row[0]))

    async def renew(self, run_id: str, token: str, lease_seconds: float) -> RunStatus | None:
        async with self._session.access() as db:
            row = await (
                await db.execute(
                    """
                    UPDATE ortheon_runs
                    SET lease_until = clock_timestamp() + %s * interval '1 second'
                    WHERE run_id = %s AND lease_token = %s AND lease_until > clock_timestamp()
                        AND dispatch_at IS NOT NULL
                    RETURNING status
                    """,
                    (lease_seconds, run_id, token),
                )
            ).fetchone()
        return None if row is None else RunStatus(row[0])

    async def release(self, run_id: str, token: str) -> None:
        async with self._session.access() as db:
            await db.execute(
                """
                UPDATE ortheon_runs SET lease_token = NULL, lease_until = NULL,
                    dispatch_at = CASE WHEN dispatch_at IS NOT NULL THEN clock_timestamp() END
                WHERE run_id = %s AND lease_token = %s
                """,
                (run_id, token),
            )

    async def reserve_dispatch(self, retry_seconds: float) -> str | None:
        async with self._session.access() as db:
            row = await (
                await db.execute(
                    """
                    WITH due AS (
                        SELECT run_id FROM ortheon_runs
                        WHERE dispatch_at <= clock_timestamp()
                            AND (lease_until IS NULL OR lease_until <= clock_timestamp())
                        ORDER BY dispatch_at, run_id LIMIT 1 FOR UPDATE SKIP LOCKED
                    )
                    UPDATE ortheon_runs AS runs
                    SET dispatch_at = clock_timestamp() + %s * interval '1 second'
                    FROM due WHERE runs.run_id = due.run_id RETURNING runs.run_id
                    """,
                    (retry_seconds,),
                )
            ).fetchone()
        return None if row is None else cast(str, row[0])

    async def get(self, run_id: str) -> StoredRun:
        async with self._session.access() as db:
            stored = await _read_run(db, run_id)
        if stored is None:
            raise RunNotFound(f"Run not found: {run_id}")
        return stored

    async def read_events(self, run_id: str, *, after: int, limit: int) -> EventPage:
        async with self._session.access() as db:
            row = await (
                await db.execute(
                    """
                    SELECT r.last_event_sequence, e.event
                    FROM ortheon_runs r LEFT JOIN ortheon_events e
                      ON e.run_id = r.run_id AND e.sequence = r.last_event_sequence
                    WHERE r.run_id = %s
                    """,
                    (run_id,),
                )
            ).fetchone()
            if row is None:
                raise RunNotFound(f"Run not found: {run_id}")
            sequence, latest_payload = row
            latest = _decode_events(run_id, sequence, 1, ((latest_payload,),))[0]
            count = min(limit, max(sequence - after, 0))
            if count == 0:
                return EventPage((), latest)
            rows = await (
                await db.execute(
                    """
                    SELECT event FROM ortheon_events WHERE run_id = %s
                    AND sequence > %s AND sequence <= %s ORDER BY sequence
                    """,
                    (run_id, after, after + count),
                )
            ).fetchall()
            return EventPage(_decode_events(run_id, after + 1, count, rows), latest)

    async def commit(
        self,
        run: WorkflowRun,
        *,
        expected_revision: int | None,
        events: tuple[EventDraft, ...],
    ) -> StoredRun:
        if self._fenced or (self._lease is not None and self._lease[0] != run.run_id):
            raise LeaseLostError("The worker no longer owns this run.")
        if (
            self._lease is None
            and expected_revision is not None
            and (
                run.status is not RunStatus.CANCELLING
                or events != (EventDraft(EventKind.RUN_CANCELLING),)
            )
        ):
            raise LeaseLostError("Execution changes require a worker lease.")
        async with self._session.access() as db, db.transaction():
            if expected_revision is not None:
                row = await (
                    await db.execute(
                        "SELECT lease_token FROM ortheon_runs WHERE run_id = %s FOR UPDATE",
                        (run.run_id,),
                    )
                ).fetchone()
                if self._lease is not None and (row is None or row[0] != self._lease[1]):
                    raise LeaseLostError("The worker lease was replaced.")
            previous = await _read_run(db, run.run_id)
            stored = prepare_commit(previous, run, expected_revision, events)
            try:
                snapshot = _RUN.dump_json(run)
                event_rows = [
                    (run.run_id, event.sequence, _EVENT.dump_json(event))
                    for event in stored.events[
                        stored.checkpoint.last_event_sequence - len(events) :
                    ]
                ]
            except PydanticSerializationError:
                raise PersistenceError("PostgreSQL run records could not be encoded.") from None
            if expected_revision is None:
                if self._lease is not None:
                    raise LeaseLostError("A worker lease cannot admit a new run.")
                inserted = await db.execute(
                    """
                    INSERT INTO ortheon_runs
                    (run_id, revision, status, last_event_sequence, snapshot)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (run_id) DO NOTHING
                    """,
                    (
                        run.run_id,
                        run.revision,
                        run.status.value,
                        stored.checkpoint.last_event_sequence,
                        snapshot,
                    ),
                )
                if inserted.rowcount != 1:
                    raise RevisionConflict("The run identity already exists.")
            else:
                await self._update(db, stored, snapshot)
            async with db.cursor() as cursor:
                await cursor.executemany(
                    "INSERT INTO ortheon_events (run_id, sequence, event) VALUES (%s, %s, %s)",
                    event_rows,
                )
        return stored

    async def _update(
        self, db: AsyncConnection[TupleRow], stored: StoredRun, snapshot: bytes
    ) -> None:
        run = stored.snapshot
        # The row lock orders this check with takeovers and remote cancellation.
        if self._fenced:
            raise LeaseLostError("The worker no longer owns this run.")
        token = None if self._lease is None else self._lease[1]
        updated = await db.execute(
            """
            UPDATE ortheon_runs SET revision = %s, status = %s, last_event_sequence = %s,
                snapshot = %s, dispatch_at = CASE WHEN %s THEN NULL ELSE dispatch_at END
            WHERE run_id = %s
                AND (%s::text IS NULL OR (lease_token = %s AND lease_until > clock_timestamp()))
            """,
            (
                run.revision,
                run.status.value,
                stored.checkpoint.last_event_sequence,
                snapshot,
                run.status in _SETTLED,
                run.run_id,
                token,
                token,
            ),
        )
        if updated.rowcount != 1:
            raise LeaseLostError("The worker lease expired or was replaced.")


async def _read_run(db: AsyncConnection[TupleRow], run_id: str) -> StoredRun | None:
    row = await (
        await db.execute(
            """
            SELECT revision, status, last_event_sequence, snapshot
            FROM ortheon_runs WHERE run_id = %s
            """,
            (run_id,),
        )
    ).fetchone()
    if row is None:
        return None
    revision, status, sequence, snapshot = row
    rows = await (
        await db.execute(
            """
            SELECT event FROM ortheon_events WHERE run_id = %s AND sequence <= %s ORDER BY sequence
            """,
            (run_id, sequence),
        )
    ).fetchall()
    try:
        run = _RUN.validate_json(snapshot, strict=True)
        validate_snapshot(run)
    except ValidationError, StateTransitionError:
        raise PersistenceError("PostgreSQL run records are invalid.") from None
    events = _decode_events(run_id, 1, sequence, rows)
    if (
        run.run_id != run_id
        or run.revision != revision
        or run.status != status
        or not events
        or events[-1].revision != revision
    ):
        raise PersistenceError("PostgreSQL checkpoint and event history disagree.")
    return StoredRun(run, Checkpoint(run, sequence, events[-1].timestamp), events)


def _decode_events(
    run_id: str, start: int, count: int, rows: list[TupleRow] | tuple[TupleRow, ...]
) -> tuple[ExecutionEvent, ...]:
    try:
        events = tuple(_EVENT.validate_json(payload, strict=True) for (payload,) in rows)
    except ValidationError:
        raise PersistenceError("PostgreSQL run events are invalid.") from None
    if len(events) != count or any(
        event.run_id != run_id or event.sequence != sequence
        for sequence, event in enumerate(events, start=start)
    ):
        raise PersistenceError("PostgreSQL checkpoint and event history disagree.")
    return events
