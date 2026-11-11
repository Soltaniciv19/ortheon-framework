"""SQLite transactions over the run aggregate, checkpoint, and lifecycle history."""

import asyncio
import sqlite3
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager, contextmanager
from functools import partial
from pathlib import Path

from pydantic import TypeAdapter, ValidationError
from pydantic_core import PydanticSerializationError

from ortheon.core.contracts.run import (
    Checkpoint,
    EventDraft,
    EventPage,
    ExecutionEvent,
    StoredRun,
    WorkflowRun,
)
from ortheon.core.errors import (
    PersistenceError,
    RunNotFound,
    StateTransitionError,
    StoreOwnershipError,
)
from ortheon.core.state_machine import validate_snapshot
from ortheon.features.execution._connectors.commit_records import prepare_commit
from ortheon.features.execution._tasks import join_on_cancel

_APPLICATION_ID = 0x4F525448
_FORMAT_VERSION = 1
_RUN = TypeAdapter[WorkflowRun](WorkflowRun)
_EVENT = TypeAdapter[ExecutionEvent](ExecutionEvent)


@asynccontextmanager
async def open_sqlite_store(path: Path) -> AsyncIterator[SQLiteRunStore]:
    """Hold exclusive ownership from open through close, including cancelled startup."""
    store = SQLiteRunStore()
    try:
        await store._call(partial(store._open, path))
        yield store
    finally:
        await join_on_cancel(asyncio.create_task(store._call(store._close)))


class SQLiteRunStore:
    """One file-backed store owned by the SDK context for one event loop."""

    def __init__(self) -> None:
        self._connection: sqlite3.Connection | None = None
        self._lock = asyncio.Lock()

    async def get(self, run_id: str) -> StoredRun:
        return await self._call(partial(self._get, run_id))

    def _get(self, run_id: str) -> StoredRun:
        stored = _read_run(self._database, run_id)
        if stored is None:
            raise RunNotFound(f"Run not found: {run_id}")
        return stored

    async def read_events(self, run_id: str, *, after: int, limit: int) -> EventPage:
        return await self._call(partial(self._read_events, run_id, after, limit))

    def _read_events(self, run_id: str, after: int, limit: int) -> EventPage:
        connection = self._database
        row = connection.execute(
            """
            SELECT r.last_event_sequence, e.event
            FROM runs r LEFT JOIN run_events e
              ON e.run_id = r.run_id AND e.sequence = r.last_event_sequence
            WHERE r.run_id = ?
            """,
            (run_id,),
        ).fetchone()
        if row is None:
            raise RunNotFound(f"Run not found: {run_id}")
        sequence, latest_payload = row
        try:
            latest = _EVENT.validate_json(latest_payload, strict=True)
            events: tuple[ExecutionEvent, ...] = ()
            if after < sequence:
                rows = connection.execute(
                    "SELECT event FROM run_events WHERE run_id = ? AND sequence > ?"
                    " ORDER BY sequence LIMIT ?",
                    (run_id, after, min(limit, sequence - after)),
                )
                events = tuple(_EVENT.validate_json(payload, strict=True) for (payload,) in rows)
        except ValidationError:
            raise PersistenceError("SQLite run events are invalid.") from None
        if (
            latest.run_id != run_id
            or latest.sequence != sequence
            or len(events) != min(limit, max(sequence - after, 0))
            or any(
                event.run_id != run_id or event.sequence != expected
                for expected, event in enumerate(events, start=after + 1)
            )
        ):
            raise PersistenceError("SQLite checkpoint and event history disagree.")
        return EventPage(events, latest)

    async def commit(
        self,
        run: WorkflowRun,
        *,
        expected_revision: int | None,
        events: tuple[EventDraft, ...],
    ) -> StoredRun:
        return await self._call(partial(self._commit, run, expected_revision, events))

    async def _call[T](self, operation: Callable[[], T]) -> T:
        async with self._lock:
            try:
                return await join_on_cancel(asyncio.create_task(asyncio.to_thread(operation)))
            except sqlite3.Error as exc:
                raise PersistenceError("SQLite operation failed.") from exc

    @property
    def _database(self) -> sqlite3.Connection:
        if self._connection is None:
            raise PersistenceError("The SQLite run store is closed.")
        return self._connection

    def _open(self, path: Path) -> None:
        connection = sqlite3.connect(
            path.absolute(), timeout=0, autocommit=True, check_same_thread=False
        )
        self._connection = connection
        try:
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute("PRAGMA synchronous = FULL")
            connection.execute("PRAGMA locking_mode = EXCLUSIVE")
            with _transaction(connection, "BEGIN EXCLUSIVE"):
                _initialize(connection)
        except sqlite3.OperationalError as exc:
            if exc.sqlite_errorcode & 0xFF in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
                raise StoreOwnershipError("The SQLite database is already owned.") from exc
            raise

    def _close(self) -> None:
        if self._connection is not None:
            self._connection.close()
            self._connection = None

    def _commit(
        self, run: WorkflowRun, expected_revision: int | None, events: tuple[EventDraft, ...]
    ) -> StoredRun:
        connection = self._database
        with _transaction(connection, "BEGIN IMMEDIATE"):
            previous = _read_run(connection, run.run_id)
            stored = prepare_commit(previous, run, expected_revision, events)
            try:
                snapshot = _RUN.dump_json(stored.snapshot)
                event_rows = [
                    (event.run_id, event.sequence, _EVENT.dump_json(event))
                    for event in stored.events[-len(events) :]
                ]
            except PydanticSerializationError:
                raise PersistenceError("SQLite run records could not be encoded.") from None
            connection.execute(
                """
                INSERT INTO runs (run_id, revision, last_event_sequence, snapshot)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (run_id) DO UPDATE SET revision = excluded.revision,
                    last_event_sequence = excluded.last_event_sequence, snapshot = excluded.snapshot
                """,
                (run.run_id, run.revision, stored.checkpoint.last_event_sequence, snapshot),
            )
            connection.executemany(
                "INSERT INTO run_events (run_id, sequence, event) VALUES (?, ?, ?)", event_rows
            )
        return stored


@contextmanager
def _transaction(connection: sqlite3.Connection, begin: str) -> Iterator[None]:
    connection.execute(begin)
    try:
        yield
        connection.execute("COMMIT")
    finally:
        if connection.in_transaction:
            connection.execute("ROLLBACK")


def _initialize(connection: sqlite3.Connection) -> None:
    application_id = connection.execute("PRAGMA application_id").fetchone()[0]
    version = connection.execute("PRAGMA user_version").fetchone()[0]
    if application_id == _APPLICATION_ID and version == _FORMAT_VERSION:
        return
    if (
        application_id != 0
        or version != 0
        or connection.execute("SELECT 1 FROM sqlite_schema LIMIT 1").fetchone() is not None
    ):
        raise PersistenceError("Unsupported Ortheon SQLite format or nonempty foreign database.")
    connection.execute("""
        CREATE TABLE runs (
            run_id TEXT PRIMARY KEY,
            revision INTEGER NOT NULL,
            last_event_sequence INTEGER NOT NULL,
            snapshot BLOB NOT NULL
        )
        """)
    connection.execute("""
        CREATE TABLE run_events (
            run_id TEXT NOT NULL REFERENCES runs(run_id),
            sequence INTEGER NOT NULL,
            event BLOB NOT NULL,
            PRIMARY KEY (run_id, sequence)
        )
        """)
    connection.execute(f"PRAGMA application_id = {_APPLICATION_ID}")
    connection.execute(f"PRAGMA user_version = {_FORMAT_VERSION}")


def _read_run(connection: sqlite3.Connection, run_id: str) -> StoredRun | None:
    row = connection.execute(
        "SELECT revision, last_event_sequence, snapshot FROM runs WHERE run_id = ?", (run_id,)
    ).fetchone()
    if row is None:
        return None
    revision, sequence, snapshot = row
    rows = connection.execute(
        "SELECT event FROM run_events WHERE run_id = ? ORDER BY sequence", (run_id,)
    )
    try:
        run = _RUN.validate_json(snapshot, strict=True)
        validate_snapshot(run)
        events = tuple(_EVENT.validate_json(payload, strict=True) for (payload,) in rows)
    except ValidationError, StateTransitionError:
        raise PersistenceError("SQLite run records are invalid.") from None
    if (
        run.run_id != run_id
        or run.revision != revision
        or not events
        or len(events) != sequence
        or events[-1].revision != revision
        or any(
            event.run_id != run_id or event.sequence != index
            for index, event in enumerate(events, start=1)
        )
    ):
        raise PersistenceError("SQLite checkpoint and event history disagree.")
    return StoredRun(run, Checkpoint(run, sequence, events[-1].timestamp), events)
