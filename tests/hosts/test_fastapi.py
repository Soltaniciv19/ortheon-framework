import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import uuid4

import pytest
from fastapi import FastAPI, HTTPException, Request
from httpx import ASGITransport, AsyncClient
from starlette.types import Message, Scope

from ortheon import (
    EventKind,
    ExecutionContext,
    Node,
    NodeResult,
    PersistenceError,
    RunStatus,
    Workflow,
    compile_workflow,
    local_runtime,
    sqlite_runtime,
)
from ortheon.core.contracts.run import EventDraft, NodeRecord, NodeStatus, StoredRun, WorkflowRun
from ortheon.features.execution._connectors.memory_run_store import InMemoryRunStore
from ortheon.features.execution._connectors.sqlite_run_store import open_sqlite_store
from ortheon.hosts.fastapi import mount_ortheon

_HEADERS = {"Authorization": "Bearer test"}
_RUNS = "/ortheon/runs"


async def authorize(request: Request) -> None:
    if request.headers.get("Authorization") != _HEADERS["Authorization"]:
        raise HTTPException(401, "Authentication required.")
    if request.path_params.get("run_id") == "private":
        raise HTTPException(403, "Run access denied.")


def workflow(
    entered: asyncio.Event,
    release: asyncio.Event,
    *,
    fails: bool = False,
) -> Workflow:
    async def double(value: int, context: ExecutionContext) -> NodeResult[int]:
        entered.set()
        await release.wait()
        if fails:
            raise RuntimeError("private handler detail")
        return NodeResult(value * 2)

    return Workflow(
        "double", (Node("double", double, int, int),), "double", frozenset({"double"}), int
    )


@asynccontextmanager
async def client(
    api: FastAPI, *, authorized: bool = True, lifespan: bool = True
) -> AsyncIterator[AsyncClient]:
    @asynccontextmanager
    async def no_lifespan() -> AsyncIterator[None]:
        yield

    context = api.router.lifespan_context(api) if lifespan else no_lifespan()
    async with (
        context,
        AsyncClient(
            transport=ASGITransport(app=api),
            base_url="http://test",
            headers=_HEADERS if authorized else {},
            timeout=None,
        ) as http,
    ):
        yield http


async def test_create_inspect_checkpoint_and_reconnect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("ortheon.hosts.fastapi.events._PAGE_SIZE", 2)
    entered, release = asyncio.Event(), asyncio.Event()
    api = FastAPI()
    async with local_runtime() as runtime:
        mount_ortheon(api, runtime, [workflow(entered, release)], authorize=authorize)
        async with client(api) as http, asyncio.timeout(5):
            response = await http.post(_RUNS, json={"workflow_id": "double", "input": 21})
            assert response.status_code == 202
            run_id = response.json()["run_id"]
            await entered.wait()
            path = f"{_RUNS}/{run_id}"
            inspection = await http.get(path)
            assert inspection.headers["cache-control"] == "no-store"
            view = inspection.json()
            assert view["status"] == "running"
            assert view["output"] is None
            checkpoint = (await http.get(f"{path}/checkpoints")).json()
            assert checkpoint["revision"] == view["revision"]
            assert checkpoint["last_event_sequence"] == 4
            release.set()
            stream = await http.get(f"{path}/events", headers={"Last-Event-ID": "2"})
            assert stream.status_code == 200
            assert stream.headers["content-type"].startswith("text/event-stream")
            stored = await runtime.inspect(run_id)
            payloads = [
                json.loads(line.removeprefix("data: "))
                for line in stream.text.splitlines()
                if line.startswith("data: ")
            ]
            assert [event["sequence"] for event in payloads] == [
                event.sequence for event in stored.events[2:]
            ]
            assert payloads[-1]["kind"] == "run_completed"
            assert all("input" not in event and "output" not in event for event in payloads)
            assert "id: 3\nevent: run_started\n" in stream.text
            view = (await http.get(path)).json()
            assert (view["status"], view["output"], view["failure_code"]) == ("completed", 42, None)
            latest = str(stored.checkpoint.last_event_sequence)
            assert (
                await http.get(f"{path}/events", headers={"Last-Event-ID": latest})
            ).status_code == 204
            for invalid in ("-1", "999", "x", "9" * 20):
                assert (
                    await http.get(f"{path}/events", headers={"Last-Event-ID": invalid})
                ).status_code == 400
            assert (await http.post(f"{path}/cancel")).json() == {"cancel_requested": False}


async def test_auth_applies_to_every_route_before_runtime_access() -> None:
    api = FastAPI()
    async with local_runtime() as runtime:
        mount_ortheon(api, runtime, [], authorize=authorize)
        async with client(api, authorized=False) as http:
            for method, suffix in (
                ("POST", ""),
                ("GET", "/private"),
                ("GET", "/private/checkpoints"),
                ("GET", "/private/events"),
                ("POST", "/private/cancel"),
                ("POST", "/private/resume"),
            ):
                response = await http.request(method, _RUNS + suffix, content=b"malformed")
                assert response.status_code == 401
            assert (await http.get(f"{_RUNS}/private/events", headers=_HEADERS)).status_code == 403


async def test_validation_capacity_duplicates_and_failure_redaction() -> None:
    api = FastAPI()
    entered, release = asyncio.Event(), asyncio.Event()
    async with local_runtime() as runtime:
        mount_ortheon(
            api,
            runtime,
            [workflow(entered, release, fails=True)],
            authorize=authorize,
            prefix="/custom",
            max_body_bytes=256,
            max_active_runs=1,
        )
        path = "/custom/runs"
        async with client(api) as http, asyncio.timeout(5):
            unknown = await http.post(path, json={"workflow_id": "unknown", "input": 21})
            assert unknown.status_code == 404
            invalid = await http.post(path, json={"workflow_id": "double", "input": "private"})
            assert invalid.status_code == 422
            assert "private" not in invalid.text
            json_header = {"Content-Type": "application/json"}
            bad_body = await http.post(path, content=b'{"secret":"private"', headers=json_header)
            assert bad_body.status_code == 422
            assert "private" not in bad_body.text
            assert (
                await http.post(path, content=b"x" * 257, headers=json_header)
            ).status_code == 413
            assert (await http.post(path, content=b"x")).status_code == 415
            assert (await http.get(f"{path}/missing/events")).status_code == 404
            run_id = str(uuid4())
            body = {"workflow_id": "double", "input": 21, "run_id": run_id}
            assert (await http.post(path, json=body)).status_code == 202
            await entered.wait()
            assert (
                await http.post(path, json={"workflow_id": "double", "input": 9})
            ).status_code == 503
            release.set()
            events = await http.get(f"{path}/{run_id}/events")
            assert "event: run_failed" in events.text
            assert "private handler detail" not in events.text
            view = (await http.get(f"{path}/{run_id}")).json()
            assert view["failure_code"] == "handler"
            assert (await http.post(path, json=body)).status_code == 409
            assert (await http.post(f"{path}/{run_id}/resume")).status_code == 409


async def test_active_stream_disconnect_then_cancel_and_replay() -> None:
    api = FastAPI()
    entered, release = asyncio.Event(), asyncio.Event()
    async with local_runtime() as runtime:
        mount_ortheon(api, runtime, [workflow(entered, release)], authorize=authorize)
        async with client(api) as http, asyncio.timeout(5):
            response = await http.post(_RUNS, json={"workflow_id": "double", "input": 21})
            run_id = response.json()["run_id"]
            await entered.wait()
            path = f"{_RUNS}/{run_id}"
            disconnect = asyncio.Event()
            scope: Scope = {
                "type": "http",
                "asgi": {"version": "3.0", "spec_version": "2.3"},
                "http_version": "1.1",
                "method": "GET",
                "path": f"{path}/events",
                "headers": [(b"authorization", b"Bearer test"), (b"last-event-id", b"3")],
                "query_string": b"",
            }

            async def receive() -> Message:
                await disconnect.wait()
                return {"type": "http.disconnect"}

            async def send(message: Message) -> None:
                if message["type"] == "http.response.body" and message.get("body"):
                    assert b"id: 4\nevent: node_started\n" in message["body"]
                    disconnect.set()

            await api(scope, receive, send)
            assert disconnect.is_set()
            assert (await runtime.inspect(run_id)).snapshot.status == RunStatus.RUNNING
            assert (await http.post(f"{path}/cancel")).json() == {"cancel_requested": True}
            stream = await http.get(f"{path}/events", headers={"Last-Event-ID": "4"})
            assert "event: node_started" not in stream.text
            assert "event: run_cancelling" in stream.text
            assert "event: run_cancelled" in stream.text


async def test_shutdown_joins_admitted_work_and_requires_lifespan() -> None:
    api = FastAPI()
    entered, release = asyncio.Event(), asyncio.Event()
    async with local_runtime() as runtime, asyncio.timeout(5):
        mount_ortheon(api, runtime, [workflow(entered, release)], authorize=authorize)
        body = {"workflow_id": "double", "input": 21}
        async with client(api, lifespan=False) as http:
            assert (await http.post(_RUNS, json=body)).status_code == 503
        async with client(api) as http:
            response = await http.post(_RUNS, json=body)
            assert response.status_code == 202
            run_id = response.json()["run_id"]
            await entered.wait()
        stored = await runtime.inspect(run_id)
        assert stored.snapshot.status == RunStatus.CANCELLED
        assert stored.snapshot.cancel_requested
        assert stored.events[-1].kind == EventKind.RUN_CANCELLED


async def test_failed_initial_commit_is_not_acknowledged() -> None:
    class RejectCreation(InMemoryRunStore):
        async def commit(
            self,
            run: WorkflowRun,
            *,
            expected_revision: int | None,
            events: tuple[EventDraft, ...],
        ) -> StoredRun:
            if expected_revision is None:
                raise PersistenceError("private database detail")
            return await super().commit(run, expected_revision=expected_revision, events=events)

    entered = asyncio.Event()
    api = FastAPI()
    async with local_runtime(store=RejectCreation()) as runtime:
        mount_ortheon(api, runtime, [workflow(entered, asyncio.Event())], authorize=authorize)
        async with client(api) as http:
            response = await http.post(_RUNS, json={"workflow_id": "double", "input": 21})
            assert response.status_code == 503
            assert "private" not in response.text
            assert not entered.is_set()


async def test_resume_sqlite_checkpoint_and_stream_across_reopen(tmp_path: Path) -> None:
    database = tmp_path / "phase4.db"
    entered, release = asyncio.Event(), asyncio.Event()
    definition = workflow(entered, release)
    initial = WorkflowRun(
        run_id="recover",
        workflow_id=definition.id,
        workflow_version=definition.version,
        fingerprint=compile_workflow(definition).fingerprint,
        status=RunStatus.CREATED,
        revision=0,
        input_json=b"21",
        state_json=b"{}",
        nodes=(NodeRecord("double", NodeStatus.READY),),
        cursor="double",
    )
    async with open_sqlite_store(database) as store:
        await store.commit(
            initial,
            expected_revision=None,
            events=(EventDraft(EventKind.RUN_CREATED), EventDraft(EventKind.NODE_READY, "double")),
        )
    api = FastAPI()
    path = f"{_RUNS}/recover"
    mount_ortheon(api, sqlite_runtime(database), [definition], authorize=authorize)
    async with client(api) as http, asyncio.timeout(5):
        assert (await http.get(path)).json()["status"] == "created"
        assert (await http.post(f"{path}/resume")).status_code == 202
        await entered.wait()
        assert (await http.post(f"{path}/resume")).status_code == 409
        release.set()
        events = await http.get(f"{path}/events", headers={"Last-Event-ID": "2"})
        assert "event: run_created" not in events.text
        assert "event: run_completed" in events.text
        assert (await http.get(path)).json()["output"] == 42
        assert (await http.post(f"{path}/resume")).status_code == 409
    async with sqlite_runtime(database) as reopened:
        page = await reopened.read_events("recover", after=2, limit=2)
        assert [event.sequence for event in page.events] == [3, 4]
        assert page.latest.kind == EventKind.RUN_COMPLETED
