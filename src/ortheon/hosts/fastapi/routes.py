"""Translate authorized HTTP requests into local runtime commands and queries."""

import asyncio
import logging
from collections.abc import AsyncIterator, Callable, Coroutine, Iterable
from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext
from datetime import datetime
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, JsonValue, ValidationError

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request, Response
from ortheon import (
    FailureCode,
    InputValidationError,
    OrtheonRuntime,
    PersistenceError,
    RecoveryError,
    RevisionConflict,
    RunExecutionError,
    RunNotFound,
    RunResult,
    RunStatus,
    RuntimeClosedError,
    StateTransitionError,
    UncertainEffectError,
    Workflow,
)
from ortheon.core.contracts.values import decode_value
from ortheon.hosts.fastapi.events import event_response

_LOGGER = logging.getLogger(__name__)


class _CreateRun(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    workflow_id: str
    input: object
    run_id: UUID | None = None


class _AcceptedRun(BaseModel):
    run_id: str


class _RunView(BaseModel):
    run_id: str
    workflow_id: str
    workflow_version: str
    status: RunStatus
    revision: int
    output: JsonValue
    failure_code: FailureCode | None


class _CheckpointView(BaseModel):
    revision: int
    last_event_sequence: int
    schema_version: int
    timestamp: datetime


@asynccontextmanager
async def _runtime_errors() -> AsyncIterator[None]:
    try:
        yield
    except InputValidationError:
        raise HTTPException(422, "Workflow input failed validation.") from None
    except RunNotFound:
        raise HTTPException(404, "Run not found.") from None
    except RevisionConflict:
        raise HTTPException(409, "Run ID already exists or run is active.") from None
    except RecoveryError:
        raise HTTPException(409, "Run cannot be resumed with this runtime or workflow.") from None
    except PersistenceError, RuntimeClosedError:
        raise HTTPException(503, "Runtime is unavailable.") from None


async def _create_request(request: Request, max_body_bytes: int) -> _CreateRun:
    content_type = request.headers.get("Content-Type", "").partition(";")[0].strip().lower()
    if content_type != "application/json":
        raise HTTPException(415, "Expected application/json.")
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > max_body_bytes:
            raise HTTPException(413, "Run request is too large.")
        body.extend(chunk)
    try:
        return _CreateRun.model_validate_json(body)
    except ValidationError:
        raise HTTPException(422, "Invalid run request.") from None


def mount_ortheon(
    api: FastAPI,
    runtime: OrtheonRuntime | AbstractAsyncContextManager[OrtheonRuntime],
    workflows: Iterable[Workflow],
    *,
    authorize: Callable[..., object],
    prefix: str = "/ortheon",
    max_active_runs: int = 32,
    max_body_bytes: int = 1024 * 1024,
) -> None:
    """Mount run commands and inspection on an app using its runtime and auth policy.

    Call during app setup, before startup. The authorization dependency must
    raise to reject a request. Pass an app-owned runtime or a context manager
    that the router enters on startup. The router cancels and joins its own
    submissions before exiting the context on shutdown.
    """
    if not callable(authorize):
        raise TypeError("An authorization dependency is required.")
    if max_active_runs < 1 or max_body_bytes < 1:
        raise ValueError("max_active_runs and max_body_bytes must be positive.")
    registry: dict[str, Workflow] = {}
    for workflow in workflows:
        if workflow.id in registry:
            raise ValueError(f"Duplicate workflow ID: {workflow.id}")
        registry[workflow.id] = workflow

    runtime_context = nullcontext(runtime) if isinstance(runtime, OrtheonRuntime) else runtime
    host: _RunCommands | None = None

    @asynccontextmanager
    async def lifespan(_: object) -> AsyncIterator[None]:
        nonlocal host
        if host is not None:
            raise RuntimeError("The FastAPI host already has an active lifespan.")
        async with runtime_context as opened:
            commands = host = _RunCommands(opened, max_active_runs)
            try:
                yield
            finally:
                host = None
                await commands.close()

    def get_host() -> _RunCommands:
        if host is None:
            raise HTTPException(503, "Runtime is unavailable.")
        return host

    router = APIRouter(prefix=prefix, dependencies=[Depends(authorize)], lifespan=lifespan)

    @router.post(
        "/runs",
        status_code=202,
        openapi_extra={
            "requestBody": {
                "required": True,
                "content": {"application/json": {"schema": _CreateRun.model_json_schema()}},
            }
        },
    )
    async def create_run(request: Request) -> _AcceptedRun:
        submission = await _create_request(request, max_body_bytes)
        workflow = registry.get(submission.workflow_id)
        if workflow is None:
            raise HTTPException(404, "Workflow not found.")
        run_id = str(submission.run_id or uuid4())
        commands = get_host()
        async with _runtime_errors():
            return await commands.submit(
                run_id,
                lambda admitted: commands.runtime.run(
                    workflow, input=submission.input, run_id=run_id, admitted=admitted
                ),
            )

    @router.get("/runs/{run_id}")
    async def inspect_run(run_id: str, response: Response) -> _RunView:
        async with _runtime_errors():
            stored = await get_host().runtime.inspect(run_id)
        response.headers["Cache-Control"] = "no-store"
        run = stored.snapshot
        return _RunView(
            run_id=run.run_id,
            workflow_id=run.workflow_id,
            workflow_version=run.workflow_version,
            status=run.status,
            revision=run.revision,
            output=decode_value(run.output_json) if run.output_json is not None else None,
            failure_code=run.failure.code if run.failure is not None else None,
        )

    @router.get("/runs/{run_id}/checkpoints")
    async def inspect_checkpoint(run_id: str) -> _CheckpointView:
        async with _runtime_errors():
            checkpoint = (await get_host().runtime.inspect(run_id)).checkpoint
        return _CheckpointView(
            revision=checkpoint.snapshot.revision,
            last_event_sequence=checkpoint.last_event_sequence,
            schema_version=checkpoint.schema_version,
            timestamp=checkpoint.timestamp,
        )

    @router.post("/runs/{run_id}/cancel")
    async def cancel_run(run_id: str) -> dict[str, bool]:
        async with _runtime_errors():
            try:
                return {"cancel_requested": await get_host().runtime.cancel(run_id)}
            except StateTransitionError:
                raise HTTPException(409, "Run is not owned by this runtime.") from None

    @router.post("/runs/{run_id}/resume", status_code=202)
    async def resume_run(run_id: str) -> _AcceptedRun:
        commands = get_host()
        async with _runtime_errors():
            stored = await commands.runtime.inspect(run_id)
            workflow = registry.get(stored.snapshot.workflow_id)
            if workflow is None:
                raise HTTPException(409, "Original workflow is unavailable.")
            return await commands.submit(
                run_id,
                lambda admitted: commands.runtime.resume(
                    workflow, run_id=run_id, admitted=admitted
                ),
            )

    @router.get(
        "/runs/{run_id}/events",
        response_class=Response,
        responses={200: {"content": {"text/event-stream": {}}}, 204: {"description": "Caught up"}},
    )
    async def events(run_id: str, request: Request) -> Response:
        async with _runtime_errors():
            return await event_response(get_host().runtime, run_id, request)

    api.include_router(router)


class _RunCommands:
    def __init__(self, runtime: OrtheonRuntime, capacity: int) -> None:
        self.runtime = runtime
        self._capacity = capacity
        self._closing = False
        self._tasks: set[asyncio.Task[RunResult]] = set()

    async def submit(
        self,
        run_id: str,
        execute: Callable[[asyncio.Event], Coroutine[object, object, RunResult]],
    ) -> _AcceptedRun:
        if self._closing or len(self._tasks) >= self._capacity:
            raise HTTPException(503, "Run capacity is unavailable.")
        admitted = asyncio.Event()
        task = asyncio.create_task(execute(admitted))
        self._tasks.add(task)

        def completed(finished: asyncio.Task[RunResult]) -> None:
            self._tasks.discard(finished)
            if finished.cancelled():
                return
            error = finished.exception()
            if (
                admitted.is_set()
                and error is not None
                and not isinstance(error, (RunExecutionError, UncertainEffectError))
            ):
                _LOGGER.error("Admitted run driver stopped (%s).", type(error).__name__)

        task.add_done_callback(completed)
        waiter = asyncio.create_task(admitted.wait())
        try:
            await asyncio.wait((task, waiter), return_when=asyncio.FIRST_COMPLETED)
            if not admitted.is_set():
                await task
        finally:
            waiter.cancel()
        return _AcceptedRun(run_id=run_id)

    async def close(self) -> None:
        self._closing = True
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
