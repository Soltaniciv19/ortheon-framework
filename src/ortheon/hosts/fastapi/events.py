"""Bounded, cursor-based delivery of committed lifecycle events."""

import asyncio
import json
import logging
from collections.abc import AsyncIterator
from dataclasses import asdict

from fastapi import HTTPException, Request, Response
from fastapi.responses import StreamingResponse
from ortheon import OrtheonRuntime, PersistenceError
from ortheon.core.contracts.run import EventPage

_PAGE_SIZE = 100
_POLL_INTERVAL = 1.0
_LOGGER = logging.getLogger(__name__)
_HEADERS = {"Cache-Control": "no-store, no-transform", "X-Accel-Buffering": "no"}


async def event_response(runtime: OrtheonRuntime, run_id: str, request: Request) -> Response:
    cursor = request.headers.get("Last-Event-ID", "0")
    if not (1 <= len(cursor) <= 19 and cursor.isascii() and cursor.isdecimal()):
        raise HTTPException(400, "Invalid Last-Event-ID.")
    after = int(cursor)
    page = await runtime.read_events(run_id, after=after, limit=_PAGE_SIZE)
    if after > page.latest.sequence:
        raise HTTPException(400, "Last-Event-ID is ahead of the run.")
    if page.settled and not page.events:
        return Response(status_code=204, headers=_HEADERS)
    return StreamingResponse(
        _stream_events(runtime, run_id, after, page),
        media_type="text/event-stream",
        headers=_HEADERS,
    )


async def _stream_events(
    runtime: OrtheonRuntime, run_id: str, after: int, page: EventPage
) -> AsyncIterator[str]:
    while True:
        for event in page.events:
            payload = json.dumps(
                {**asdict(event), "timestamp": event.timestamp.isoformat()},
                separators=(",", ":"),
            )
            yield f"id: {event.sequence}\nevent: {event.kind}\ndata: {payload}\n\n"
            after = event.sequence
        if after == page.latest.sequence:
            if page.settled:
                return
            if not page.events:
                yield ": keep-alive\n\n"
            await asyncio.sleep(_POLL_INTERVAL)
        try:
            page = await runtime.read_events(run_id, after=after, limit=_PAGE_SIZE)
        except PersistenceError:
            _LOGGER.warning("Unable to read committed run events.")
            return
