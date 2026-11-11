"""Run with Uvicorn from the repository root. See the FastAPI host README."""

import os
from secrets import compare_digest
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from ortheon import ExecutionContext, Node, NodeResult, Workflow, sqlite_runtime
from ortheon.hosts.fastapi import mount_ortheon

_TOKEN = os.environ["ORTHEON_API_TOKEN"].encode()
if not _TOKEN:
    raise ValueError("Set a nonempty ORTHEON_API_TOKEN for the example.")


async def authorize(
    credentials: Annotated[
        HTTPAuthorizationCredentials | None, Depends(HTTPBearer(auto_error=False))
    ],
) -> None:
    if credentials is None or not compare_digest(credentials.credentials.encode(), _TOKEN):
        raise HTTPException(401, "Authentication required.", headers={"WWW-Authenticate": "Bearer"})


async def double(value: int, context: ExecutionContext) -> NodeResult[int]:
    return NodeResult(value * 2)


workflow = Workflow(
    id="double",
    nodes=(Node("double", double, int, int),),
    entry="double",
    terminals=frozenset({"double"}),
    input_schema=int,
)
app = FastAPI()
mount_ortheon(
    app,
    sqlite_runtime(os.environ.get("ORTHEON_API_DB", "ortheon-http.db")),
    [workflow],
    authorize=authorize,
)
