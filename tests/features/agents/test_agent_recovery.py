import asyncio
import json
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest

from ortheon import (
    Agent,
    AgentLimits,
    AttemptStatus,
    ContextPolicy,
    EventKind,
    EvidenceKind,
    ExecutionContext,
    FinalAnswer,
    ModelProvider,
    ModelRequest,
    ModelResponse,
    Node,
    NodeResult,
    PersistenceError,
    RunStatus,
    UncertainEffectError,
    Workflow,
    sqlite_runtime,
)

_INTERRUPT = """
import asyncio
import os
import sys

from pydantic import BaseModel
from ortheon import Agent, AgentLimits, ContextPolicy, Tool, ToolCall, Workflow, sqlite_runtime

class Arguments(BaseModel):
    value: int

async def tool(arguments, invocation):
    if sys.argv[2] == "during_tool":
        os._exit(73)
    return 6

class Provider:
    async def complete(self, request):
        if request.history:
            os._exit(74)
        return ToolCall(call_id="call-1", name="double", arguments={"value": 3})

async def main():
    agent = Agent(
        Provider(),
        AgentLimits(2, 1, 5, 4096),
        ContextPolicy(8192, 1),
        tools=(Tool("double", "Double a number.", Arguments, int, tool),),
        authorize=lambda invocation, arguments: True,
    )
    definition = Workflow("agent", (agent.node("ask"),), "ask", frozenset({"ask"}), str)
    async with sqlite_runtime(sys.argv[1]) as runtime:
        await runtime.run(definition, input="Double 3", run_id="agent")

asyncio.run(main())
"""


class UnexpectedProvider:
    async def complete(self, request: ModelRequest) -> ModelResponse:
        pytest.fail("Recovery attempted a new model call.")


def definition(provider: ModelProvider) -> Workflow:
    agent = Agent(provider, AgentLimits(2, 1, 5, 4096), ContextPolicy(8192, 1))
    return Workflow("agent", (agent.node("ask"),), "ask", frozenset({"ask"}), str)


class AnswerProvider:
    async def complete(self, request: ModelRequest) -> ModelResponse:
        return FinalAnswer(text="Six")


@pytest.mark.parametrize(
    ("mode", "exit_code", "last_kind", "payload"),
    [
        ("during_tool", 73, EvidenceKind.TOOL_INTENT, b'{"arguments":{"value":3},"name":"double"}'),
        ("after_receipt", 74, EvidenceKind.TOOL_SUCCEEDED, b"6"),
    ],
)
async def test_interrupted_agent_pauses_with_its_last_committed_evidence(
    tmp_path: Path, mode: str, exit_code: int, last_kind: EvidenceKind, payload: bytes
) -> None:
    database = tmp_path / "runs.db"
    process = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-c", _INTERRUPT, str(database), mode],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert process.returncode == exit_code, process.stderr
    async with sqlite_runtime(database) as runtime:
        previous = await runtime.inspect("agent")
        last_record = previous.snapshot.attempts[-1].evidence[-1]
        assert (last_record.kind, last_record.payload_json) == (last_kind, payload)
        with pytest.raises(UncertainEffectError):
            await runtime.resume(definition(UnexpectedProvider()), run_id="agent")
        stored = await runtime.inspect("agent")
    assert stored.snapshot.status is RunStatus.PAUSED
    assert len(stored.snapshot.attempts) == 1
    assert stored.snapshot.attempts[-1].status is AttemptStatus.UNCERTAIN
    assert stored.snapshot.attempts[-1].evidence == previous.snapshot.attempts[-1].evidence
    assert stored.events[: len(previous.events)] == previous.events
    assert stored.events[-1].kind is EventKind.RUN_PAUSED


async def test_saved_agent_candidate_resumes_without_repeating_provider(tmp_path: Path) -> None:
    database = tmp_path / "runs.db"
    async with sqlite_runtime(database):
        pass
    with closing(sqlite3.connect(database, autocommit=True)) as connection:
        connection.execute("""
            CREATE TRIGGER reject_completion BEFORE INSERT ON run_events
            WHEN NEW.sequence = 7
            BEGIN SELECT RAISE(ABORT, 'injected completion failure'); END
            """)
    async with sqlite_runtime(database) as runtime:
        with pytest.raises(PersistenceError):
            await runtime.run(definition(AnswerProvider()), input="Double 3", run_id="agent")
        stored = await runtime.inspect("agent")
        assert stored.snapshot.attempts[-1].status is AttemptStatus.VALIDATING
        assert stored.events[-1].kind is EventKind.NODE_VALIDATING
    with closing(sqlite3.connect(database, autocommit=True)) as connection:
        connection.execute("DROP TRIGGER reject_completion")
    async with sqlite_runtime(database) as runtime:
        assert await runtime.inspect("agent") == stored
        result = await runtime.resume(definition(UnexpectedProvider()), run_id="agent")
    assert result.output == "Six"
    assert result.run.attempts[-1].evidence == stored.snapshot.attempts[-1].evidence


async def test_reopen_phase_two_record_without_evidence_field(tmp_path: Path) -> None:
    async def passthrough(value: str, context: ExecutionContext) -> NodeResult[str]:
        return NodeResult(value)

    graph = Workflow(
        "old", (Node("step", passthrough, str, str),), "step", frozenset({"step"}), str
    )
    database = tmp_path / "runs.db"
    async with sqlite_runtime(database) as runtime:
        await runtime.run(graph, input="unchanged", run_id="old")
        expected = await runtime.inspect("old")
    with closing(sqlite3.connect(database, autocommit=True)) as connection:
        (payload,) = connection.execute("SELECT snapshot FROM runs").fetchone()
        snapshot = json.loads(payload)
        del snapshot["attempts"][0]["evidence"]
        connection.execute("UPDATE runs SET snapshot = ?", (json.dumps(snapshot).encode(),))
    async with sqlite_runtime(database) as runtime:
        assert await runtime.inspect("old") == expected
