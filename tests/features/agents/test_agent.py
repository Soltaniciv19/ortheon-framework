import asyncio
from collections.abc import Callable, Iterator
from dataclasses import replace
from typing import cast
from uuid import UUID

import pytest
from pydantic import BaseModel

from ortheon import (
    Agent,
    AgentLimits,
    AttemptEvidence,
    ContextPolicy,
    EventKind,
    EvidenceKind,
    ExecutionContext,
    FailureCode,
    FinalAnswer,
    ModelRequest,
    ModelResponse,
    Node,
    NodeResult,
    OrtheonRuntime,
    PersistenceError,
    RunExecutionError,
    RunStatus,
    StateTransitionError,
    Tool,
    ToolCall,
    ToolExchange,
    ToolInvocation,
    Workflow,
    local_runtime,
)
from ortheon.core.contracts.run import EventDraft, StoredRun, WorkflowRun
from ortheon.core.state_machine import validate_commit
from ortheon.features.execution._connectors.memory_run_store import InMemoryRunStore


class Arguments(BaseModel):
    value: int


def allow(invocation: ToolInvocation, arguments: BaseModel) -> bool:
    return invocation.tool_name == "double" and isinstance(arguments, Arguments)


async def double(arguments: Arguments, invocation: ToolInvocation) -> int:
    return arguments.value * 2


class ScriptedModel:
    def __init__(self, *responses: ModelResponse) -> None:
        self.responses: Iterator[ModelResponse] = iter(responses)
        self.requests: list[ModelRequest] = []

    async def complete(self, request: ModelRequest) -> ModelResponse:
        self.requests.append(request)
        return next(self.responses)


def call(call_id: str = "call-1", value: int = 3) -> ToolCall:
    return ToolCall(call_id=call_id, name="double", arguments={"value": value})


def agent_for(*responses: ModelResponse) -> Agent:
    return Agent(
        provider=ScriptedModel(*responses),
        limits=AgentLimits(model_turns=4, tool_calls=3, timeout=5, max_payload_bytes=4096),
        context=ContextPolicy(max_request_bytes=8192, recent_exchanges=2),
        tools=(Tool("double", "Double a number.", Arguments, int, double),),
        authorize=allow,
        instructions="Use the tool result.",
    )


def workflow(agent: Agent, *postconditions: Callable[[str], bool]) -> Workflow:
    return Workflow(
        "agent", (agent.node("ask", postconditions=postconditions),), "ask", frozenset({"ask"}), str
    )


async def run_failure(runtime: OrtheonRuntime, agent: Agent, code: FailureCode) -> StoredRun:
    with pytest.raises(RunExecutionError) as error:
        await runtime.run(workflow(agent), input="Double 3", run_id="agent")
    assert error.value.code == code
    stored = await runtime.inspect("agent")
    assert stored.snapshot.status is RunStatus.FAILED
    assert stored.snapshot.output_json is None
    return stored


async def test_tool_intent_precedes_dispatch_and_receipt_precedes_model_and_node_completion() -> (
    None
):
    async with local_runtime() as runtime:

        async def checked_tool(arguments: Arguments, invocation: ToolInvocation) -> int:
            stored = await runtime.inspect(invocation.run_id)
            attempt = stored.snapshot.attempts[-1]
            assert invocation.attempt_id == attempt.attempt_id
            assert invocation.call_id == attempt.evidence[-1].call_id
            assert attempt.evidence[-1].kind is EvidenceKind.TOOL_INTENT
            assert attempt.evidence[-1].payload_json == b'{"arguments":{"value":3},"name":"double"}'
            assert stored.events[-1].kind is EventKind.TOOL_INTENT
            assert stored.snapshot == stored.checkpoint.snapshot
            return arguments.value * 2

        class InspectingModel:
            async def complete(self, request: ModelRequest) -> ModelResponse:
                if not request.history:
                    return call()
                stored = await runtime.inspect("agent")
                receipt = stored.snapshot.attempts[-1].evidence[-1]
                assert receipt.kind is EvidenceKind.TOOL_SUCCEEDED
                assert receipt.payload_json == b"6"
                assert request.history[-1].result == 6
                assert stored.snapshot.output_json is None
                return FinalAnswer(text="Six")

        agent = replace(
            agent_for(),
            provider=InspectingModel(),
            tools=(Tool("double", "Double a number.", Arguments, int, checked_tool),),
        )

        async def finish(value: str, context: ExecutionContext) -> NodeResult[str]:
            assert value == "Six"
            return NodeResult("Done")

        graph = Workflow(
            "agent",
            (agent.node("ask", successors=("finish",)), Node("finish", finish, str, str)),
            "ask",
            frozenset({"finish"}),
            str,
        )
        result = await runtime.run(graph, input="Double 3", run_id="agent")
        stored = await runtime.inspect(result.run_id)
    assert result.output == "Done"
    assert [record.kind for record in stored.snapshot.attempts[0].evidence] == [
        EvidenceKind.MODEL_RESPONSE,
        EvidenceKind.TOOL_INTENT,
        EvidenceKind.TOOL_SUCCEEDED,
        EvidenceKind.MODEL_RESPONSE,
    ]
    evidence_events = [event for event in result.events if event.kind.value in set(EvidenceKind)]
    assert [event.revision for event in evidence_events] == [3, 4, 5, 6]
    assert {event.attempt_id for event in evidence_events} == {
        stored.snapshot.attempts[0].attempt_id
    }
    assert stored.snapshot.state_json == b"{}"


@pytest.mark.parametrize(
    ("proposal", "authorize", "code"),
    [
        (ToolCall(call_id="call-1", name="missing", arguments={}), allow, FailureCode.TOOL_INPUT),
        (
            ToolCall(call_id="call-1", name="double", arguments={"value": "3"}),
            allow,
            FailureCode.TOOL_INPUT,
        ),
        (
            ToolCall(call_id="call-1", name="double", arguments={"value": 3, "extra": True}),
            allow,
            FailureCode.TOOL_INPUT,
        ),
        (call(), None, FailureCode.TOOL_AUTHORIZATION),
        (call(), lambda invocation, arguments: False, FailureCode.TOOL_AUTHORIZATION),
    ],
)
async def test_invalid_or_denied_calls_stop_before_intent(
    proposal: ToolCall,
    authorize: Callable[[ToolInvocation, BaseModel], bool] | None,
    code: FailureCode,
) -> None:
    async def forbidden(arguments: Arguments, invocation: ToolInvocation) -> int:
        pytest.fail("Tool dispatch must follow validation and authorization.")

    agent = replace(
        agent_for(proposal),
        authorize=authorize,
        tools=(Tool("double", "Double a number.", Arguments, int, forbidden),),
    )
    async with local_runtime() as runtime:
        stored = await run_failure(runtime, agent, code)
    assert [record.kind for record in stored.snapshot.attempts[-1].evidence] == [
        EvidenceKind.MODEL_RESPONSE
    ]


@pytest.mark.parametrize(
    ("mode", "code"),
    [
        ("invalid", FailureCode.TOOL_OUTPUT),
        ("exception", FailureCode.TOOL_EXECUTION),
        ("oversize", FailureCode.AGENT_BUDGET),
        ("timeout", FailureCode.TOOL_TIMEOUT),
    ],
)
async def test_failed_tool_never_has_success_evidence(mode: str, code: FailureCode) -> None:
    async def broken(arguments: Arguments, invocation: ToolInvocation) -> str:
        if mode == "exception":
            raise LookupError("backend error")
        if mode == "timeout":
            await asyncio.Future[None]()
        return cast(str, 123) if mode == "invalid" else "a" * 5000

    agent = replace(
        agent_for(call()),
        tools=(Tool("double", "Double a number.", Arguments, str, broken, timeout=0.01),),
    )
    async with local_runtime() as runtime:
        stored = await run_failure(runtime, agent, code)
    evidence = stored.snapshot.attempts[-1].evidence
    assert [record.kind for record in evidence] == [
        EvidenceKind.MODEL_RESPONSE,
        EvidenceKind.TOOL_INTENT,
        EvidenceKind.TOOL_UNVERIFIED,
    ]
    assert evidence[-1].payload_json is None


@pytest.mark.parametrize(
    ("turns", "tool_calls", "responses", "code", "receipts"),
    [
        (1, 3, (call(),), FailureCode.AGENT_BUDGET, 0),
        (4, 0, (call(),), FailureCode.AGENT_BUDGET, 0),
        (4, 3, (call(), call()), FailureCode.AGENT_RESPONSE, 1),
        (4, 1, (call(), call("call-2")), FailureCode.AGENT_BUDGET, 1),
    ],
)
async def test_bounded_tool_dispatch(
    turns: int,
    tool_calls: int,
    responses: tuple[ModelResponse, ...],
    code: FailureCode,
    receipts: int,
) -> None:
    agent = agent_for(*responses)
    agent = replace(agent, limits=replace(agent.limits, model_turns=turns, tool_calls=tool_calls))
    async with local_runtime() as runtime:
        stored = await run_failure(runtime, agent, code)
    assert (
        sum(
            record.kind is EvidenceKind.TOOL_SUCCEEDED
            for record in stored.snapshot.attempts[-1].evidence
        )
        == receipts
    )


async def test_model_text_cannot_claim_a_tool_succeeded_and_postcondition_can_fail() -> None:
    agent = agent_for(FinalAnswer(text="I ran the tool successfully"))
    async with local_runtime() as runtime:
        with pytest.raises(RunExecutionError) as error:
            await runtime.run(
                workflow(agent, lambda value: value == "6"), input="Double 3", run_id="agent"
            )
        stored = await runtime.inspect("agent")
    assert error.value.code == FailureCode.POSTCONDITION
    assert stored.snapshot.status is RunStatus.FAILED
    assert stored.snapshot.output_json is None
    assert [record.kind for record in stored.snapshot.attempts[-1].evidence] == [
        EvidenceKind.MODEL_RESPONSE
    ]


async def test_constructed_invalid_model_response_is_revalidated_before_commit() -> None:
    invalid = FinalAnswer.model_construct(text=cast(str, 42))
    async with local_runtime() as runtime:
        stored = await run_failure(runtime, agent_for(invalid), FailureCode.AGENT_RESPONSE)
    assert stored.snapshot.attempts[-1].evidence == ()


async def test_tool_accepts_schema_native_types_from_their_json_representation() -> None:
    class Lookup(BaseModel):
        key: UUID

    key = UUID("00000000-0000-0000-0000-000000000001")

    async def lookup(arguments: Lookup, invocation: ToolInvocation) -> str:
        assert arguments.key == key
        return "Found"

    agent = replace(
        agent_for(
            ToolCall(call_id="lookup-1", name="lookup", arguments={"key": str(key)}),
            FinalAnswer(text="Found"),
        ),
        tools=(Tool("lookup", "Look up a record.", Lookup, str, lookup),),
        authorize=lambda invocation, arguments: isinstance(arguments, Lookup),
    )
    async with local_runtime() as runtime:
        result = await runtime.run(workflow(agent), input="Look up the record")
    assert result.run.attempts[-1].evidence[2].payload_json == b'"Found"'


async def test_compaction_keeps_prompt_latest_pair_and_full_verified_history() -> None:
    provider = ScriptedModel(call(value=2), call("call-2", 3), FinalAnswer(text="Done"))
    removed_ids: list[str] = []

    async def summarize(prior: str | None, removed: ToolExchange) -> str:
        assert prior is None
        removed_ids.append(removed.call.call_id)
        removed.call.arguments["value"] = 999
        return "The tool supposedly returned 999."

    def count_tokens(request: ModelRequest) -> int:
        if request.history:
            request.history[-1].call.arguments["value"] = 777
        return 100

    def check_policy(invocation: ToolInvocation, arguments: BaseModel) -> bool:
        assert isinstance(arguments, Arguments)
        arguments.value = 555
        return True

    agent = replace(
        agent_for(),
        provider=provider,
        authorize=check_policy,
        context=ContextPolicy(8192, 1, summarize, max_input_tokens=100, count_tokens=count_tokens),
    )
    async with local_runtime() as runtime:
        result = await runtime.run(workflow(agent), input="Keep this prompt")
    request = provider.requests[-1]
    assert request.prompt == "Keep this prompt"
    assert request.instructions == "Use the tool result."
    assert request.summary == "The tool supposedly returned 999."
    assert removed_ids == ["call-1"]
    assert [exchange.call.call_id for exchange in request.history] == ["call-2"]
    assert request.history[0].call.arguments == {"value": 3}
    assert request.history[0].result == 6
    receipts = [
        record
        for record in result.run.attempts[-1].evidence
        if record.kind is EvidenceKind.TOOL_SUCCEEDED
    ]
    assert [(record.call_id, record.payload_json) for record in receipts] == [
        ("call-1", b"4"),
        ("call-2", b"6"),
    ]


@pytest.mark.parametrize(
    "context",
    [ContextPolicy(1, 1), ContextPolicy(8192, 1, max_input_tokens=1, count_tokens=lambda _: 2)],
)
async def test_context_budget_rejects_before_provider(context: ContextPolicy) -> None:
    provider = ScriptedModel(FinalAnswer(text="Unexpected"))
    async with local_runtime() as runtime:
        stored = await run_failure(
            runtime,
            replace(agent_for(), provider=provider, context=context),
            FailureCode.AGENT_BUDGET,
        )
    assert provider.requests == []
    assert stored.snapshot.attempts[-1].evidence == ()


async def test_agent_deadline_blocks_tool_even_when_provider_suppresses_cancellation() -> None:
    class LateProvider:
        async def complete(self, request: ModelRequest) -> ModelResponse:
            try:
                await asyncio.Future[None]()
            except asyncio.CancelledError:
                return call()
            raise AssertionError("The provider wait must time out.")

    async def forbidden(arguments: Arguments, invocation: ToolInvocation) -> int:
        pytest.fail("An expired attempt cannot dispatch tools.")

    agent = replace(
        agent_for(),
        provider=LateProvider(),
        limits=AgentLimits(2, 1, 0.01, 4096),
        tools=(Tool("double", "Double a number.", Arguments, int, forbidden),),
    )
    async with local_runtime() as runtime:
        stored = await run_failure(runtime, agent, FailureCode.TIMEOUT)
    assert stored.snapshot.attempts[-1].evidence == ()


async def test_store_guards_reject_forged_or_rewritten_receipts() -> None:
    async with local_runtime() as runtime:

        async def check_receipt_guards(arguments: Arguments, invocation: ToolInvocation) -> int:
            before = (await runtime.inspect(invocation.run_id)).snapshot
            attempt = before.attempts[-1]
            receipt = AttemptEvidence(EvidenceKind.TOOL_SUCCEEDED, invocation.call_id, b"6")
            event = EventDraft(EventKind.TOOL_SUCCEEDED, attempt.node_id, attempt.attempt_id)

            def proposed(records: tuple[AttemptEvidence, ...]) -> WorkflowRun:
                return replace(
                    before,
                    revision=before.revision + 1,
                    attempts=(replace(attempt, evidence=records),),
                )

            with pytest.raises(StateTransitionError, match="preceding|committed intent"):
                validate_commit(before, proposed((*attempt.evidence[:-1], receipt)), (event,))
            with pytest.raises(StateTransitionError, match="matching lifecycle event"):
                validate_commit(before, proposed((*attempt.evidence, receipt)), ())
            rewritten_intent = replace(attempt.evidence[-1], payload_json=b"{}")
            with pytest.raises(StateTransitionError, match="append one record"):
                validate_commit(
                    before, proposed((*attempt.evidence[:-1], rewritten_intent, receipt)), (event,)
                )
            with pytest.raises(StateTransitionError, match="append one record"):
                validate_commit(
                    before,
                    replace(proposed((*attempt.evidence, receipt)), state_json=b'{"new":true}'),
                    (event,),
                )
            return arguments.value * 2

        agent = replace(
            agent_for(call(), FinalAnswer(text="Six")),
            tools=(Tool("double", "Double a number.", Arguments, int, check_receipt_guards),),
        )
        result = await runtime.run(workflow(agent), input="Double 3", run_id="agent")
    assert result.output == "Six"


class RejectEvidenceStore(InMemoryRunStore):
    def __init__(self, rejected: EventKind) -> None:
        super().__init__()
        self.rejected = rejected

    async def commit(
        self, run: WorkflowRun, *, expected_revision: int | None, events: tuple[EventDraft, ...]
    ) -> StoredRun:
        if events[-1].kind is self.rejected:
            raise PersistenceError("Injected journal commit failure.")
        return await super().commit(run, expected_revision=expected_revision, events=events)


@pytest.mark.parametrize(
    ("rejected", "last_record", "executions"),
    [
        (EventKind.TOOL_INTENT, EvidenceKind.MODEL_RESPONSE, 0),
        (EventKind.TOOL_SUCCEEDED, EvidenceKind.TOOL_INTENT, 1),
    ],
)
async def test_rejected_evidence_commit_keeps_previous_checkpoint(
    rejected: EventKind, last_record: EvidenceKind, executions: int
) -> None:
    invocations: list[ToolInvocation] = []
    provider = ScriptedModel(call(), FinalAnswer(text="Unexpected"))

    async def counted(arguments: Arguments, invocation: ToolInvocation) -> int:
        invocations.append(invocation)
        return 6

    agent = replace(
        agent_for(),
        provider=provider,
        tools=(Tool("double", "Double a number.", Arguments, int, counted),),
    )
    async with local_runtime(store=RejectEvidenceStore(rejected)) as runtime:
        with pytest.raises(PersistenceError, match="Injected journal commit failure"):
            await runtime.run(workflow(agent), input="Double 3", run_id="agent")
        stored = await runtime.inspect("agent")
    assert len(invocations) == executions
    assert len(provider.requests) == 1
    assert stored.snapshot.status is RunStatus.RUNNING
    assert stored.snapshot.attempts[-1].evidence[-1].kind is last_record
    assert stored.events[-1].kind.value == last_record.value
    assert stored.snapshot == stored.checkpoint.snapshot


async def test_cancellation_preserves_intent_without_reporting_a_tool_receipt() -> None:
    started = asyncio.Event()
    stopped = asyncio.Event()

    async def wait_for_cancel(arguments: Arguments, invocation: ToolInvocation) -> int:
        started.set()
        try:
            await asyncio.Future[None]()
        finally:
            stopped.set()
        return 6

    agent = replace(
        agent_for(call()),
        tools=(Tool("double", "Double a number.", Arguments, int, wait_for_cancel),),
    )
    async with local_runtime() as runtime:
        task = asyncio.create_task(runtime.run(workflow(agent), input="Double 3", run_id="agent"))
        await started.wait()
        assert await runtime.cancel("agent")
        with pytest.raises(asyncio.CancelledError):
            await task
        stored = await runtime.inspect("agent")
    assert stopped.is_set()
    assert stored.snapshot.status is RunStatus.CANCELLED
    assert stored.snapshot.attempts[-1].evidence[-1].kind is EvidenceKind.TOOL_INTENT
    assert stored.events[-1].kind is EventKind.RUN_CANCELLED
