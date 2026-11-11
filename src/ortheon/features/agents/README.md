# Agents

Status: Agent runtime and Phase 6 parallel composition implemented.\
Owner: Ortheon maintainers.

`Agent.node()` builds a text-in/text-out workflow node from an async
`ModelProvider` and an optional registry of typed tools. Pass it to `Workflow`
and run it with `local_runtime()` or `sqlite_runtime()`. The node supports the
same preconditions, postconditions, successors, and routing as ordinary nodes.
The [runnable stock example](../../../../examples/agent_with_tools.py) uses a
scripted provider and runs without credentials.

An adapter returns a `FinalAnswer` or one `ToolCall` per model turn. A tool
requires a Pydantic input model, an output schema, and an async handler. The
agent validates arguments strictly and requires an explicit code-level
authorization callback. An absent policy denies every call. The handler
receives a `ToolInvocation` with run, node, attempt, and call identifiers for
application-side correlation.

Configure model turns, tool calls, an overall deadline, and per-payload journal
size with `AgentLimits`. A tool can have its own deadline. `ContextPolicy`
keeps the prompt, instructions, tool schemas, and the most recent paired
exchanges. It can fold older exchanges into a separate summary and enforce an
input token budget through an application-supplied counter. The byte limit
always applies. If the resulting request exceeds either budget, the node fails
before making another model call.

Use `runtime.inspect(run_id).snapshot.attempts` to see committed evidence.
`TOOL_SUCCEEDED` means a handler returned a schema-valid result and the engine
committed the receipt. For a remote write, the tool must verify any system-of-record
receipt that its business contract requires. Journal payloads are available to
store readers. Keep credentials in adapter configuration and control access to
the database.

SQLite recovery pauses an interrupted agent whose handler return never committed.
A saved candidate goes through normal workflow validation. Recovery of arbitrary
mid-loop execution, vendor adapters, streaming, and provider billing controls
are future extensions.

Compose agents as branches of a `ParallelGroup`. Each attempt owns its prompt
projection, tool history, and evidence. Events share the parent run ID and
identify the branch and attempt. The execution engine owns cancellation and
the join. See the [parallel reviewers example](../../../../examples/parallel_agents.py).

[Map](Map.md) · [Traces](Traces.md) · [Agent journal ADR](../../../../__Docs__/adr/0003-agent-evidence.md)
