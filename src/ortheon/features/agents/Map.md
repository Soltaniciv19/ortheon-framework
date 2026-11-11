# Agents — Map

`engine.Agent` owns the loop and tool registry. `_ports.model.ModelProvider`
receives normalized `messages.ModelRequest` values. `tools.Tool` owns argument
and result schemas. `context.ContextPolicy` manages the projected request.
The feature depends on Core and its own modules. The execution feature supplies
the engine-owned evidence callback on `ExecutionContext`.

```mermaid
flowchart TD
    Request["Project and check model context"] --> Response["Call provider and commit response"]
    Response -->|Final answer| Candidate["Validate and commit node result"]
    Response -->|Tool proposal| Intent["Validate, authorize, and commit intent"]
    Intent --> Receipt["Invoke tool, validate, and commit receipt"]
    Receipt --> Request
```

Each evidence record commits with its event and the same attempt identity.
The event carries sequence, revision, and run/node/attempt correlation.
The journal carries normalized payloads and the attempt-local call ID.
The initial workflow input or predecessor result supplies the protected prompt.
The loop keeps only its projected exchanges in memory and uses detached values
for provider calls, authorization, summarization, and token accounting.
Older model responses and tool receipts stay in the committed attempt journal.

Invalid, unknown, denied, duplicate, and over-budget calls stop before dispatch.
Tool exceptions, tool deadlines, and rejected results produce unverified
evidence when the attempt can still commit it. Cancellation and interruption can
leave intent as the last record. The execution feature serializes evidence
publication with lifecycle commits and prevents completion after a failed write.

An agent node declares `Effect.EXTERNAL` even with an empty tool registry.
Providers can incur externally visible work. A restart before the candidate
commit pauses the attempt with all prior evidence available for reconciliation.
With a saved candidate, the existing driver resumes at validation.
