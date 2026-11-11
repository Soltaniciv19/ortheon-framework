# Distributed execution

Status: Phase 5 implementation. See [verification](Traces.md) for checks run.\
Owner: Ortheon maintainers.

Use PostgreSQL for durable runs shared by multiple worker processes. RabbitMQ
carries run UUIDs. Submit with `distributed_client`, run `run_relay` to publish
due work, and run one or more instances of `run_worker` with the workflows
they can execute. Each worker processes one run at a time.

## Quickstart

Install the optional dependencies with `uv sync --locked --extra distributed`.
Install the system PostgreSQL client library (`libpq5` on Debian or Ubuntu).
Set `ORTHEON_POSTGRES` to a PostgreSQL DSN and `ORTHEON_RABBITMQ` to an AMQP
URL. The PostgreSQL role needs permission to initialize the Ortheon tables
in the chosen schema. The RabbitMQ user needs permission to declare, publish
to, and consume from the task and dead-letter queues.

Run the relay and worker in separate terminals. Run the submit and inspect
commands in a third terminal using the UUID printed by submission.

```sh
uv run --extra distributed python examples/distributed_workflow.py relay
uv run --extra distributed python examples/distributed_workflow.py worker
uv run --extra distributed python examples/distributed_workflow.py submit 21
uv run --extra distributed python examples/distributed_workflow.py inspect "$RUN_ID"
```

The [example](../../../../examples/distributed_workflow.py) uses a workflow
that doubles an integer. Use `--queue NAME` before the subcommand to select
a queue, and configure the same queue and PostgreSQL schema on all hosts.

## Delivery and recovery

| Boundary | Behavior |
|---|---|
| Submit | Creation, checkpoint, lifecycle events, and the dispatch due time commit together. The submitter can supply a UUID for inspection after an ambiguous response. Reuse of a committed UUID raises `RevisionConflict`. |
| Relay | Reserves due work and waits for a RabbitMQ publisher confirmation. The due time makes publish attempts repeatable after a crash or lost confirmation. |
| Worker | Acquires and renews a PostgreSQL lease. Acknowledges a delivery after processing or after PostgreSQL shows it cannot claim the run. Other deliveries can arrive for the same UUID. |
| Worker loss | The lease expires. The next worker resumes completed work from the stored cursor, replays eligible pure attempts, and pauses interrupted external or journaled work without a saved candidate. |
| Cancellation | `client.cancel(run_id)` commits intent. A competing revision can raise `RevisionConflict`. Callers can retry the cancellation command. The worker checks at heartbeat boundaries and the runtime finalizes the committed intent. |
| Dead letters | Malformed payloads and incompatible workflow deliveries are rejected to `<queue>.dead`. An incompatible worker exits. The run remains recoverable by a compatible worker after lease expiry. |

Run the relay and workers under a process supervisor. An unexpected failure
leaves the delivery or dispatch reservation recoverable. Cancel the worker
coroutine for cooperative shutdown. The current claim expires and the next
worker picks up the committed state. Use `inspect` and `read_events` to see
committed outcomes. PostgreSQL payloads contain workflow state and evidence,
so apply the application's data access controls to the database.

The connector limits each queue to 10,000 ready messages. When the task queue
fills, RabbitMQ rejects new publishes and the corresponding outbox rows remain
retryable. The dead-letter queue retains the most recent messages up to its
limit. [RabbitMQ queue length limits](https://www.rabbitmq.com/docs/maxlength)

This slice uses one queue per PostgreSQL schema and a consistent versioned
workflow registry. Workflows run sequentially. External-effect reconciliation
remains an application responsibility.

[Map](Map.md) · [Traces](Traces.md) ·
[Distributed execution ADR](../../../../__Docs__/adr/0005-distributed-execution.md)
