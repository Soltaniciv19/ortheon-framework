# Distributed execution — Map

`hosts/worker` composes the client, relay, and worker. The client uses
`OrtheonRuntime.submit` to compile and validate a workflow and publish its
initial state. The PostgreSQL connector inserts the due time alongside that
checkpoint. The same client reads committed state and requests cancellation
through the runtime.

`dispatch.relay` reserves due IDs through the `RunDispatch` port and publishes
through `TaskBroker`. The RabbitMQ connector uses durable queues, persistent
messages, mandatory routing, publisher confirmations, and manual
acknowledgements. Prefetch is one per worker. The PostgreSQL due time is the
retry source if a confirmation or delivery is lost.

`dispatch.consume` acquires a claim and monitors its heartbeat. The worker
host opens a lease-bound view of `PostgresRunStore`, resolves the registered
workflow version, and calls `OrtheonRuntime.resume`. The existing engine owns
node execution, recovery classification, validation, and proposed transitions.
When the heartbeat detects lease loss or new cancellation intent, the host
disables local writes and joins the interrupted driver.

`features/execution/_connectors/postgres_run_store.py` is the atomic write
boundary for a run's snapshot, revision, events, and dispatch state.
Lease acquisition, expiry, and commit fencing are ordered by PostgreSQL row
locks. Paged event reads cap results at the observed sequence, so they stay
coherent while another worker appends events. Terminal and paused snapshots
clear the due time in the same transaction as their final events.

[Dispatch tests](../../../../tests/features/distributed/test_dispatch.py) ·
[Service tests](../../../../tests/features/distributed/test_services.py)
