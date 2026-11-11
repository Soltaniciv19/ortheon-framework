# FastAPI host — Map

`mount_ortheon` registers an authorized router on the caller's FastAPI app.
The router lifespan opens a supplied runtime context and owns a bounded set
of command tasks. An injected runtime instance stays under app ownership. Creation waits
for the initial commit before returning a run ID. Resume waits for the engine
to load a compatible checkpoint. Both use the existing execution driver.
Shutdown cancels and joins admitted work through the runtime's cancellation
path before runtime and store cleanup.

Inspection projects run status, output, safe failure codes, and checkpoint
metadata. SSE pages through committed events by sequence with no subscriber
queue. Event frames carry IDs and lifecycle metadata. The stream stops after
the last event in a completed, failed, cancelled, or paused run. A later
request can replay missed events by sending `Last-Event-ID`.

The SDK's `read_events` delegates to the store's optional `RunEventReader`
capability. Memory slices the committed event tuple. SQLite looks up the
latest event and uses its `(run_id, sequence)` index to read only the next
page under the connection lock. Custom stores can provide paged reads, and
the SDK can derive a page from the existing `get` contract. Stream backpressure
comes from awaiting each ASGI send. Idle streams poll and send keep-alives.

HTTP errors use fixed messages for validation, conflicts, and unavailable
persistence. If a committed run's driver stops on a later write failure,
inspection exposes its last committed boundary. If a read fails after SSE
headers have been sent, the stream closes and the client can reconnect.
