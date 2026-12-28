# Live workflow output streaming — `ctx.publish_progress`

*Issues #791 and #1974.* Two modes stream author-defined output from a workflow:

| Mode | Publish | Read | Stored? | Resume? | Slow client |
|---|---|---|---|---|---|
| **Best-effort** (default) | `ctx.publish_progress` | `GET /workflows/{id}/stream` | no | no | excess chunks drop |
| **Durable** (opt-in) | `ctx.publish_durable_progress` | `GET /workflows/{id}/stream/durable` | yes, `harvest_stream_chunks` | yes, from any offset | no drop |

Use the best-effort mode when a lost chunk does not matter. Use the durable
mode when a client must see every chunk, for example LLM token streaming with
reconnects. See [Durable mode](#durable-mode-issue-1974) below. The rest of
this page up to that section describes the best-effort mode.

*Issue #791.* An **ephemeral, best-effort live-output side channel** for workflow
authors: an AI agent streaming tokens, a long import reporting per-item progress,
any interactive flow that wants to push incremental, author-defined output to a
waiting client while the durable run is still executing — **without** standing up
an external message bus and **without** bloating the event log.

```rust
use autumn_harvest::prelude::*;

#[workflow]
async fn summarize(ctx: &WorkflowContext, doc: Document) -> Result<Summary, String> {
    for (i, section) in doc.sections.iter().enumerate() {
        // Emit an author-defined chunk to any connected subscriber. Fire-and-forget:
        // returns immediately, never blocks on a subscriber, never fails the workflow.
        ctx.publish_progress(serde_json::json!({
            "step": i,
            "status": "summarizing",
            "section": section.title,
        })).map_err(|e| e.to_string())?;

        let _ = ctx.execute_activity(&summarize_section_info(), section.clone()).await;
    }
    Ok(Summary::default())
}
```

## The API

```rust
impl WorkflowContext {
    pub fn publish_progress(&self, chunk: impl serde::Serialize) -> HarvestResult<()>;
}
```

`chunk` is **any** serializable value — the shape is entirely author-defined
(it is your product's stream contract, not the engine's). The call is
synchronous and non-suspending: it does not `.await`, does not wait for a
subscriber, and does not participate in any suspension batch. `Err` is returned
only if the chunk fails to serialize.

Where it fits among the neighboring read surfaces:

| Surface | Direction | Shape | Audience | Durable? |
|---|---|---|---|---|
| **`ctx.publish_progress` + `GET /stream`** (this) | push | ordered author-defined chunks, live | end-user | no (ephemeral) |
| [`set_current_details`](architecture.md#current-details--operator-status-breadcrumb-issue-593) (#473/#593) | pull | one overwriting status string | operator/end-user | yes (a column) |
| Engine-event SSE tail (#324) | push | engine machinery (`ActivityScheduled`/…) | **operator only** (admin-gated) | reads durable events |
| Await-completion long-poll (#527) | pull | terminal result only | end-user | yes (the result) |
| Durable per-execution logs (#790) | pull | persisted triage record | operator | yes |

Use `publish_progress` when you want **live, incremental, author-defined
content** streamed to a client. Use `set_current_details` for a single
"what am I doing right now" status an operator reads on demand; use the
await-completion long-poll for the final result.

## Determinism contract

`publish_progress` is a **pure side effect**, and that is the whole design:

- **Replay-neutral.** The call is a **no-op when `ctx.is_replaying()` is true** —
  it returns `Ok(())` immediately, pushes **no `WorkflowCommand`**, and consumes
  **no sequence number** (mirroring `set_current_details`).
- **Zero event-log footprint.** It writes **nothing** to `harvest_events`. A
  workflow that publishes N chunks produces a **byte-for-byte identical history**
  to one that publishes none — verified by a replay test
  (`publish_progress_replays_with_zero_divergence`) and a footprint test
  (`publish_progress_leaves_zero_event_footprint`, which compares the recorded
  event-type sequence against a no-progress sibling workflow).
- **No new `WorkflowEvent` variant. No migration. No shard-routing change.**
- **Chunk content MAY be non-deterministic.** Because a chunk is never recorded
  and never replayed, it is *safe* to publish values that would break replay if
  they entered the event log — LLM tokens, `jiff::Timestamp::now()`, a sampled
  metric, a random id. This is the opposite of an activity input or a workflow
  command, where non-determinism corrupts replay. Publish freely.

Internally the live path pushes a **bookkeeping** `WorkflowCommand::PublishProgress`
that the worker translates into a per-execution `pg_notify` at persist time and
then discards — it is never appended to the durable log. Publishing from a
throwaway `WorkflowContext` (inside a query or update handler) is a harmless
no-op: that context is never drained by the worker persist path.

## Delivery model — ephemeral, best-effort

This is a **product-UX channel, not an audit record.**

- **Dropped when nobody is listening.** Chunks ride Postgres `LISTEN`/`NOTIFY`,
  or the in-process hub on SQLite.
  If no subscriber is connected to the execution's channel at publish time, the
  chunk is **dropped**. The durable workflow **result** remains authoritative —
  the stream is a convenience, never the source of truth.
- **No backfill, no replay of chunks, no at-least-once.** A subscriber that
  connects late does not receive earlier chunks. There is no buffering for late
  subscribers and no gap-filling across a reconnect — durable per-execution logs
  (#790) are the separate primitive for a persisted, replayable record.
- **Dropped under back-pressure from a slow-but-connected client.** The SSE
  producer sends chunks **non-blocking**: if a slow subscriber lets the bounded
  per-stream buffer fill, the *excess* chunks are **dropped** rather than
  buffered unboundedly or back-pressured into Postgres' shared `NOTIFY` queue.
  The monotonic `seq` lets the client detect the resulting gap. Only a
  *disconnected* client ends the stream.
- **Best-effort by construction.** A `NOTIFY` failure at the worker is logged and
  **swallowed** — publishing can never fail or slow a workflow. A published chunk
  is capped at **7000 serialized bytes** (Postgres' `NOTIFY` payload limit is
  8000, with headroom reserved for the delivery envelope); an oversize chunk is
  **replaced** — never silently dropped — with the marker
  `{"_harvest_progress_truncated": true, "bytes": <original_len>}`, so the client
  still sees an ordered slot and knows truncation occurred. Keep chunks small;
  stream many small ones rather than one large one.

## The SSE route

```
GET /api/harvest/workflows/{id}/stream
```

Returns `text/event-stream`. Frames, in publish order:

| Frame | `id:` | `data:` | Meaning |
|---|---|---|---|
| `event: progress` | the chunk's `seq` | the raw chunk JSON (exactly what you published) | one published chunk |
| `event: activity` | — | the activity envelope and the chunk | one live chunk from an activity. See [From an activity](#from-an-activity-issue-2268) |
| `event: end` | — | `{"reason": "<terminal-state>"}` | the workflow reached a terminal state; stream closes |
| `event: error` | — | `{"error": "listen_connection_closed"}` | the underlying `LISTEN` connection dropped; stream closes |

The `data:` of a `progress` frame is the chunk **verbatim** — it is *not*
re-wrapped in any envelope; the sequence number rides the SSE `id:` field
instead. The stream also emits periodic `: ping` keepalive comments.

Consume it with any SSE client. With `curl`:

```console
$ curl -N http://localhost:8080/api/harvest/workflows/{exec_id}/stream
event: progress
id: 42
data: {"step":0,"status":"summarizing","section":"Intro"}

event: progress
id: 43
data: {"step":1,"status":"summarizing","section":"Body"}

event: end
data: {"reason":"completed"}
```

**Clean close (AC4).** The stream ends promptly on terminal state: an
already-terminal execution emits a single `end` frame and closes immediately; a
running execution is polled on each keepalive tick so close latency is bounded to
one keepalive interval; an idle client disconnect and a dropped `LISTEN`
connection both end the stream rather than hanging. A malformed execution id
returns `400`; an unknown execution returns `404`.

### Monotonic `seq` — the client contract (AC6)

Each chunk carries a **strictly increasing, execution-lifetime-monotonic**
sequence number, surfaced as the SSE `id:`. It is `epoch`-prefixed — the high
bits encode the workflow's loaded-history length at the start of the decision
cycle that published the chunk, and the low bits are a per-cycle counter — so the
number grows across decision cycles as well as within one. Crucially, `seq` is a
**logical-position identity, not a per-chunk counter**: a re-driven workflow
position (a spurious wake, or a rolled-back cycle that re-runs) deterministically
re-emits the **same** `seq`.

What a subscriber should do:

- **Dedupe by `seq`, keep-first.** For at-most-once-per-position display, ignore
  a chunk whose `seq` you have already seen. A re-emitted chunk MAY carry
  *different content* for a non-deterministic chunk (an LLM token stream, a live
  metric) — **the first-delivered is canonical**.
- **Detect gaps via forward `seq` jumps.** After a reconnect, if the first new
  `id:` jumps past the last seen `seq`, chunks were missed in the gap (delivery
  is best-effort — a slow-consumer drop, a late connect, or a reconnect window).
  **The engine does not fill the gap**; refetch authoritative state from the
  workflow result or a query handler if you need completeness.
- **`seq` is per `exec_id`.** A continue-as-new successor is a **new `exec_id` on
  a new stream** whose `seq` restarts — subscribe to the successor's stream to
  follow the chain.

## Auth — default posture (AC5)

The stream route is **deliberately not** `require_admin`. It is an
**end-user-facing** read path — an app's users stream their own workflows —
distinct from the admin-only engine-event tail (#324).

It inherits the general `api_with_auth` middleware you configure on the Harvest
API, exactly like the other management routes. **If you configure no auth, the
route is open.** Embedders surfacing streams to untrusted end-users **must** front
this route with their own authentication and per-execution authorization
(typically your app already knows which `exec_id` belongs to the requesting
user). Do not expose an unauthenticated `/stream` to the public internet.

**`exec_id` is a bearer capability for live chunk content.** The engine only
checks that the execution *exists* (returning `404` otherwise) — it performs **no
authorization**. Anyone who presents a valid `exec_id` receives that run's live
chunk **content**, which may include sensitive workflow output. If your chunks
carry anything sensitive, you **must** add a per-execution authorization check in
your own middleware. `exec_id` is a random UUIDv4 (not enumerable), which
mitigates blind probing but is **not** an access-control substitute.

**Cap concurrent streams (DoS).** Each subscriber holds **one dedicated,
non-pooled Postgres `LISTEN` connection** for the lifetime of the stream. A flood
of concurrent `/stream` requests can therefore exhaust database connections.
Embedders should rate-limit stream opens and/or cap concurrent streams per user.
A global concurrent-stream cap is a possible future enhancement; today it is the
embedder's responsibility.

## Backends

Both backends serve both routes with the same frames, status codes and auth
posture. The shared producer loops are in `stream_core` of the plugin.

- **Postgres.** Live chunks and durable wakes ride `LISTEN`/`NOTIFY`. A live
  stream holds one `LISTEN` connection. With no notification database URL,
  a route answers `503`. The durable stream of a terminal run needs no URL.
- **SQLite.** Each driver feeds an in-process stream hub. The hub stands in
  for `LISTEN`, so neither route needs a URL, and neither answers that
  `503`. A stream holds no connection. Its reads share the read connection
  of the file. A stopped driver ends each open stream with
  `listen_connection_closed`.
- **The SQLite hub is in-process.** It reaches the readers in the process of
  the driver only. A run that another process drives sends no live chunk
  there. Its durable stream still reads the stored chunks at each keepalive
  tick. See [`sqlite-plugin.md`](sqlite-plugin.md#progress-streams).
- **A remote SQLite attempt sends its live chunks through the driver.** A
  serving process of the task market runs the body away from the driver. It
  writes the waiting chunks to the market row at each heartbeat flush, and
  the driver hands them to its hub. So a chunk arrives up to one flush
  interval late, and only a reader on the driver gets it. A Postgres worker
  sends each live chunk on the progress channel from any process.

## Durable mode (issue #1974)

The durable mode stores each chunk and lets a reader resume at any offset. The
best-effort mode stays the default.

Each publish below runs after the activity returns, so the tokens arrive in
one burst. Publish between steps, for example once per agent turn, for a live
stream.

```rust
#[workflow]
async fn answer(ctx: &WorkflowContext, prompt: Prompt) -> Result<Answer, String> {
    let tokens = ctx
        .execute_activity(&generate_info(), prompt)
        .await
        .map_err(|e| e.to_string())?;
    for token in &tokens {
        ctx.publish_durable_progress(serde_json::json!({ "token": token }))
            .map_err(|e| e.to_string())?;
    }
    Ok(Answer::from(tokens))
}
```

### Storage and its effect on history

The worker writes each chunk to the side table `harvest_stream_chunks`, in the
same transaction as the decision cycle. The table is not `harvest_events`.

- **History caps.** A chunk is not an event. It does not count toward the
  50,000-event or 50 MiB history caps.
- **Replay.** Replay never reads the table. During replay the call pushes no
  command. A workflow that publishes durable chunks has the same history as
  one that does not.
- **Append-only invariant.** The change does not write `harvest_events`. No new
  `WorkflowEvent` variant.
- **Retention.** Rows have `ON DELETE CASCADE` on the execution. PII erasure
  deletes them and reports `stream_chunks_deleted`. An append to a terminal
  or erased run stores nothing, so a stale worker cannot restore erased
  output. A shard rebalance copies them.
- **DR fence.** The append asserts the cross-region write fence in its own
  transaction, as an event append does. A fenced worker stores no chunk.
- **Tenant binding.** A tenant-bound token can read the durable stream of a
  run of its own tenant. The route is in `TENANT_SCOPED_ROUTES`. Another
  tenant's run answers `404`.

[`docs/design/DESIGN-1974.md`](design/DESIGN-1974.md) records the decision.

### Offsets

Each chunk has a 0-based **offset**: the ordinal of the call in the workflow
body. The SSE `id:` carries it. Offsets increase with each call: 0, 1, 2 and
so on. A call that fails to serialize returns an error and leaves its offset
unused. A reset, a fork or a retry is a new execution whose replay claims the
offsets of the copied history, so its first chunk can have an offset above 0.
Resume by the last offset you received, not by a count.

A re-driven decision cycle runs the body again and gives each chunk the same
offset. The store keeps the first copy, so a reader never sees a chunk twice
or a chunk change. The chunk content can be non-deterministic. The **number
and order** of `publish_durable_progress` calls must be deterministic, as for
any workflow code.

The store admits only offsets above the highest stored real offset. A call
that fails to serialize leaves a hole, and the store never fills it later. A
reader can already hold a cursor above the hole, so that reader would miss a
late chunk. The truncation marker does not count as an offset.

### Delivery

- **No gap, no duplicate.** On the persist-transaction paths, a chunk commits
  with its decision cycle, or not at all. The inline arms (local activity,
  external signal and marker batches) store chunks outside that transaction. A
  paused or crashed cycle can leave chunks, and its re-run offers the same
  offsets. The store keeps the first copy. The reader opens `LISTEN` before
  its first read. Each wake and each keepalive tick reads the rows above the
  reader's cursor.
- **The wake is a hint.** The worker sends it after the commit, outside the
  write transaction. A failed or lost wake never fails the write. The reader
  then finds the chunks at its next keepalive tick.
- **Resume.** Send `Last-Event-ID: <offset>` (a browser `EventSource` does this
  on reconnect) or `?after=<offset>`. The query parameter wins. The stream
  sends every chunk with a higher offset. With neither, it starts at offset 0.
- **No drop under back-pressure.** The producer waits for a slow client. It
  reads the next page of 256 rows only when the send buffer has room. A
  client that takes no frame for 60 s loses the stream. It resumes with
  `Last-Event-ID` and loses nothing.
- **Delivery is at-least-once across reconnects.** Dedup by offset if the
  client can reconnect with an old cursor.
- **Terminal runs.** A reader that connects after the run ends gets every
  stored chunk above its cursor, then `event: end`. It holds no `LISTEN`
  connection.
- **Write errors.** The mode never commits a cycle with a missing chunk. A
  failed chunk write follows the persist policy of `set_current_details`: a
  deadlock or serialization conflict re-runs the cycle, and another database
  error fails the execution.

### Limits

- **Chunk size.** The 7,000-byte cap of the best-effort mode applies. It
  bounds row size and memory. An oversize chunk becomes the
  `_harvest_progress_truncated` marker.
- **Chunk count.** 10,000 chunks for each execution
  (`DURABLE_STREAM_MAX_CHUNKS`). Above the cap the newest chunks drop. One
  terminal marker frame then has the offset `9223372036854775807` and the
  data `{"_harvest_stream_truncated": true, "max_chunks": 10000}`. The stored
  chunks stay a prefix: no stored chunk follows a dropped one. Put several
  tokens in one chunk for a long run.
- **Handler contexts.** A chunk from an update or query handler is not
  stored, as for `publish_progress`.
- **Both backends.** The SQLite runtime stores durable chunks with the
  same rules. See [Backends](#backends).
- **Plain JSON at rest.** Payload codecs do not encrypt stored chunks. Do not
  put secrets in a chunk.
- **Continue-as-new.** A successor is a new `exec_id` and a new stream.

### The route

```
GET /api/harvest/workflows/{id}/stream/durable[?after=<offset>]
```

The frames are the frames of `/stream`. The `id:` of a `progress` frame is the
offset. A malformed `after` or `Last-Event-ID` returns `400`. The auth posture
is the same as `/stream`: the route is not admin-gated, and `exec_id` is a
bearer capability for **all stored** chunk content. If chunks carry sensitive
output, add your own per-execution authorization. A reader of a live run holds
one Postgres `LISTEN` connection, and a pooled connection for one page read at
a time. Cap concurrent streams per user.

```console
$ curl -N -H 'Last-Event-ID: 41' \
    http://localhost:8080/api/harvest/workflows/{exec_id}/stream/durable
event: progress
id: 42
data: {"token":"Hello"}

event: end
data: {"reason":"completed"}
```

In a no-DB test, `TestRunOutcome::recorded_durable_progress()` returns the
chunks that the run would store.

## From an activity (issue #2268)

An activity can send live chunks while it runs, for example the tokens of a
model call:

```rust
#[activity]
async fn model_turn(ctx: &ActivityContext, prompt: String) -> Result<String, String> {
    let mut text = String::new();
    for token in call_model(&prompt).await? {
        let _ = ctx.publish_progress(serde_json::json!({ "text": token }));
        text.push_str(&token);
    }
    Ok(text)
}
```

`ActivityContext::publish_progress` follows the best-effort rules above.
Nothing is stored: no event and no `harvest_stream_chunks` row. The call
does not wait for a reader and never fails the activity. A background task
sends the chunks, so a slow database does not slow the activity. When its
queue of 256 chunks is full, a chunk drops. The 7000-byte cap and the
truncation marker apply.

The task sends every chunk that waits in one `pg_notify` statement, so a
burst of tokens costs one transaction. It takes a worker pool connection
when a chunk comes, and it gives the connection back when its queue is
empty. A long model turn thus holds no connection between bursts. When the
pool has no free connection within its wait bound, every chunk that waits
drops. The next chunk tries again.

The chunk goes to the progress channel of the run that scheduled the
activity. `GET /workflows/{id}/stream` sends it as an `activity` frame:

```text
event: activity
data: {"_harvest_activity":{"activity_id":"…","activity_type":"agent_model_turn","attempt":2,"index":0},"data":{"text":"Hel"}}
```

An `activity` frame has no `id:`. Its index restarts at each attempt, so it
must not move the `seq` of the workflow chunks. A reader uses the envelope:

- `attempt` starts at 1. A higher attempt means a retry. Drop the text of the
  earlier attempt.
- `index` is the order of the chunk in its attempt, from 0. A gap means a
  dropped chunk.

Live chunks are best-effort, and their order against stored chunks is not
kept. A stored chunk can reach a reader before an older live chunk. A
reader that shows both layers drops a live chunk of a step after the stored
text of that step arrives. A durable agent keys both on `run_id` and `step`,
so the reader drops a `delta` after the `turn` of that step.

**Upgrade order.** Upgrade every API server before a worker sends activity
chunks. The `activity` flag on the progress payload is new. An older API
server ignores it and sends an activity chunk as an `event: progress` frame.
That frame takes the attempt index as its `id:`, so a client sees a `seq`
gap or a `seq` that goes back.

A live chunk is not the answer. The activity result is. For an answer that
a reconnecting reader must get whole, publish it from the workflow with
`publish_durable_progress` when the activity completes. A durable agent does
this with `AgentTask::stream`. See
[`agent-adapter.md`](agent-adapter.md#live-tokens-issue-2268).

A durable route gives both layers on one stream: `.stream()` sends the
durable chunks, and `.live()` adds the `activity` frames. See
[durable routes](durable-routes.md#live-chunks).

A test or an embedded runtime sets its own sink with
`ActivityContext::with_progress_sink`. `CaptureProgressSink` keeps every
chunk. Without a sink and without a database, a chunk drops.

## Out of scope

Explicitly **not** provided by the best-effort mode (see the issue for rationale):

- **Durable persistence or replay of chunks** — use the
  [durable mode](#durable-mode-issue-1974).
- **At-least-once / exactly-once delivery, cross-reconnect ordering guarantees,
  or buffering for late subscribers** — best-effort only. The durable mode
  gives ordered, at-least-once delivery with backfill.
- **Final-result delivery** — use the await-completion long-poll (#527).
- **Snapshot state reads** — use a query handler or `set_current_details`
  (#473/#593).
- **Client → workflow streaming** — that is signals and updates.
- **Cross-shard fan-in of one logical stream** — a stream is scoped to a single
  `exec_id` on its owning shard.

## See also

- [Durable streaming routes](durable-routes.md#stream-the-run) — an app route
  that streams the durable chunks of a keyed run, behind the app's own auth.
- `crates/autumn-harvest/examples/streaming_agent.rs` — a worked AI-agent-shaped example
  that publishes per-step chunks and documents the `curl -N` consumer.
- [`set_current_details`](architecture.md#current-details--operator-status-breadcrumb-issue-593) (#473/#593) — the single-value pull status
  companion.
- Engine-event SSE tail (#324) — the admin-only operator triage stream.
- Await-completion long-poll (#527) — terminal result delivery.
