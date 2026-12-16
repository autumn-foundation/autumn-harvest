# Design — reversibility of agent writes, phase 2: the unknown outcome

This record is phase 2 of the
[write-reversibility design][hub], the hub.
[ADR 0023](../adr/0023-write-reversibility.md) records the decision. The hub
holds the shared model, the corrections, the conflicts and the phase index.
Where this record and the hub differ, the hub wins.

Tracking issue: #2972. This record read the facts below at commit `6c94681`.

**Phase 2 adds no new `WorkflowEvent` variant and no Postgres migration.**
The SQLite backend gets one additive column, `harvest_tasks.reclaims`. An
opted-in run whose effective mode is not `Off` records the
`agent_reversibility_unknown` patch. The fault
paths P1, P2 and P3 ship always-on. A run that does not opt in and meets no
fault records the same bytes as before.

---

## 1. Problem

The larger gap is that Harvest can lose track of whether a write happened.
Four code paths repeat a write or leave its outcome unknown today:

- the harness tool timeout returns an ordinary error, so the model calls the
  tool again under a new call id;
- a workspace save failure after a successful call re-runs the tool;
- a crash, an orphan reclaim, a lease giveback or a redrive re-runs the call;
- an interrupt cancels an `interruptible` call that is half done.

This record fixes the four paths. The
[hub problem](DESIGN-2972.md#01-problem) states the gap in
`ToolEffect` and the saga rule.

## 2. Facts found before the plan

A short path is relative to `crates/autumn-harvest-agent/src/` for an agent
file, and to `crates/autumn-harvest/src/` for an engine file. A short path
after a full path in the same bullet is in the crate of that full path.

**Tools and effects**

- `ErrorKind` is `#[non_exhaustive]` and has no value that means "nothing
  changed" (`error.rs:15-42`). No recorded agent type stores an
  `ErrorKind` (`types.rs:973-987`).

**Outcome paths**

- The tool timeout arm returns `Ok(error_outcome(...))`
  (`crates/autumn-harvest-agent/src/harness.rs:1711-1714`). It drops the
  execution future and does not fire `ctx.cancel` (`harness.rs:1682-1683`).
- `DEFAULT_TOOL_TIMEOUT` is 9 minutes (`harness.rs:84`). `agent_tool_call`
  has `start_to_close = "10m"` and `RetryPolicy::fixed(1, ZERO)`
  (`workflow.rs:3999`). Open, execute and save each get their own
  `tool_timeout` (`harness.rs:1769`, `1792`).
- `agent_tool_call` passes the attempt deadline into `tool_call_with`
  (`workflow.rs:4005-4008`, `harness.rs:1599-1604`).
- `save_workspace` returns a retryable `Err` after `execute` succeeded. Its
  doc says that a new attempt runs the tool again (`harness.rs:1776-1798`).
  `open_workspace` raises the same two error types before `execute`
  (`harness.rs:1767-1774`). `call_tool` re-runs both, up to
  `WORKSPACE_CALL_RUNS = 3` (`workflow.rs:2673-2706`).
- The authorization arm saves no workspace change (`harness.rs:1702-1706`).
  `authorized_call` dispatches a new activity for each wait
  (`workflow.rs:2415-2462`). `can_wait` is
  `probe.is_none() && !unattended` (`workflow.rs:2423`).
- The interrupt race returns `INTERRUPTED_CALL` with no outcome from the
  activity (`workflow.rs:2472-2486`). `interruptible` is a provided method
  of the public `Tool` trait (`tool.rs:165-170`). Among compiled-in tools
  only `FnTool` opts in (`tool.rs:285`, `334`). Any app `Tool` impl may
  override it.
- A `start_to_close` timeout under `fixed(1)` appends `ActivityTimedOut`
  (`crates/autumn-harvest/src/timeout/activity_timeout.rs:311-352`).
  `dispatch` propagates it with `?` (`workflow.rs:2487`), so the run fails.
- SQLite checks `start_to_close` after the body ends, so a finished effect
  can record `ActivityTimedOut` (`crates/autumn-harvest-sqlite/src/schema.rs:233-240`).

**Re-dispatch paths**

- The Postgres claim sets `attempt = attempt + 1`
  (`crates/autumn-harvest/src/queue/claim_sql.rs:622`). An unstarted
  release restores it (`queue/claimed_task.rs:261-263`). A lease giveback
  keeps it, "because a handler can have run" (`claimed_task.rs:374-384`).
- Orphan reclaim counts crash strikes only (`poison_pill.rs:58-64`).
- A DLQ redrive enqueues a fresh row with `activity_id` `None`
  (`dlq.rs:599-614`, `queue/enqueue.rs:109`). Its handler sees
  `attempt() == 1`.
- Every claim that runs a handler appends `ActivityStarted` in the start
  transaction (`worker/activity_start.rs:977-1003`).
- The start path loads the full history only when `activity_id` is `None`
  (`worker/activity_start.rs:446-458`). That is the redrive row.
- SQLite crash recovery sets `RUNNING` rows to `PENDING` with no counter
  (`crates/autumn-harvest-sqlite/src/queue.rs:196-201`). The SQLite
  `attempt` counts failed attempts (`schema.rs:218`). So a crash re-run
  sees `attempt() == 1`.

The [hub fact on capability miss](DESIGN-2972.md#02-facts-found-before-the-plan-shared-by-several-phases)
states how a worker with no handler releases a task, and when the task
fails. The hub fact group "Signal ingress and its authorization" lists each
path that delivers a signal. It also states that no route checks a role per
signal name. The same hub section states that `AgentState` is
`#[serde(default)]`, and how `decide()` and `gated_call` act on each
recorded decision.

## 3. Options and decisions

These hub rows bind this phase:

- [K1](DESIGN-2972.md#03-corrections-to-the-report) replaces
  `attempt() > 1` with `ActivityContext::earlier_starts()`.
- [K2](DESIGN-2972.md#03-corrections-to-the-report): a
  `start_to_close` timeout fails the run, so the in-activity budget fires
  first.
- [K3](DESIGN-2972.md#03-corrections-to-the-report): an
  outcome with no kind gets a derived landing only under a recorded mode
  other than `Off`. Under `Shadow` it moves counters only (#2995).
- [K4](DESIGN-2972.md#03-corrections-to-the-report): the
  activity decides the save-side re-run, and `call_tool` does not change.
- [K11](DESIGN-2972.md#03-corrections-to-the-report): one
  inline reconcile activity runs per unknown call.
- [M1](DESIGN-2972.md#04-conflicts-resolved-against-the-code):
  a pending gate parks like any Ask, and a probe refuses at once.
- [M2](DESIGN-2972.md#04-conflicts-resolved-against-the-code):
  `idempotent()` gates re-execution and the default reconcile.
- [M3](DESIGN-2972.md#04-conflicts-resolved-against-the-code):
  `reconcile` has one signature and three results.
- [M4](DESIGN-2972.md#04-conflicts-resolved-against-the-code):
  `NotLanded` needs a strongly consistent lookup by key and a fence that the
  reconcile applied.
- [M9](DESIGN-2972.md#04-conflicts-resolved-against-the-code):
  the activity sets `kind` only on an opted-in request or a fault path.
  The workflow sets `ToolCallRequest.approval` only when the effective mode
  is not `Off`.
- [O28](DESIGN-2972.md#05-options-and-decisions): each generic
  signal ingress refuses `tool_reconcile:*`, and the `reconcile` answer
  routes deliver it ([O31](DESIGN-2972.md#05-options-and-decisions)).

| # | Option | Verdict |
|---|---|---|
| O4 | `attempt() > 1` as the only re-run signal. | Rejected ([K1](DESIGN-2972.md#03-corrections-to-the-report)). It stays one input of `earlier_starts`. |
| O5 | An agent-owned durable "started" marker. | Rejected. A heartbeat detail is row-scoped. A new table needs a migration and SQLite parity for a fact that history holds. |
| O6 | `ActivityContext::earlier_starts()` from `attempt`, `ActivityStarted` and a SQLite `reclaims` column. | **Chosen.** No new Postgres query. |
| O7 | Reconcile through the external outbox. | Rejected. It needs new `WorkflowEvent` types (`external_outbox.rs:36-40`). |
| O8 | Gate a pending reconcile by target or by equal arguments. | Rejected. One changed word defeats an argument check. The gate keys on the tool name. |
| O9 | An approval resolves a pending entry. | Rejected. A reviewer can approve a different target. |

## 4. Reverse brainstorm

| # | Failure | Answer | Phase |
|---|---|---|---|
| R1 | A worker dies mid-call, and reclaim re-runs a send. | `earlier_starts >= 1`. A tool that is not confined, not a trusted read and not idempotent does not run. The outcome is `Unknown{Rerun}`. A harness check that refuses the re-run gives the same outcome. | 2 |
| R2 | SQLite crashes, and the open flips `RUNNING` to `PENDING`. | The flip increments `reclaims`, so the guard applies. | 2 |
| R3 | A quarantine, then a redrive, makes a new row at attempt 1. | The full-history branch counts the earlier `ActivityStarted`. | 2 |
| R4 | The store fails after a networked `git push` landed. | The tool is not confined. The outcome is `Effect` with a "not saved" note. No second push runs. | 2 |
| R5 | Open, execute and save pass the 10-minute `start_to_close`. | Execute and save run under `min(tool_timeout, deadline - now - SAVE_RESERVE)`. The in-activity timeout fires first. | 2 |
| R6 | The model calls a timed-out tool again under a new call id. | Under `Enforce` the pending entry raises the next call of that tool to Ask. | 2 |
| R7 | A zombie forward lands after a readback found nothing. | `NotLanded` needs a fence that the reconcile applied ([M4](DESIGN-2972.md#04-conflicts-resolved-against-the-code)). Without one the reconcile is `Unknowable`. | 2, 3 |
| R8 | A tool raises `authorization_required` after it acted. | That breaks the documented contract. The harness drops the workspace change. Imported tools ask from the adapter before the call. | 2 |
| R9 | Validation errors become `Unknown` and gate a tool. | Built-ins move validation errors to `ErrorKind::Refused`. Shadow counts show app tools before `Enforce`. | 2 |
| R10 | The reconcile activity keeps failing. | `schedule_to_close` ends it. The workflow catches the error as unresolved and never uses `?`. | 2 |

This record owns R1 to R10. R7 also applies in phase 3, where fences first
ship. The [phase 3 record][p3] cites it.

The hub owns R30 to R38, on the reserved signal namespaces. R30, R31, R34
and R38 bind this phase. A forged answer must not lift a pending entry. A
forged key must not suppress a real one
([hub section 0.6](DESIGN-2972.md#06-reverse-brainstorm-how-can-this-design-fail)).

## 5. Design

### 5.1 Tool API: phase 2 methods

Each new method is provided, so no app tool breaks. The
[hub Tool API](DESIGN-2972.md#12-tool-api) lists the methods
of every phase.

| Method | Default | Phase |
|---|---|---|
| `fn reconciles(&self) -> bool` | `self.idempotent()` | 2 |
| `fn reconcile<'a>(&'a self, input: Value, capture: Option<&'a Classified>, ctx: &'a ToolContext) -> BoxFuture<'a, Result<Reconciled, AgentError>>` | re-execute under the same key when `idempotent()`, mapping `Ok` to `Landed` with `undo: None` and passing `Err` through; else `Unknowable`; never `NotLanded` | 2 |

```rust
// reversibility::{Classified, UndoToken} in every phase
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Classified {}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct UndoToken {}
```

**The reconcile signature (#3011).**

- `Classified` and `UndoToken` are
  [phase 3 types](DESIGN-2972-3-compensation.md#54-compensation-and-undo-tokens).
  Phase 2 ships each as an opaque name, so the signature never changes
  (#3011).
- Neither has a public field, a constructor or serde. No code outside the
  crate can build one in phase 2.
- Each phase 2 reconcile gets `capture: None`. Both types live at
  `reversibility::{Classified, UndoToken}` in every phase.
- Each type stays a struct, `#[non_exhaustive]`, `Send` and `Sync`. They
  never derive `Hash` or `Default`. A test asserts the auto traits.
- `reconcile` checks `idempotent()`, not `reconciles()`
  ([M2](DESIGN-2972.md#04-conflicts-resolved-against-the-code)). A failed
  re-execution proves nothing, `Refused` included, so the default never
  gives `NotLanded`.
- Phase 3 can change the default body. The
  [phase 3 record](DESIGN-2972-3-compensation.md#51-tool-api-phase-3-methods)
  must record such a change. It never changes the signature.

### 5.2 ErrorKind::Refused and the ToolContext fields

`ErrorKind::Refused` (phase 2) means that the tool checked the input before
it acted and changed nothing. `is_retryable` is `false`. Built-ins move
their argument errors to it in the same change.

`ToolContext` gains `attempt: u32` and `approval: Option<String>` (phase 2).
Its doc asks a caller to build it with `::new` plus fields, so a new field
breaks no such caller (`tool.rs:64-65`). A full struct literal still breaks.
`ToolContext` stays without `#[non_exhaustive]`, so `..ToolContext::new(..)`
keeps working. The upgrade guide names the full-literal break of each phase.
Phase 3 adds `precondition`, `effect_key()` and `compensation_key()`. The
[phase 3 record][p3] holds them.

`ToolContext.attempt` is `earlier_starts() + 1` on both backends
([section 5.5](#55-unknown-outcome-and-reconcile)). It is not
`ActivityContext::attempt()`, which stays 1 after a SQLite crash. The
reconcile context uses the recorded `UnknownOutcome.attempt + 1`.

### 5.3 Wire types this phase ships

Phase 2 adds `ToolCallRequest.approval`, which the tool-call activity reads.
It adds `ToolOutcome.kind` and `ToolOutcome.unknown`, which the workflow
reads. It adds `AgentState.unresolved`, which the durable agent reads. It
adds `ReconcileRequest`, the input of `agent_tool_reconcile`. The
[hub wire table](DESIGN-2972.md#13-wire-shapes) gives each
shape, its reader and the serde rules.

The hub holds the definition of `OutcomeKind` and `UnknownOutcome`. Phase 0
ships the types, and phase 2 first produces them. This record cannot be read
without them, so they are quoted here:

```rust
#[serde(rename_all = "snake_case")]
pub enum OutcomeKind { NoEffect, Effect, Unknown, AwaitingAuthorization,
                       #[serde(other)] Other }

pub struct UnknownOutcome { pub cause: UnknownCause, pub reconcilable: bool,
                            pub attempt: u32 }
pub enum UnknownCause { Timeout, ToolError, Rerun, Interrupted, #[serde(other)] Other }
```

### 5.4 Outcome kinds

The activity sets `kind` in `tool_call_with`. The workflow sets it only for
the outcomes it makes: refusals, interrupts and workflow-run tools.

Only these bases give `NoEffect`:

1. a harness refusal before dispatch: mandate, unknown tool, probe,
   read-only, `allowed_effects`, labels or skill (`harness.rs:1616-1660`),
   or a refused authorization, because the tool asks before it acts;
2. any failure of a confined tool, because only a recorded result moves the
   head;
3. any failure of a trusted read: a `ReadOnly` built-in on the fixed list,
   whose basis is `HarnessVerified` (hub section 1.1). An app tool that
   declares `ReadOnly` is not a trusted read;
4. `ErrorKind::Refused` from a compiled-in tool;
5. a reconcile result of `NotLanded`.

A person's `NotLanded` answer is not a basis.
[Section 5.5](#55-unknown-outcome-and-reconcile) says what it does.

Any other error from a tool that is not confined and not a trusted read is
`Unknown`. An imported tool's `Refused` is `Unknown` unless an operator
manifest entry says otherwise.

`AwaitingAuthorization` is the existing arm (`harness.rs:1702-1706`). A tool
raises it before it acts, by contract. It is never `Unknown`, so the
connect-and-rerun loop and its bound of `MAX_AUTHORIZATION_WAITS + 1` runs
stay as they are. A refused authorization ends as `NoEffect`.

**The post-execute discard (#3013).** The harness can drop the workspace
change of a call after `execute` returned `Ok`. Two arms do so: the
read-only refusal (`READ_ONLY_WORKSPACE_REFUSAL`) and the save cap. The
model reads an error in both.

- A confined or trusted `ReadOnly` tool gives `NoEffect`, by basis 2 or 3.
  The dropped change was its only change.
- Any other tool gives `Effect`. It returned a result, and it can reach a
  target outside the workspace. P2 reads a save failure the same way.
- The discard is never `Unknown`, so it makes no pending entry. The call
  never runs again.

**The kernel (#3013).** `classify_outcome` in `reversibility/kernel.rs`
reads the kind from a `CallPath`, with three flags. `confined` and
`read_only_trusted` give bases 2 and 3. `refusal_trusted` gives basis 4: a
compiled-in tool passes `true`, and an imported tool passes `false`.
`merge` gives basis 5. `may_execute` is the re-run guard of P3.

**As built (#3017).** The tool-call activity sets `kind` on each outcome
of a request that carries `rev`, and `unknown` when the kind is `Unknown`.
The module `reversibility::outcome` reads the flags from the live class.

- `confined` is `CallClass.confined`. `read_only_trusted` is a call whose
  class records scope `ReadOnly` and basis `HarnessVerified`, as the
  [hub](DESIGN-2972.md#11-two-axes-and-the-call-class) defines a trusted read.
- `refusal_trusted` is `true` for each tool, because every tool that a
  harness holds is compiled in. #3060 adds the imported-origin marker.
  [Section 5.1 of the phase 4 record](DESIGN-2972-4-mcp.md#51-mcp-manifest)
  says how it reads.
- A refusal before the tool resolves records `NoEffect` and no class. A
  missing skill is a harness refusal. A found skill is `Effect`.
- The time-out arm is `Timeout`. #3018 adds the bounded grace and the
  `outcome_unknown` text in every mode.
- `UnknownOutcome.reconcilable` is `Tool::reconciles`, and never true for
  an interrupt. `attempt` is `ToolContext::attempt`.
- The kind and its facts fit the result cap. The content is cut first. A
  cap too small for them drops the class, then the kind. The kind never
  changes the error flag, the authorization request or the head, so
  `Shadow` does not change the run.

**Kinds and the pending fold (#3013).** `fold_pending` moves the pending
state of one tool. Only an `Unknown` kind under `Enforce` adds an entry.
The state carries `ask_once`:

- A person's `NotLanded` lifts its entry and sets `ask_once`. A person
  applies no fence, so the next call of that tool asks once.
- An operator `ClearAll` sets `ask_once` for the same reason. It also lifts
  each entry and the overflow flag.
- A fenced `NotLanded` from a reconcile sets no `ask_once`, because it is
  basis 5.
- Only an approval clears `ask_once`. A refused approval keeps it, so the
  next call asks again.
- `gates` is true while an entry, the overflow flag or `ask_once` remains.
  The kernel `gate` then asks, or refuses at once in a probe.

**As built (#3027).** The workflow sets the kind of each outcome that it
makes, with `reversibility::made::mark`. Only a run that passed the
`agent_reversibility_unknown` patch gets one. No history records these
outcomes, so a kind moves only the unit fold and the pending gate.

- `NoEffect`, by basis 1: a policy Deny, a rejection, an approval timeout,
  an unreadable decision, a probe refusal (a Deny of the pending gate),
  `INTERRUPTED_APPROVAL`, a refused authorization and
  `INTERRUPTED_AUTHORIZATION`. The workflow enum `CallEnd` holds each text,
  and the text does not change.
- A workflow-run tool: the follow-up, notes and state memory tools are
  `Effect` when they act and `NoEffect` when they refuse, because each
  refusal comes before any change. A refused delegation, sweep or peer send
  is `NoEffect`. A durable-peer Ask is `Effect` once its message is out. A
  started sweep is `Effect`, and a failed one is `Unknown{ToolError}`.
  Both take the sent path, and `Reached::Sent` carries the outcome. So the
  fold lands a failed sweep `Unknown`, and the `unknown` counters count it
  as `tool_error`. A sent call reads only a recorded kind.
- An inline delegation is `Effect` when its child completes. Any other end
  is `Unknown`, with the cause `Interrupted` when an interrupt ended the
  child, and `ToolError` otherwise. The workflow cannot ask a child again,
  so neither is reconcilable.
- A workflow-run tool adds no pending entry. An inline child adds the
  entries of its own calls to the same tree. A fan-out sibling is an opaque
  step and gets no kind.
- The unit cases are in the tests of `workflow.rs`, `reversibility/made.rs`
  and `reversibility/landing.rs`.

### 5.5 Unknown outcome and reconcile

**P1, in-activity timeout.**

- Execute under `min(tool_timeout, deadline - now - SAVE_RESERVE)`. Bound
  the save the same way. The in-activity timeout then fires before
  `start_to_close`.
- At the in-activity deadline, fire `ctx.cancel`. Then wait a short bounded
  grace inside `SAVE_RESERVE`, and drop the execution after it. The grace
  gives the tool body time to stop, as `forward_cancellation` does on a real
  cancel. Today `tokio::time::timeout` drops the future first, so a later
  cancel reaches only a clone of the token (`harness.rs:1681-1714`).
- The kind is `NoEffect` for a confined or trusted `ReadOnly` tool. Otherwise
  it is `Unknown{Timeout}`, reconcilable when `reconciles()` is true.
- The model reads:
  `{"error":"outcome_unknown","detail":"<tool> may have taken effect. Do not call it again for this."}`.
  The text promises no check. Only an `Enforce` run with the patch
  reconciles the call, and `reconcile::merged` then replaces the text. Under
  `Off` and `Shadow` nothing checks the result (section 6.1).

**As built (#3018).**

- `harness::SAVE_RESERVE` is 60 s. The open and the execute each run under
  `min(tool_timeout, deadline - now - SAVE_RESERVE)`. A deadline shorter
  than four reserves keeps a quarter of the time left as the reserve, so a
  short attempt still gives the tool most of it.
- The save runs under `min(tool_timeout, deadline - now - 5 s)`. The 5 s
  report reserve lets the activity record its result. A slow save keeps its
  retryable `Err`, and P2 owns that arm.
- The call gets a child of the activity token. The grace is
  `min(10 s, budget / 4)`, so it ends inside the reserve. A result inside
  the grace is dropped. The timeout decides the outcome.
- `ToolContext.deadline` is the end of the execute budget, so a tool such
  as the sandbox refuses work that cannot finish before the cut.
- The kind is set in every mode, because the timeout is a fault path (M9).
  A call with no opt-in reads the class of its tool at the base vocab for
  the trusted bases, and records no class. A confined or trusted read keeps
  the old text "the tool did not finish within <budget>".
- The text that does not fit the result cap keeps only
  `{"error":"outcome_unknown"}`.
- The SQLite backend runs the body with no activity context. The body takes
  the `start_to_close` of `agent_tool_call` as its deadline, because SQLite
  checks that bound only after the body ends.
- The two section 9 rows on P1 are in `tests/agent_reversibility.rs`, in
  the modules `tool_timeout` and `tool_timeout_run`. The paused-clock cases
  of the deadline row are in `src/reversibility/timeout_tests.rs`, because
  they read the grace and the report reserve, which are crate-private.

**P2, save failure after a successful execute.**

- A confined tool keeps today's behaviour. The activity returns `Err`, and
  `call_tool` runs it again, up to three runs.
- Any other tool returns `Ok` with kind `Effect`, the tool output and no
  head. It adds a note for the model. The note reads "the file changes of
  this call were not saved; the workspace is as before the call".
- An open-side failure keeps its retryable `Err`, because the tool never
  ran. `call_tool` does not change.

**As built (#3019).**

- The failure is a retryable store error or a save past its budget, which
  ends five seconds before the deadline. A store error that is not
  retryable still fails the activity, as before. It never ran the tool
  again.
- "Confined" is the sealed `Confined` marker of the tool, read from the
  tool itself, so the call needs no opt-in.
- The note is `harness::NOT_SAVED_NOTE`. It leads the content, before the
  output, so a cut under the result cap keeps it. A cap too small for the
  note keeps only the cut note.
- The path is `CallPath::Discarded`, as for the post-execute discard. It
  gives `Effect` for a tool that is not confined. The kind is set in every
  mode, because the failed save is a fault path (M9).
- `call_tool` does not change. Only its doc names the new rule.
- The record row of section 9 is in `tests/agent_workspace.rs`. The cap
  case is in the unit tests of `harness.rs`, and the slow save is in
  `src/reversibility/timeout_tests.rs`.

**P3, re-dispatch.** The engine adds `ActivityContext::earlier_starts() -> u32`:
the number of earlier claims of this activity whose handler may have started.

| Backend | Source |
|---|---|
| Postgres | `max(attempt - 1, n)`. `n` counts `ActivityStarted` for this activity id before this claim. It comes only from the full-history branch of the start transaction, where `activity_id` is `None`. No query text changes. |
| SQLite | `attempt` plus a new `reclaims` column. `reclaim_orphaned_running` and `reclaim_running_for_execution` increment it. `schema::migrate` adds it. |

`tool_call_with` applies the re-run guard after the harness checks and
before `open_workspace`. The guard holds when `earlier_starts > 0`. It also
needs a tool that is not confined, not a trusted read and not
`idempotent()`. Then the call does not run. The outcome is
`Unknown{Rerun, attempt}`.

A harness check that refuses a call with `earlier_starts > 0` is not basis
1. The earlier start was dispatched and may have acted, for example on a
worker with another build. So the refusal is `Unknown{Rerun, attempt}` too,
unless the tool is confined or a trusted read. A refusal by the mandate or
by an unknown name has no tool to prove the repeat safe, so it is always
`Unknown{Rerun}` there. `rerun_in_doubt(true)` keeps basis 1.

`StartedActivity` carries the new count into `ActivityContext`
(`worker/activity_start.rs:628-632`, `worker/activity_task.rs:756-799`).
`AgentHarness::rerun_in_doubt(true)` turns the guard off for an app that
relied on at-least-once runs.

**As built (#3020).**

- `AgentHarness::tool_call_with_starts` takes `earlier_starts`.
  `agent_tool_call` passes `ctx.earlier_starts()`, and `tool_call_with`
  passes 0.
- The guard reads `confined` and the trusted read from the class that the
  outcome kind reads. That is the live class of an opted-in call, or the
  class at the base vocab. So the guard and `classify_outcome` agree, and a
  refused re-run is always `Unknown{Rerun}`.
- The refused re-run is a fault path, so its kind is set in every mode
  (M9). The model reads the `outcome_unknown` text of P1.
- `ToolContext.attempt` is `earlier_starts + 1` on each path that builds a
  context.
- An app `ReadOnly` tool is not a trusted read, so it does not run again
  either. The `ReadOnly` crash case of section 9 sets `rerun_in_doubt(true)`
  to keep its re-run. A second case shows the refusal without it.
- On SQLite the tool call runs a body that gets its activity context,
  through `SqliteRuntime::register_activity_with_context`. The body holds
  the harness itself. So a runtime whose shared state the app holds, or
  replaces after `sqlite::register`, keeps its tool calls and the guard.
  The reconcile registers the same way.
- A refusal by a harness check after an earlier start is not basis 1.
  `kernel::refused_path` maps it to `CallPath::Rerun`, unless the tool is
  confined or a trusted read. The
  refusal then is `Unknown{Rerun}`, in every mode, and the model reads
  `outcome_unknown`. `rerun_tests.rs` holds the cases, and V12 proves the
  rule.
- The Postgres row of section 9 reads the recorded outcome of the redriven
  call. The run does not go on after it, because the redrive of an
  activity leaves the workflow task of the run `FAILED`. That gap is in the
  engine redrive, not in the guard.

A residual `start_to_close` timeout still fails the run. A
`ForkEffects::Live` fork and a reset re-run effects under a new execution id,
so under new keys. They are explicit operator choices. The `mutate` scope
keeps them ([hub section 1.6](DESIGN-2972.md#16-reserved-signal-namespaces)
states this scope).

**P4, interrupt.** An interrupted `interruptible` call is
`Unknown{Interrupted}`, not reconcilable. When `ModelTurn.classes` records
the call as confined or trusted `ReadOnly`, it is `NoEffect`.

**As built (#3027).**

- `dispatch` makes the outcome of an interrupted call with
  `reversibility::made`. It asks `classify_outcome` with
  `CallPath::Interrupted` and the flags of the class that the turn
  recorded. A call with no recorded class is `Unknown{Interrupted}`. The
  attempt is 1, because the workflow does not read the earlier starts.
- `Reached::Interrupted` carries the outcome, so `landing::landed` folds
  it by its kind under the patch. `Unknown` is P for a shared call, a
  Local bound stays Local, and `NoEffect` lands nothing.
- Under `Enforce` the interrupted call adds a pending entry with the cause
  `Interrupted`, as a call that ran does. It runs no reconcile. The entry
  of a durable agent crosses the op, so the interrupt message asks before
  it calls the tool again.
- The record row of section 9 is in `tests/agent_reversibility.rs`, module
  `interrupted_calls`. A drive is dropped while the tool runs, and the
  interrupt then wins the race.

**Reconcile.**

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Reconciled {
    #[non_exhaustive] Landed { output: Value, undo: Option<Box<UndoToken>> },
    #[non_exhaustive] NotLanded {},
    #[non_exhaustive] Unknowable { reason: String },   // reason goes to tracing only
}
impl Reconciled {
    pub fn landed(output: Value) -> Self;                // undo: None
    pub const fn not_landed() -> Self;
    pub fn unknowable(reason: impl Into<String>) -> Self;
}
```

- `Reconciled` has no serde and is not a wire type. The activity maps
  `Landed` to `Effect`, `NotLanded` to `NoEffect` and `Unknowable` to
  `Unknown`.
- `Landed.undo` has the type of `ToolOutcome.undo`. Phase 2 drops it, and
  outside code can only set `None`.
- Outside code builds a result through the constructors. A later phase can
  then add evidence to a variant with no break (#3011).
- Outside code that matches `Reconciled` reads an unknown variant as
  `Unknowable`. Inside the crate the match stays exhaustive, so the V15
  merge stays total.
- The V15 kernel input stays a plain verdict of three values, so the opaque
  `UndoToken` never reaches Verus.
- The workflow reads a missing kind, `Other`, an undecodable result, an
  activity error or a timeout as unresolved.

- `NotLanded` is valid only when the forward call cannot land later. Two
  things must hold. A strongly consistent lookup by key found nothing. The
  reconcile applied a fence ([M4](DESIGN-2972.md#04-conflicts-resolved-against-the-code)). A search returns `Unknowable`.
- In `run_tool`, after `authorized_call` returns `Unknown` with
  `reconcilable`, the workflow runs
  `agent_tool_reconcile(ReconcileRequest { call, unknown })` on the agent
  queue, inline in the same slot.
- `ReconcileRequest` has required fields, `deny_unknown_fields` and
  `#[non_exhaustive]`. It is one argument, because a worker ignores an extra
  positional argument without error.
- Phase 3 adds `capture` under `serde(default, skip_serializing_if)`. An
  older worker then fails the decode, and the call stays unresolved (#3011).
- Attributes: `start_to_close = "2m"`, `schedule_to_close = "10m"`,
  exponential retry. The engine enforces `schedule_to_close` while workers
  are down.
- The activity repeats the harness checks. It builds the `ToolContext`
  with the same key and the recorded `UnknownOutcome.attempt + 1`.
- A retryable `ErrorKind` becomes a retryable activity error. Any other error
  is `Unknowable`. The workflow reads an activity error or timeout as
  unresolved, and never uses `?`.

The model reads one merged result per call id:

| Reconcile | Kind | Model reads |
|---|---|---|
| `Landed` | `Effect` | the tool output, cut like any result, with no head |
| `NotLanded` | `NoEffect` | "the call did not take effect (confirmed by a readback); you may call it again" |
| `Unknowable`, deadline, or not reconcilable | `Unknown` | "<tool> may have taken effect. Do not call it again for this. A person must confirm. The next <tool> call needs approval." |

**As built (#3023).**

- `agent_tool_reconcile` takes `ReconcileRequest { call, unknown }`. `call`
  is the `ToolCallRequest` of the last dispatch of the call, so the
  activity repeats the same checks on the same request. A call that passed
  a connect wait therefore carries its `authorization_waits`. A tool
  whose `reconciles()` is false is not asked. The reconcile gets no workspace, so it never moves the head.
- The retry is `exponential(100, 1 s)`, so `schedule_to_close` ends the
  retries first. A retryable `ErrorKind` and a reconcile past its budget
  return the retryable error `RECONCILE_FAILED`. The budget keeps the 10 s
  cancel grace and the 5 s report reserve of the attempt. A reconcile that
  ignores its cancellation therefore still ends before the deadline.
- `run_tool` keeps a copy of the request only under `Enforce` and the
  patch. It reads the kind through `landing::read_kind`. Only a recorded
  `Unknown` of a dispatched call settles. A derived `Unknown` keeps its
  text, and the pending gate of #3024 decides it.
- The workflow records `agent.reversibility.reconcile_fits` before the
  schedule, as the approval notice does. An input over the caps is
  unresolved, and no schedule runs.
- The workflow reads `ActivityFailed`, `Timeout`, `PayloadTooLarge` and
  `PayloadTooDeep` as unresolved. A cancel and any other engine error still
  end the workflow task.
- The result reads as an answer only with the kind `effect` or `no_effect`.
  The merged outcome keeps the class of the call. Only an unresolved call
  keeps its `unknown` facts. Each text keeps to the result share of the
  request cap.
- The reconcile does not race an interrupt. An interrupt of a durable op
  waits for it, at most `schedule_to_close`.
- An evaluation stubs the activity with an error, so the call stays
  unresolved. No tool runs in an evaluation.
- The record rows of section 9 are in `tests/agent_reversibility.rs`,
  module `reconcile`. The activity cases, the request decode and the merge
  are in `src/reversibility/reconcile_tests.rs`.

**Pending gate.**

- `Tree.unresolved: BTreeMap<String, Vec<Unresolved>>` maps a tool name to
  entries `{ signal, step, call_id, cause }`, at most 4 per tool. A
  durable agent carries the map in `AgentState.unresolved`.
- An overflow stores no new entry. It sets a sticky `overflowed: true` flag
  for the tool in the same map. The flag keeps the gate after every stored
  entry is answered.
- Only an operator `ReconcileAnswer::ClearAll` for that tool clears the
  flag. The answer records who sent it.
- In `decide()`, before the match, for each entry of `call.name`, the
  workflow drains its signal with `try_wait_for_signal`. A readable
  `ReconcileAnswer { Landed | NotLanded }` removes the entry. An unreadable
  one keeps it.
- A person's `NotLanded` lifts the entry. The next call of that tool still
  gets `RequireApproval` once, with a reason that names the answer. It never
  changes the recorded outcome to `NoEffect` for the model.
- `tool_reconcile:` is a reserved signal namespace
  ([hub section 1.6](DESIGN-2972.md#16-reserved-signal-namespaces)).
  Each generic signal ingress refuses it, the Vantage form and MCP Tasks
  included. Of the management API routes, only the `reconcile` answer
  routes deliver it, under the answer grant, on both backends.
- The route decodes the payload as a `ReconcileAnswer`, and refuses an
  undecodable one with `400`. It writes `answered_by` from the audit actor
  into the payload.
- Embedder code can still send the signal through the engine. The workflow
  therefore trusts an answer as far as it trusts the embedder.
- No `harvest.entity.op` control op clears `AgentState.unresolved`. A
  `mutate` caller can send a control op on the generic route. The control
  arms reset other fields of `AgentState` (`agent/mod.rs:1857-1919`).
  `ClearTranscript`, `ResetMemory` and `ResetWorkspace` keep the map and
  its `overflowed` flags.
- A person's answer never yields `NoEffect`. A person applies no fence, so
  the answer cannot meet the `NotLanded` rule of
  [M4](DESIGN-2972.md#04-conflicts-resolved-against-the-code).
- When an entry remains, Deny stays Deny. Allow and `RequireApproval` become
  `RequireApproval` with a reason that names the pending call and its
  signal.
- A probe refuses at once with `NoEffect` ([M1](DESIGN-2972.md#04-conflicts-resolved-against-the-code)).
- An approval releases one call. It never resolves an entry.
- The signal is `tool_reconcile:{round}:{position}:{call_id}`, which is
  unique over the life of the tree or the agent.
- While the map is not empty, the workflow sets the search attribute
  `agent_unknown_outcome` with `upsert_search_attrs`, as
  `AUTHORIZATION_ATTR` does (`connect_waits.rs:33`).
- A rollback to a binary below phase 2 drops `AgentState.unresolved` at a
  checkpoint, because `AgentState` has no `deny_unknown_fields`. Workflow
  code cannot read its own search attributes, so it cannot detect the loss.
  `determinism.rs:48` offers `upsert_search_attrs` only. So a rollback
  below phase 2 is unsupported while any run has `agent_unknown_outcome`
  set. The upgrade guide says so, and tells the operator to query that
  attribute before a rollback.

**As built (#3024).**

- `Tree.unresolved` is `BTreeMap<String, PendingTool<Unresolved>>`, by
  tool name. `PendingTool` is the kernel state of #3013: `entries` (at most
  `MAX_PENDING = 4`), the sticky `overflowed` flag, the `overflow_signal`
  entry of the first call that overflowed, and `ask_once`. A tool whose
  state gates nothing has no key. #3025 carries the map in
  `AgentState.unresolved` and adds its serde.
- `Unresolved` is `{ signal, step, call_id, cause }`. `step` is the step of
  the request. A recorded `Unknown` keeps its cause. A derived `Unknown`,
  which has no facts, records `ToolError`, because the outcome is an error
  of a tool that may have acted.
- `run_tool` folds the merged outcome of each dispatched call with
  `kernel::fold_pending`. It reads the kind through `landing::read_kind`,
  so only `Unknown` under `Enforce` and the patch adds an entry. A
  workflow-run tool and an interrupted call add none here. #3027 owns the
  interrupt kind of P4.
- The signal is `reversibility::reconcile_signal`. The round of a durable
  agent comes from `AgentState.rounds`, so a name stays unique across ops.
- `ReconcileAnswer` is `{ verdict, answered_by }`. `verdict` is `landed`,
  `not_landed`, `clear_all`, or a catch-all that changes nothing.
- `decide()` applies the pivot rule, then the pending gate. The gate drains
  each entry signal of the tool, and then the overflow signal, with
  `drain_signals_raw`. So an unreadable payload does not hide a readable
  one that follows it.
- The drain finds an entry by its signal name, never by its place. So a
  late answer for an entry that is gone matches no other entry (lesson b
  of phase 1).
- `clear_all` on any of these names lifts the whole state, and sets
  `ask_once`. `landed` or `not_landed` on the overflow signal lifts
  nothing.
- The pending text leads the reason and names the signal first, so the
  reason cut of the notice keeps it. A probe gets a Deny with the same
  text.
- An `Approve` or an `Edit` folds `Approved`, which clears `ask_once`
  only. A rejection, an unreadable decision and a timeout keep it.
- Under `Enforce` the speculative rule refuses each app call of a probe
  first. So a probe makes no entry itself, and its refusal is tested on
  `pending::pending_decision`.
- The record rows of section 9 are in `tests/agent_reversibility.rs`,
  module `pending_gate`, each with a strict replay. The fold and the
  decision cases are in the unit tests of `reversibility/pending.rs`.

**As built (#3025).**

- `AgentState.unresolved` is `Unresolveds`, the map of `Tree.unresolved`.
  It has `skip_serializing_if` on an empty map, so a state with no entry
  writes no key.
- `segment_tree` reads it only for an op under `Enforce` that passed the
  `agent_reversibility_unknown` patch. `fold_segment` writes it back from
  such an op, a failed op included. Any other op starts with an empty map
  and keeps the state as it was. So a later op under `Enforce` still gates.
- No control op clears it. Continue-as-new carries it in the state.
- Each op of a durable agent first drains the answer signals of every
  entry in the state, whatever the op does (#3029). A run
  passes no signal that it read to the next run. So an answer that only a
  later call of the tool drained was lost at the checkpoint.
- `PendingTool` gets its serde in `reversibility/pending.rs`, not in the
  kernel, because Verus checks a copy of the kernel type. Each part that
  holds nothing is left out, so a state that only asks once writes
  `{"ask_once": true}`.
- A stored state over `MAX_PENDING` keeps its gate. The first 4 entries
  stay, the overflow flag is set, and the next entry becomes the overflow
  entry when there is none. An unknown field is ignored.
- `Unresolved`, `Pending` and `Unresolveds` are public, because
  `AgentState` is. `Unresolved` is `#[non_exhaustive]`.
- A strategy op runs its draws as child runs, and a child does not read the
  map of the agent. A draw therefore starts with no entry of an earlier op.
- The record rows of section 9 are in `tests/agent_reversibility.rs`,
  module `pending_state`. The pre-patch history is the fixture
  `tests/fixtures/pre_3025_history.json`, which `512e329` recorded.

**As built (#3026).**

- `reversibility::UNKNOWN_OUTCOME_ATTR` holds the key
  `agent_unknown_outcome`. The crate root exports it beside
  `AUTHORIZATION_ATTR`. Its value is `true`.
- The tree writes it only when the map changes between empty and not
  empty. A new entry, an answer drained by the gate and an approval can
  each change it. An upsert of `None` removes the key.
- A tool stays in the map while it holds an entry, the overflow flag or
  `ask_once`. So the flag keeps the attribute until `clear_all`. After a
  `not_landed` or `clear_all` answer, `ask_once` keeps it until the
  approval of the next call.
- The durable agent writes it from `AgentState.unresolved` in its status
  upsert, at the start and the end of each op. Both engines also copy the
  search attributes to the run after a continue-as-new.
- A run that ends with an entry keeps the attribute. A list of running runs
  shows only the live ones.
- The upsert appends no event, and replay sends none. A run that never
  holds an entry writes no attribute. The durable agent removes a missing
  key, which changes no stored byte.
- The record rows are in `tests/agent_reversibility.rs`, modules
  `pending_gate` and `pending_state`, and in
  `tests/agent_reversibility_postgres.rs`, which lists a pending run on
  Postgres.

**As built (#3028).**

- A `Shadow` run that passed the `agent_reversibility_unknown` patch folds
  a shadow pending set, `Tree.shadow_pending`. It reads the same paths as
  the `Enforce` state: a call that ran and an interrupted call. The kernel
  fold runs as `Enforce` would run it, with the same bound of 4.
- The set never gates a call, drains no signal, writes no search attribute
  and is not stored. Each run and each durable op starts it empty. No
  answer reaches it, so it is an upper bound of the `Enforce` state: a
  reconcile could lift an entry that it keeps.
- `RevCounters.pending_gates` counts a call when the pending state, or the
  shadow set, would gate it, and the table, the run rules and the app
  layers allow it. A probe counts nothing, because its gate refuses.
- A pivot-rule Ask does not stop that count. The pending gate wins the
  tie, and the pivot Ask then counts nothing, so the added-load counts
  stay disjoint. Its text also leads the reason of the notice. Without
  this rule, a second call of a P tool would never count, because the
  unknown outcome of the first call commits the unit.
- `RevCounters.unknown` counts each outcome that the unit fold reads as
  `Unknown`, by its cause. Under `Enforce` the fold reads the outcome after
  any reconcile, so a resolved call counts nothing. A derived `Unknown`, or
  one with no facts, counts as `tool_error`, as its pending entry does.
  `other` stays 0, because a recorded `UnknownCause::Other` fails the task
  first (M7).
- `unclassified_outcomes` keeps its phase 1 rule (#2995).
- The counts mean the same under `Enforce`. `Off`, and a run that did not
  pass the patch, count nothing new, so an old history replays to the same
  report.
- `samples` maps `pending_gates` to the `pending_gate` events kind, and
  each cause of `unknown` to `harvest.agent.reversibility.unknown_outcomes`
  with the label `reason`. The label is the wire name of the cause.
- The record rows are in `tests/agent_reversibility.rs`, module
  `shadow_pending`.

**As built (#3029).**

- `AnswerKind::Reconcile` has the route segment `reconcile` and accepts
  `tool_reconcile:` only. `AGENT_ANSWER_ROUTES` holds eight routes, because
  #3005 added the two `demotion` routes first.
- The two routes take `require_admin` as a route layer, on Postgres and on
  SQLite. They share the checks, the key and the audit row of the other
  answer routes.
- The route decodes a `ReconcileAnswer` and stamps `answered_by` with
  `ReconcileAnswer::answered_by` from the audit actor. It also refuses the
  catch-all verdict with `400` `undecodable_answer`. The workflow would
  ignore it, so a refusal tells the sender at once.
- `harvest agents answer` and the Vantage answer form take the kind
  `reconcile`.
- The Postgres rows are in the plugin test
  `tests/reserved_signal_namespaces/answers.rs`. The SQLite route parity
  is in `tests/sqlite_plugin/reserved_parity.rs`. The SQLite run that a
  reconcile answer lifts is in `tests/sqlite_plugin_agent.rs`.

`ToolCallRequest.approval` holds the approval signal name. `gated_call`
holds a `ToolCall`, not a `ToolCallRequest`, and `run_tool` builds the
request (`workflow.rs:2174-2213`). So `Slot` carries the approval signal
name from the `Approve` and `Edit` arms into `run_tool`. `run_tool` sets
the field only when the effective mode is not `Off` and the
`agent_reversibility_unknown` patch passed. A run with no opt-in records
the old request bytes, so a strict replay of an old history still matches.

## 6. Replay and upgrade

### 6.1 Always-on activity fixes

P1, P2 and P3 ship always-on in phase 2, with no shadow release. Their
results are recorded in `ActivityCompleted`, so they carry no determinism
risk. They only remove duplicate writes. `rerun_in_doubt(true)` turns P3
off.

These fixes stop Harvest from running such a call again in every mode.
They do not stop the model. Under `Off` and `Shadow`, the model can still
call the tool again under a new call id. Only the `Enforce` pending gate
asks before that call ([R6](#4-reverse-brainstorm)).

### 6.2 Mode, patch and old workers

Phase 2 is the first phase that allows `Enforce`, because outcome kinds
first exist here. Phase 1 refuses an `Enforce` ceiling. The
[hub mode section](DESIGN-2972.md#21-mode) holds the steps
that read the mode, and the behaviour of each mode.

The `agent_reversibility_unknown` patch gates the reconcile activity, the
pending gate and the outcome mapping. An outcome with no kind keeps the
rule of the
[phase 1 record](DESIGN-2972-1-shadow.md#53-unit-state-the-fan-out-bound-and-the-follow-up-seed).
An `Effect` with no class is `Unknown`. The
[hub patch ids](DESIGN-2972.md#22-patch-ids) list every
patch and its phase.

The [hub drain precondition](DESIGN-2972.md#23-drain-precondition-and-old-workers)
lists what each old worker drops. It also maps an outcome with no kind under
`Shadow` and `Enforce`. A rollback below phase 2 drops `AgentState.unresolved`.
[Section 5.5](#55-unknown-outcome-and-reconcile) says why that rollback is
unsupported while any run has `agent_unknown_outcome` set.

**As built (#3021).**

- `UNKNOWN_PATCH` in `reversibility/mode.rs` holds the patch id. `read_mode`
  asks it after the value patches, only when the recorded mode is `Shadow`
  or `Enforce`. `RevRun.unknown_outcome` keeps the result, and each phase 2
  command of the run reads it.
- A fan-out child and a draw ask the patch too. They still ask no value
  patch. Each one runs tool calls under the mode of its parent, so its
  calls need the same gate.
- `Slot.approval` carries the approval signal name from the `Approve` and
  `Edit` arms of `gated_call`. `run_tool` sets `ToolCallRequest.approval`
  only when `RevRun.unknown_outcome` holds. The tool-call activity copies
  it into `ToolContext.approval`.
- `AgentHarness::enforce_ceiling_for_tests` is a `#[doc(hidden)]` hook that
  sets the ceiling to `Enforce` with no check. #3031 removes it.
- `tests/fixtures/pre_3021_history.json` pins four runs from before the
  patch. Two of them opt in to `Shadow`. Each one replays strictly on a
  worker with a `Shadow` or an `Enforce` ceiling.

**As built (#3022).**

- `reversibility::landing::read_kind` is the one read of a recorded kind
  in workflow code. It returns `None` when the mode is `Off` or the run
  did not pass `RevRun.unknown_outcome`. The caller then keeps
  `landed_v1`, so a run that crossed the deploy keeps the phase 1 mapping.
- An outcome with no kind maps to `Unknown` when `is_error`, and to
  `Effect` otherwise, under `Shadow` and `Enforce` (K3). The read writes
  no kind back and keeps no facts, so a derived `Unknown` is not
  reconcilable. `ReadKind.derived` marks it, so a later reader can count
  it under `Shadow` only.
- `landing::landed` maps the read kind as the phase 1 record says.
  `NoEffect` and `AwaitingAuthorization` give `Nothing`. `Effect` with a
  class gives `Effect`, and with no class gives `Unknown`. `Unknown` gives
  `Unknown`, which the unit fold reads as P.
- `landing::fold` takes the run, and `UnitStep::finish` passes
  `Tree.mode`. A workflow-run tool keeps its bound as its class.
- `OutcomeKind::Other`, and `UnknownCause::Other` on an `Unknown` kind,
  fail the workflow task through `mode::contained_panic` (M7). Facts on
  another kind are not read, so they never fail a task.
- Under the patch the `Enforce` refusal of a class above its bound is
  `NoEffect`. It lands nothing and is no violation.

**As built (#3031).**

- `check_ceiling` accepts `Enforce`, so
  `AgentHarness::reversibility_ceiling(RevMode::Enforce)` returns `Ok`.
  `CeilingRefused::EnforceNotYet` is gone. It never shipped in a release.
  The builder still refuses `Unknown`, and the ceiling still defaults to
  `Off`.
- The clamp stays. A class whose basis is not `HarnessVerified` still
  reads `Irreversible` under `Enforce`.
  `enforce_ceiling::enforce_ceiling_is_accepted` in `agent_reversibility.rs`
  shows it for an app `Write` tool that declares `Clean`.
- `turn::acting` reads an `Unknown` request mode as `Enforce`, the
  strictest mode that a phase 2 binary implements (hub section 2.1). It
  read `Shadow` in phase 1. The model-turn table layer, the speculative
  rule and the activity re-check follow it.
- The hook `AgentHarness::enforce_ceiling_for_tests` is gone. Each test
  that used it calls `reversibility_ceiling(RevMode::Enforce)`.

**As built (#3032).**

- The upgrade guide `docs/upgrading/agent-unknown-outcome.md` opens with
  the drain order and the rollback limit. The adapter guide links both
  from its `Enforce` section and from the pending gate.
- An answer lifts its entry only when the workflow next decides a call of
  the tool. After `not_landed` or `clear_all` the attribute stays until
  the next approval. So the rollback steps keep the ceiling at `Enforce`
  until each run clears, and then lower it to `Off`.
- A worker below phase 2 sends no approval name and schedules no
  reconcile. So a rollback also waits until no running execution holds
  the marker of the patch. A durable agent meets that rule only in an
  execution that starts after its last op under `Shadow` or `Enforce`.
- `tests/reversibility_docs.rs` guards the drain order, the rollback limit,
  the texts that the model reads and the section on the cost of a crash.
  It reads the patch ids from the hub table and the texts from the public
  constants, so it copies no list.

## 7. Verus proof targets

The proofs go in `formal/verus/src/agent_reversibility.rs`. The kernel
lives in `crates/autumn-harvest-agent/src/reversibility/kernel.rs`. The
[hub Verus section](DESIGN-2972.md#4-verus-proof-targets)
states the contract regeneration and indexes every target.

| # | Target | Phase |
|---|---|---|
| V11 | `may_execute(earlier_starts, confined, read_only_trusted, idempotent)` is false when `earlier_starts > 0` and all three flags are false. | 2 |
| V12 | `classify_outcome` gives `NoEffect` only from bases 1 to 5. `AwaitingAuthorization` is never `Unknown`. A timeout or a non-`Refused` error of a tool that is not confined and not a trusted read gives `Unknown`. The post-execute discard is never `Unknown`. A refusal after an earlier start (`refused_path`) is never `NoEffect` unless the tool is confined or a trusted read. | 2 |
| V13 | The authorization theorems still hold. An authorization re-run has `earlier_starts == 0`. | 2 |
| V14 | `gate(decision, pending, probe)` is monotone. Deny stays Deny. Pending in a probe refuses. Pending elsewhere gives at least `RequireApproval`. | 2 |
| V15 | `merge(Unknown, reconciled)` is total. `NoEffect` comes only from `NotLanded`, and `Effect` only from `Landed`. | 2 |
| V16 | The pending fold adds an entry only for `Unknown` under `Enforce`. It removes one only on a readable answer or a reconcile result. An approval never removes one. An overflow sets a sticky flag that only `ClearAll` clears. A person's `NotLanded` sets `ask_once`, and only an approval clears it. The fold keeps at most 4 entries. | 2 |

The soundness of `earlier_starts` is a conformance property, not a Verus
target ([section 9](#9-tests)).

## 8. Acceptance criteria

- Harvest never runs a non-idempotent `Write` tool a second time on its own
  after a timeout, a save failure or a re-dispatch. This holds in every
  mode.
- After a timeout or a re-dispatch, the model reads `outcome_unknown`.
  After a save failure, it reads the tool output with the not-saved note.
- A confined sandbox call keeps today's re-run on a save failure. An
  authorization re-run still runs, with `earlier_starts == 0`.
- Under `Enforce`, a pending unknown outcome gates the next call of the
  same tool, so a model re-call needs approval. An approval releases one
  call and never resolves the entry.
- A `tool_reconcile` answer on any generic signal ingress is refused and
  leaves the pending entry. Of the management API routes, only the
  `reconcile` answer routes lift an entry, and the payload names the actor
  in `answered_by`. Embedder engine calls can also lift one
  ([section 5.5](#55-unknown-outcome-and-reconcile)).
- No control op of a durable agent clears a pending entry.

The [hub acceptance criteria](DESIGN-2972.md#5-acceptance-criteria)
hold the shared rows, such as byte-identical histories for a run with no
opt-in.

## 9. Tests

The phase 1 rows that name `Enforce` also gate this phase. They land here,
because phase 2 first allows `Enforce`. The
[phase 1 tests](DESIGN-2972-1-shadow.md#9-tests) hold them.
The phase 1 row marked `1, 2`, a pre-patch history with an approved call and
a durable fan-out, also gates this phase.

**As built (#3030).** Each phase 1 row that names `Enforce` now runs under
the `Enforce` test hook of #3021. Each run replays strictly.

- Row 1: `table_layer::enforce_run` in `agent_reversibility.rs`. Each call
  of the turn parks. The app `by_name` Allow of `email` does not lower the
  table Ask, and an app Deny stays a Deny.
- Row 3 and phase 1 criterion 8.1: `units` in `agent_reversibility.rs`.
  With each cell waived, the first email commits unit 1. The post is the
  second pivot of unit 1, so it parks with the boundary text first. The
  second email then parks with the boundary text of unit 2. This is the
  `Shadow` analog of two asks and three units. The same module runs rows 4
  and 6 under `Enforce`.
- Row 8: `unclassified` in `agent_reversibility.rs`. A model-turn
  activity that drops the reversibility input stands in for an old worker.
- Row 11, the parking half: `op_units` in `agent_reversibility.rs`.
- Row 12: `fan_out.rs`. Each child sends an email, so the second child
  email is the second pivot.
- Row 13: `durable_peers.rs`. The workflow runs a durable Ask itself, so
  no waiver lowers its table cell. Its notice therefore holds the table
  reason, after the boundary text when it is a second pivot. Under
  `Enforce` a receiver refusal still counts in `receiver_refusals`.
- Row 15 and phase 1 criterion 8.3: `draws.rs`, module `speculative`. The
  trusted read is `load_skill`. The probe with a microVM sandbox runs at
  the activity, under the `sandbox` feature.

One `Enforce` path was wrong. The table reason wrote "a internal call" and
"a external call". `table_decision` now takes the article of the scope.
Only an `Enforce` turn records that text, and no released ceiling allows
`Enforce`.

| File | Case | Phase |
|---|---|---|
| `crates/autumn-harvest-agent/tests/agent_reversibility.rs` | An opted-in run under a ceiling of `Off` records the `agent_reversibility` marker and no phase 2 or phase 3 marker. | 2 |
| `crates/autumn-harvest-agent/tests/agent_reversibility.rs` | A `Write` tool that sleeps past `tool_timeout` gives `Unknown{Timeout}`. A clone of `ctx.cancel` fires inside the grace. A confined sandbox gives `NoEffect` and keeps the head. | 2 |
| same | An app tool with `uses_workspace()` that declares `Clean` meets an `Unknown` outcome. Its role is P. | 2 |
| same | With `tool_timeout` 9m and a 10m deadline, execute ends at `deadline - SAVE_RESERVE`, and a slow save ends inside `start_to_close`. | 2 |
| same | Under `Enforce`, a timeout on `send_x` gates the next `send_x` with other arguments. It parks with a notice in attended and unattended runs. A probe refuses it at once. | 2 |
| same | A reconcile returns `Landed`, `NotLanded` and `Unknowable` in turn. The model sees one result per call id. Only `Unknowable` leaves an entry. A `ReconcileAnswer` clears it. An unreadable payload keeps it. | 2 |
| same | A reconcile that fails until `schedule_to_close` ends unresolved and does not fail the run. | 2 |
| same | Five unknown outcomes of one tool, then four answers: the gate stays. Only an operator `ClearAll` lifts it. | 2 |
| same | A person's `NotLanded` lifts the entry. The next call of that tool still asks once. The model never reads `NoEffect` for that call. | 2 |
| `crates/autumn-harvest-agent/src/reversibility/` unit tests | A compile-time assertion holds that `Classified` and `UndoToken` are `Send`, `Sync` and `Unpin` (#3011). | 2 |
| same | `ReconcileRequest` refuses an unknown field, such as a `capture`, so the reconcile stays unresolved (#3011). | 2 |
| `crates/autumn-harvest-plugin/tests/reserved_signal_namespaces.rs` | A forged `tool_reconcile` `Landed` on the generic signal route and on the by-id signal route each gets `403`. The pending entry stays, and the next call still asks. | 2 |
| same | The same `Landed` through the `reconcile` answer route lifts the entry. The recorded payload carries `answered_by` from the actor, also when the caller sent another value. | 2 |
| same | The `reconcile` answer route refuses an undecodable `ReconcileAnswer` with `400`. No signal goes in, and the entry stays. It refuses a `tool_approval:` name with `400`. | 2 |
| same | A role that names only the `approval` routes gets `403` on the `reconcile` routes. | 2 |
| `crates/autumn-harvest-plugin/tests/sqlite_plugin.rs` | The SQLite `reconcile` answer route lifts an entry. A forged `tool_reconcile` on the SQLite signal route gets `403`. | 2 |
| `crates/autumn-harvest-agent/tests/agent_reversibility.rs` | A durable agent with a pending entry gets `ClearTranscript`, `ResetMemory` and `ResetWorkspace` in turn. The entry and the `overflowed` flag stay, and the next call still asks. | 2 |
| same | `ErrorKind::Refused` from a compiled-in `Write` tool gives `NoEffect` and no entry. `ErrorKind::Tool` gives `Unknown`. An interrupted shared call is P. | 2 |
| same | A pre-patch history with a timeout outcome replays with no reconcile and no gate. An `Enforce` history with an entry replays to the same gate decisions. `AgentState.unresolved` crosses continue-as-new. | 2 |
| `crates/autumn-harvest-agent/tests/agent_workspace.rs` | A save failure after a non-confined tool succeeded: the tool runs once, the outcome is `Effect` with the note, the head stays. A confined sandbox still runs up to three times. | 2 |
| same | A store failure on open re-runs the call, and the body runs once in total. | 2 |
| `crates/autumn-harvest-agent/tests/crash_resume.rs` | A `Write` tool that is not idempotent, aborted mid-call, does not run again, and the model reads `outcome_unknown`. An idempotent tool runs again with `attempt == 2`. An app `ReadOnly` tool is not a trusted read, so it does not run again either. | 2 |
| `crates/autumn-harvest-agent/tests/tool_authorization.rs` | A tool asks, the user connects, and the call runs again with `earlier_starts == 0`: `AwaitingAuthorization`, then `Effect`, never `Unknown`, at most `MAX + 1` runs. | 2 |
| `crates/autumn-harvest-agent/tests/agent_reversibility_postgres.rs` (new) | Quarantine at threshold 1, then a redrive: `agent_tool_call` sees `earlier_starts >= 1` and does not run the tool. | 2 |
| `crates/autumn-harvest-conformance` scenario | `earlier_starts` is 0 on a first claim and at least 1 after a reclaim, on both backends. It is 0 after `release_unstarted_claim` on Postgres. | 2 |
| `crates/autumn-harvest-sqlite/src/schema.rs` tests | `migrate` adds `reclaims` to an old table and is a no-op on a fresh one. | 2 |

## 10. Gate and what it ships

- Ships: `ErrorKind::Refused`, with the built-in validation errors moved to
  it.
- Ships: `OutcomeKind`, `UnknownOutcome` and the paths P1 to P4.
- Ships: `earlier_starts`, the SQLite column and its Ledger profiles, and
  `rerun_in_doubt`.
- Ships: `ToolContext.attempt` and `ToolContext.approval`.
- Ships: `reconcile`, `agent_tool_reconcile`, the pending gate, its signal
  and its search attribute.
- Ships: `Reconciled`, `ReconcileRequest`, and the opaque `Classified` and
  `UndoToken` (#3011).
- Ships: the `reconcile` answer routes on both backends, with the
  `ReconcileAnswer` decode. The `tool_reconcile` name builder joins the
  prefix test of the
  [hub section 1.6](DESIGN-2972.md#16-reserved-signal-namespaces).
- Depends on: the reserved-namespace fix of the hub. If it has not landed,
  this phase ships it.
- Allows: `Enforce`, once outcome kinds exist. Classes with a basis other
  than `HarnessVerified` stay clamped to `Irreversible` until phase 3.
- Gate: V11 to V16, the phase 2 rows of [section 9](#9-tests), the
  [phase 1 rows that name `Enforce`](DESIGN-2972-1-shadow.md#9-tests),
  and the conformance scenario. The
  [hub reserved-namespace tests](DESIGN-2972.md#16-reserved-signal-namespaces)
  also gate it.
- Risk retired: Harvest itself no longer repeats or loses a write on the
  four paths, in every mode. Under `Enforce`, a model re-call of the same
  tool also needs approval.

**Gate walk (#3031).** The gate closed with each item green. The phase 2
rows ran with the `Enforce` ceiling of the builder, not a test hook.

| Gate item | Where it lives |
|---|---|
| V11 to V16 | `formal/verus/src/agent_reversibility.rs`; `cargo xtask check verus-proofs` and `verus_proofs_coverage` |
| Phase 2 rows of [section 9](#9-tests), agent crate | `agent_reversibility.rs` modules `mode_read`, `tool_timeout`, `tool_timeout_run`, `outcome_kinds`, `reconcile`, `pending_gate`, `pending_state`, `interrupted_calls`, `tool_call_recheck` and `enforce_ceiling`; `agent_workspace.rs`, `crash_resume.rs`, `tool_authorization.rs` and `agent_reversibility_postgres.rs`; the lib tests of `reversibility::reconcile`, `timeout_tests` and `reconcile_tests` |
| Phase 2 rows, plugin | `reserved_signal_namespaces` (`answers.rs`), `custom_roles.rs`, `sqlite_plugin/reserved_parity.rs` and `sqlite_plugin_agent.rs` |
| Phase 1 rows that name `Enforce` | [As built (#3030)](#9-tests): `agent_reversibility.rs`, `fan_out.rs`, `durable_peers.rs` and `draws.rs`. The row 11 heartbeat test now replays each run strictly. |
| The conformance scenario | `earlier_starts_counts_a_reclaim` on both backends, `activity_earlier_starts_db_tests` on Postgres, and the `schema.rs` migrate tests |
| [Hub section 1.6](DESIGN-2972.md#16-reserved-signal-namespaces) tests | `reserved_signal_namespaces`, `custom_roles.rs`, `connector_integration.rs`, `ui_integration.rs`, `sqlite_plugin.rs`, `audit_tests.rs`, the CLI `agent_answer` tests, the `signal-send-sites` xtask tests and the `approval.rs` prefix test |
| [Hub criterion 2](DESIGN-2972.md#5-acceptance-criteria), phase 2 share | No `WorkflowEvent` variant, no writer of `harvest_events`, no Postgres migration and no change to `CLAUDE.md` since phase 1. SQLite adds one column, `harvest_tasks.reclaims`. |
| [Hub audits](DESIGN-2972.md#61-audits-every-phase-passes) | `comment-hygiene`, `ledger-profiles`, `diesel-table-width`, `root-files`, `corpus-link-check` and `signal-send-sites` |

Two rows hold a part at the unit level only. Under `Enforce` the speculative
rule refuses each app call of a probe first. So the pending gate refusal of
a probe is tested on `pending::pending_decision`. A declared `Clean` class
clamps to `Irreversible`, so the P role of an interrupted shared call shows
in the lib tests `an_interrupted_shared_call_commits_the_unit` of
`workflow.rs` and `an_interrupted_call_lands_by_its_kind` of `landing.rs`.

The SQLite Ledger profiles that change are those of the claim `SELECT` and
the two reclaim statements, in `docs/ledger/autumn-harvest-sqlite/queue.toml`.

Phase 2 also passes the
[audits of the hub phased plan](DESIGN-2972.md#61-audits-every-phase-passes).
`Enforce` stays opt-in per task or profile. An operator turns it on only
from shadow data ([hub phase index](DESIGN-2972.md#62-phase-index)).

## 11. Open questions

The hub keeps the numbers of the open questions. This record owns questions
1 to 7.

**1.** Which built-in or reference app tools get a real reconcile beyond
re-execute-if-idempotent, and which can fence? Fences ship in the
[phase 3 record][p3].

**2.** The reconcile deadline is the fixed `schedule_to_close`. A per-tool
window needs the per-call activity-option override to cover
`schedule_to_close`. That is not verified.

**3.** The pending gate keys on the tool name, so `send_email_v2` is not
gated after `send_email`. A per-target key needs the target binding of
phase 3, in the [phase 3 record][p3].

**4.** A durable peer that times out has no outcome kind. The caller has no
unknown state for the peer's effects.

**5.** Should an agent run refuse a `ForkEffects::Live` fork while
`Tree.unresolved` is not empty, or for tools that are not `Clean`?

**6.** No notice goes out when the workflow makes an entry. Shadow data
decides whether the design needs a `ReconcileNotice` through `Delivery`.
Phase 0 ships `RevCounters.pending_gates` and `unknown`. #3028 fills them
under `Shadow` and emits `harvest.agent.reversibility.unknown_outcomes`
(#2982). The shadow set does not cross ops, so `Shadow` does not count
the gate that an entry of an earlier op would add under `Enforce`.

**7.** The value of `SAVE_RESERVE`. The plan proposes 60 s and checks it
against the save latency of the workspace store test.

[hub]: DESIGN-2972.md
[p3]: DESIGN-2972-3-compensation.md
