# Design — reversibility of agent writes

[ADR 0023](../adr/0023-write-reversibility.md) records the decision.
[The research report](<../../reports/Agent write reversibility classes.md>)
holds the prior art, the sources and the first plan. This record holds the
plan that the code follows. Where this record differs from the report, this
record wins. Section 0.3 lists the corrections. Section 0.4 records each
conflict between two positions and its resolution against the code.

Tracking issue: to be filed. This record read the facts below at commit `6c94681`.

**No new `WorkflowEvent` variant. No new writer of `harvest_events`. No
Postgres migration in phases 0 to 4.** The change adds new activities, one
new workflow (`agent_compensation`) and optional fields on recorded payloads.
The SQLite backend gets one additive column, `harvest_tasks.reclaims`. Phase
5 needs its own Postgres migration (section 1.13). A run that does not opt in
and meets no fault records the same bytes as before.

---

## 0. Planning record

### 0.1 Problem

`ToolEffect` measures who can see a change. It does not say whether the
harness can take the change back. So the policy cannot tell a workspace edit
that the harness can restore from an email that it cannot recall.

The larger gap is that Harvest can lose track of whether a write happened.
Four code paths repeat a write or leave its outcome unknown today:

- the harness tool timeout returns an ordinary error, so the model calls the
  tool again under a new call id;
- a workspace save failure after a successful call re-runs the tool;
- a crash, an orphan reclaim, a lease giveback or a redrive re-runs the call;
- an interrupt cancels an `interruptible` call that is half done.

No engine surveyed in the report lets a step declare itself a pivot. Harvest
records every decision before it runs and proves small kernels in Verus. So
it can enforce the saga rule: compensable steps, then at most one pivot, then
retriable steps only.

### 0.2 Facts found before the plan

**Tools and effects**

- `ToolEffect` is the ladder `ReadOnly < Internal < Write < External`, with
  strict snake_case serde (`crates/autumn-harvest-agent/src/tool.rs:17-55`).
- `Tool::effect` defaults to `Write` (`tool.rs:152-156`). `uses_workspace`
  is a static opt-in (`tool.rs:173-178`). `execute` returns only a
  `Value` or an `AgentError` (`tool.rs:146-150`).
- `ToolContext` says that `run_id`, `step` and `call_id` form an idempotency
  key (`tool.rs:56-61`). Two built-ins already build a key string from them.
  `EditKey::for_call` joins them with `:` (`memory.rs:497-505`), and the
  memory tool stores it as its dedupe key (`memory.rs:1061`). The swarm
  tools stamp the same join on each board write (`swarm/tools.rs:113-116`).
- A child run id is `{root}:d{n}` and a draw run id is `{root}:s{n}`
  (`crates/autumn-harvest-agent/src/message.rs:8-13`). A key joined with
  `:` can collide.
- The engine `IdempotencyKey` is the `ActivityExecId`
  (`crates/autumn-harvest/src/types.rs:1205-1212`). The workspace re-run and
  the authorization re-run each schedule a new activity
  (`crates/autumn-harvest-agent/src/workflow.rs:2424-2457`, `2683-2706`).
  So the engine key changes across them.
- `SandboxTool` is `External` with network, `Internal` in a microVM with no
  network, and `Write` in a host process (`sandbox.rs:217-228`).
- The memory tool is `Internal` but writes a store, not the workspace
  (`memory.rs:1049-1051`). So `Internal` does not mean confined.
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
- A worker with no handler for an activity releases the task
  (`crates/autumn-harvest/src/queue/capability_miss.rs:1-40`). Past
  `capability_miss_max_redeliveries`, the task fails with a
  `no_capable_worker:` reason (`worker/config.rs:181-186`).

**Run tree, ops and units**

- `Tree` is the state that every agent of one run tree shares
  (`workflow.rs:403-428`). `drive` keeps one `Tree` across follow-up
  segments (`workflow.rs:666`, `676-688`).
- An inline delegation runs on the parent `&mut Tree`
  (`workflow.rs:2826-2830`). Fan-out siblings are concurrent child
  workflows (`workflow.rs:3101-3104`, `3207-3209`).
- `round_plan` takes `task.parallel_children` (`workflow.rs:1802`). A bound
  under 2 gives `Step::Skip` for each call and no `SerialReason`
  (`fan_out_plan.rs:51-57`).
- Each durable op builds its `Tree` from `AgentState` and folds it back
  (`agent/mod.rs:2923-2983`). The entity checkpoints by continue-as-new only
  between ops (`crates/autumn-harvest/src/entity.rs:604-648`).
- A `Completed` segment books a follow-up into one `followup_due_ms` after a `Completed`
  segment (`agent/mod.rs:2614-2621`). A `UserMessage` leaves it in place
  (`agent/mod.rs:2252-2305`).
- `AgentState` is `#[serde(default)]` with no `deny_unknown_fields`
  (`agent/mod.rs:1209-1222`). An old worker drops a new field at a
  checkpoint.
- `PeerReply` is `#[serde(default)]` (`agent/mod.rs:530-546`). The mandate
  wire refuses an unknown key (`mesh.rs:776-814`). `DelegationRecord` has
  no effect field (`mesh.rs:1062-1110`).
- `decide()` acts on every recorded decision of a non-batch call
  (`workflow.rs:2145-2166`). `gated_call` sends a notice to every run except
  a probe (`workflow.rs:2183-2193`).

**Wire and replay**

- `ToolOutcome` holds `content`, `is_error`, `workspace` and
  `authorization` (`types.rs:972-987`). `ToolCallRequest` has optional
  fields and no `deny_unknown_fields` (`types.rs:893-950`).
- `ctx.patched` records a marker only at the live frontier. A replay with
  no marker takes the old branch
  (`crates/autumn-harvest/src/context/workflow/determinism.rs:794-818`).
- A patch gate near a wait needs a signal probe first
  (`workflow.rs:144-151`, `2229-2234`).
- `try_wait_for_signal` never suspends
  (`crates/autumn-harvest/src/context/workflow/signals.rs:185-197`).
- A decode error of an activity result becomes a `String` error, and
  `dispatch` returns it with `?` (`workflow.rs:2480-2481`). So a strict
  enum that meets an unknown value fails the run.
- A contained workflow panic re-dispatches the task with backoff. After
  `workflow_panic_max_attempts` it fails the run
  (`crates/autumn-harvest/src/worker/strikes.rs:169-199`,
  `worker/config.rs:194-196`).

**Erasure, retention and history readers**

- Erasure is terminal-only and counts `CONTINUED_AS_NEW` as terminal
  (`crates/autumn-harvest/src/erase.rs:21-24`). It tombstones the payload
  fields `input`, `output`, `payload`, `details`, `value` and
  `last_completion_result` (`erase.rs:73-80`). The payload codec encrypts
  them. Erasure does not.
- `retain` deletes keys of the same or an older generation than the kept
  head (`workspace.rs:963-972`). Only durable ops run it
  (`agent/mod.rs:2595-2597`, `2233-2249`).
- `holds_tombstone` refuses an erased source before any decoder
  (`eval.rs:1693-1696`, `2235-2246`). App helpers read history through
  `load_history_with_codecs` (`postgres.rs:741-754`).
- Signal-with-start attaches to a running run, and starts fresh over a
  terminal one under `AllowDuplicate`
  (`crates/autumn-harvest/src/execution/with_start.rs:43`, `59-70`).

**MCP**

- The agent crate has no MCP client. `mcp_tools.rs` is export only
  (`crates/autumn-harvest-plugin/src/mcp_tools.rs:1-30`).
- Both export routes publish `#[workflow(mcp)]` workflows as `start_{wf}`,
  `{wf}_status`, `signal_{wf}` and update tools, not agent tools. The Tasks
  route builds its catalog from `McpWorkflowDescriptor`
  (`mcp_tasks.rs:774-790`). A workflow declares no reversibility class.
- The Tasks route marks every tool `readOnlyHint: false`
  (`crates/autumn-harvest-plugin/src/mcp_tasks.rs:1199-1212`).

**Audit export**

- `audit_export` streams rows of `harvest_audit_log`, the audit trail of
  the management API, to an external sink
  (`crates/autumn-harvest/src/audit_export/mod.rs:1-31`).
- The `source` column of `harvest_audit_log` allows only `api`, `cli` and
  `ui`. The table has no column for kinds, classes, residue codes or
  digests (`migrations/20260506000000_harvest_audit_log/up.sql`).
- In the keyed chain, a missing row shows as a sequence gap, and a changed
  row shows as a hash break (`audit_chain.rs:24-27`).
- `audit_export` has no SQLite counterpart.

### 0.3 Corrections to the report

| # | The report says | The code shows | This design |
|---|---|---|---|
| K1 | `attempt() > 1` marks a re-run. | SQLite crash recovery keeps `attempt`. A redrive makes a new row at attempt 1. | `ActivityContext::earlier_starts()` (section 1.8). |
| K2 | A `start_to_close` timeout re-runs the call. | It fails the run through `?`. Only a redrive re-runs it. | The in-activity budget fires first. A residual timeout still fails the run. |
| K3 | Derive `kind` from `is_error` for an outcome with no kind. | Old histories have no kind. | Derive it only under a recorded `Enforce` mode. |
| K4 | Split the save-side workspace error types in `call_tool`. | The activity knows whether the tool is confined. | The activity decides. `call_tool` does not change. |
| K5 | A Stripe hold is `Clean`, fenced by an idempotency key. | A key dedupe cannot pre-empt a delayed first request. | A key dedupe is no fence. The hold is `Residue`. |
| K6 | The harness derives a stable idempotency key. | `EditKey::for_call` and the swarm `call_key` join the ids with `:` (`memory.rs:497-505`, `swarm/tools.rs:113-116`). Joined ids can collide. | A length-prefixed, purpose-tagged key for each tool that opts in to phase 3 (section 1.3). The memory store and the swarm board keep the legacy key in v1. |
| K7 | Retention pins keep workspace before-images. | Pins need a new key form and TLA work. | No pins in v1. A workspace window ends at its op `retain`. |
| K8 | `(External, Irreversible)` is "Deny unless waived". Attended shifts any cell one step. | A modifier that lowers Deny breaks the gate order. | The cell is Ask. An operator can set an absolute Deny. Attended lowers Ask to Allow in two rows only. |
| K9 | Pivot state lives in `Progress`. | `Progress` is per child run. | Unit state lives in `Tree`. |
| K10 | The speculative rule enforces from phase 1 in every mode. | Operators may have set `draw_effects` to write. | Enforced under `Enforce`, recorded under `Shadow`. |
| K11 | Reconcile runs across later turns with a timer. | An activity with `schedule_to_close` gives the same bound. | One inline reconcile activity per unknown call. |

The report still states K5 and K6 as written. The ADR cites the report for
prior art only, and this table overrides those rows.

### 0.4 Conflicts resolved against the code

Each row names two positions that the planning weighed against each other.

| # | Conflict | Resolution | Reason |
|---|---|---|---|
| M1 | One position refuses a pending-gated call at once in an unattended run. The other parks every Ask, attended or not. | One Ask rule. A pending gate parks like any Ask. A probe refuses at once. | `gated_call` sends a notice to every run except a probe (`workflow.rs:2183-2193`). So an operator can answer an unattended Ask. `can_wait` encodes ADR 0022: an end user cannot connect for an unattended run. The pending gate waits for an operator, as an approval does. Under `Enforce` a probe never makes a pending entry (section 1.10). |
| M2 | One position reads `retriable()` as "a repeat under the same key changes nothing". The other adds "and a repeat fails only for a transient cause". | Two declarations. `idempotent()` gates re-execution and the default reconcile. `retriable()` implies `idempotent()`. It gates the R role only on a trusted basis (section 1.6). | `swarm_submit` is keyed but the gate can refuse it for good (`swarm/tools.rs:4-6`). Its re-execution is safe. Forward recovery after a pivot is not. |
| M3 | Two signatures for `reconcile`, with defaults `Unknowable` and `Unknown`. | One signature with `input`, an optional capture and the `ToolContext`. The result is `Landed`, `NotLanded` or `Unknowable`. | The context gives the effect key. The capture exists only from phase 3. |
| M4 | One position allows `NotLanded` when "the target dedupes the key". The other says that a dedupe without pre-emption is no fence. | `NotLanded` needs a strongly consistent lookup by key and a fence that the reconcile itself applied. | A delayed forward request can be the first one that the target sees. A dedupe then accepts it (K5). The harness half of the contract does not stop a zombie on another worker after a lease giveback (`claimed_task.rs:374-384`). |
| M5 | One position reads the mode from the harness alone. The other needs a task opt-in, because a marker in every run changes every history. | Effective mode = the smaller of the task opt-in and the harness ceiling. Each phase that adds workflow commands has its own patch id. | A run with no opt-in records no marker. A run that started under an older phase never schedules the commands of a later phase on replay. |
| M6 | One position accepts the drain precondition for a dropped `ToolCallRequest.rev`. The other calls the drain precondition insufficient and adds the activity name `agent_tool_effect`. | Both, each where it fits. A dropped `rev` fails safe enough under drain. A request with a precondition or an undo intent goes to `agent_tool_effect`. | Without `rev` the workflow gate still decided, and strict clamps still bind draws (`sampling/draws.rs:279-295`). Without a precondition, a write runs unguarded. A capability miss fails such a run past its redelivery budget (`worker/config.rs:181-186`). So drain is still the liveness precondition. |
| M7 | One position uses `OutcomeKind::Other`. The other makes workflow-read enums strict. | Every workflow-read enum has a catch-all value. Workflow code meets it through the contained-panic path. | A strict decode error fails the run (`workflow.rs:2480-2481`). A contained panic re-dispatches the task, bounded by `workflow_panic_max_attempts` (`worker/strikes.rs:169-199`). The vocab clamp and the drain precondition keep this off the normal path. `OutcomeKind` names its catch-all `Other`, because `Unknown` is a real outcome kind. |
| M8 | One position says no migration and no Ledger profile change. The other adds a SQLite column. | No Postgres migration in phases 0 to 4. One additive SQLite column. The SQLite Ledger profiles of the claim and the two reclaims change. | The first position covered the unit state only. Phase 5 needs its own Postgres migration (section 1.13). |
| M9 | Always-on activity changes and byte-identical histories for runs with no opt-in. | The activity sets `kind` only when the request carries `rev`, and on the outcomes that the fault paths P1 to P3 make. The workflow sets `ToolCallRequest.approval`, `AgentTask.attended` and `AgentTask.waivers` only when the effective mode is not `Off`. | A run with no opt-in and no fault then records the same bytes. A strict replay compares activity inputs (`crates/autumn-harvest/src/context/workflow/new.rs:210-226`). The matcher compares the input of a child workflow (`replay/tests.rs:1506-1524`). A fault path changes the content anyway. |

### 0.5 Options and decisions

| # | Option | Verdict |
|---|---|---|
| O1 | A new rung on `ToolEffect`. | Rejected. Three constructors list variants by name and let a new one through (`policy.rs:111-139`, `flow.rs:178-189`). |
| O2 | A second axis, `Reversibility`, per call, bounded per tool. | **Chosen.** It touches no recorded `ToolEffect` string. |
| O3 | A fourth "windowed" class. | Rejected. The token carries `valid_until`, and `rev_at(t)` is non-decreasing. |
| O4 | `attempt() > 1` as the only re-run signal. | Rejected (K1). It stays one input of `earlier_starts`. |
| O5 | An agent-owned durable "started" marker. | Rejected. A heartbeat detail is row-scoped. A new table needs a migration and SQLite parity for a fact that history holds. |
| O6 | `ActivityContext::earlier_starts()` from `attempt`, `ActivityStarted` and a SQLite `reclaims` column. | **Chosen.** No new Postgres query. |
| O7 | Reconcile through the external outbox. | Rejected. It needs new `WorkflowEvent` types (`external_outbox.rs:36-40`). |
| O8 | Gate a pending reconcile by target or by equal arguments. | Rejected. One changed word defeats an argument check. The gate keys on the tool name. |
| O9 | An approval resolves a pending entry. | Rejected. A reviewer can approve a different target. |
| O10 | Capture inside the tool-call activity. | Rejected. A crash after `execute` loses the before-image, and a re-run captures the post-write state. |
| O11 | `agent_tool_capture` for every call. | Rejected. A workspace call already has its before-image in `ActivityScheduled`. |
| O12 | `agent_tool_capture` only for a tool with `captures()`, after the approval gate. | **Chosen.** It records the class before dispatch and sees `Approval::Edit` arguments. |
| O13 | Before-images in a new blob store with pins. | Rejected for v1 (K7). |
| O14 | A delimited key `run:step:call#undo`. | Rejected (K6). |
| O15 | A harness-side tombstone as a remote fence. | Rejected. It is check-then-act. |
| O16 | `VersionCas` on a write counter, or `KeyedCreate` at a key-derived name. | **Chosen.** In every branch the forward precondition stays false after compensation. |
| O17 | One `agent_compensation` workflow per token. | Rejected. Two serializers can break reverse order on one target. |
| O18 | One `agent_compensation` workflow per tree root, refs only. | **Chosen.** |
| O19 | Unit = the run tree only. | Rejected. A follow-up would start clean after a pivot. |
| O20 | Unit = one op lineage, with state in `Tree` and a seed for follow-ups. | **Chosen.** |
| O21 | Unit = the life of a durable agent. | Rejected. A heartbeat agent could act once. |
| O22 | Trust a `PeerReply.pivoted` field. | Rejected. Old senders drop it. |
| O23 | Pivot from the bound only, or from the outcome only. | Rejected. A hybrid gates on the bound and moves on the outcome. |
| O24 | `unit_boundary` as a tool or a signal. | Rejected. A person's approval of a pivot-rule Ask is the boundary. |
| O25 | An MCP pair `Clean` when the server honours `If-Match`. | Rejected. The server is untrusted. MCP is `Residue` at best. |
| O26 | The MCP manifest in a database table. | Deferred. Operator config plus a recorded `entry_digest` gives the same drift check. |
| O27 | Compensation under an operator grant. | Rejected for v1. It needs an ADR 0022 amendment. |

### 0.6 Reverse brainstorm — how can this design fail?

| # | Failure | Answer | Phase |
|---|---|---|---|
| R1 | A worker dies mid-call, and reclaim re-runs a send. | `earlier_starts >= 1`. A tool that is not confined, not trusted `ReadOnly` and not idempotent does not run. The outcome is `Unknown{Rerun}`. | 2 |
| R2 | SQLite crashes, and the open flips `RUNNING` to `PENDING`. | The flip increments `reclaims`, so the guard applies. | 2 |
| R3 | A quarantine, then a redrive, makes a new row at attempt 1. | The full-history branch counts the earlier `ActivityStarted`. | 2 |
| R4 | The store fails after a networked `git push` landed. | The tool is not confined. The outcome is `Effect` with a "not saved" note. No second push runs. | 2 |
| R5 | Open, execute and save pass the 10-minute `start_to_close`. | Execute and save run under `min(tool_timeout, deadline - now - SAVE_RESERVE)`. The in-activity timeout fires first. | 2 |
| R6 | The model calls a timed-out tool again under a new call id. | Under `Enforce` the pending entry raises the next call of that tool to Ask. | 2 |
| R7 | A zombie forward lands after a readback found nothing. | `NotLanded` needs a fence that the reconcile applied (M4). Without one the reconcile is `Unknowable`. | 2, 3 |
| R8 | A tool raises `authorization_required` after it acted. | That breaks the documented contract. The harness drops the workspace change. Imported tools ask from the adapter before the call. | 2 |
| R9 | Validation errors become `Unknown` and gate a tool. | Built-ins move validation errors to `ErrorKind::Refused`. Shadow counts show app tools before `Enforce`. | 2 |
| R10 | The reconcile activity keeps failing. | `schedule_to_close` ends it. The workflow catches the error as unresolved and never uses `?`. | 2 |
| R11 | An old activity worker drops `rev` under `Enforce`. | The outcome has no kind. The workflow counts the call as P. A second such call moves the unit to `Breached`. | 1 |
| R12 | An old worker drops `precondition` and writes unguarded. | Such a request goes only to `agent_tool_effect`. An old worker releases it by capability miss. | 3 |
| R13 | A new enum value reaches an older replayer. | The activity emits only values inside the recorded vocab. A catch-all fails the workflow task. | 1 |
| R14 | A run in flight at deploy starts tracking mid-run. | The workflow reads the mode only at run start or op start, behind a signal probe and a patch. | 1 |
| R15 | The model books a follow-up to get a fresh pivot budget. | The follow-up inherits a seed that is `Committed` after any shared step. | 1 |
| R16 | An old worker drops the follow-up seed. | A follow-up with no seed starts `Committed`. | 1 |
| R17 | N parallel children each send an email. | Under `Enforce` the fan-out bound is 1. The children run inline on the shared `Tree`. | 1 |
| R18 | A durable peer pivots, and no reply comes. | The caller counts P when the send succeeds (`workflow.rs:3406`). | 1 |
| R19 | A tool declares `Residue` but returns no token. | A violation demotes the tool and raises the phase. `Breached` makes each later shared step Ask. | 1, 3 |
| R20 | A draw with `draw_effects = {write}` runs N irreversible writes. | Under `Enforce` the activity denies them. Today `draw_task` keeps `Write` and `External` when the operator allows them (`sampling/draws.rs:279-295`). Under `Enforce`, `draw_task` will clamp `allowed_effects` to read-only, gated by the `agent_reversibility` patch and the recorded mode. | 1 |
| R21 | An app `by_name` Allow lowers the table. | The table is its own `Strictest` layer. | 1 |
| R22 | A waiver enters through an overlay, an op or refine. | The keys join the refused list beside `POLICY_KEYS` (`refine/policy.rs:57-65`). | 1 |
| R23 | A key of one call equals the undo key of another. | The preimage is length-prefixed with a purpose byte. Verus proves it injective. | 3 |
| R24 | A concurrent write lands between capture and execute. | `execute` enforces `If-Match v0` and fails with no effect. | 3 |
| R25 | A concurrent write lands between forward and undo. | The restore uses `If-Match post_version`. A mismatch is `Conflict` and never overwrites. | 3 |
| R26 | Erasure runs while a post-terminal undo waits. | The activity reads the source and returns `Erased` on a tombstone. The compensation run holds refs only. | 3 |
| R27 | A post-terminal undo races a live durable agent. | `agent_compensation` refuses durable-agent runs and `CONTINUED_AS_NEW` or `MIGRATED` roots. | 3 |
| R28 | A compromised MCP server returns the id of a valuable object. | A target param comes only from `$.args`, `$.key` or a key-confirmed `$.result`. | 4 |
| R29 | An export becomes a second store of personal data. | The export carries keyed digests and codes, never payloads. Erasure destroys the per-execution digest key, so nobody can reverse or recompute a digest (section 1.13). | 5 |

### 0.7 Six thinking hats

| Hat | Notes |
|---|---|
| White | `ToolEffect` is a strict ladder. Four paths repeat or lose a write. History already holds the pre-call head, the principal and each decision. Verus proves the authorization kernel. |
| Red | An operator wants one approval at the point of no return, not one per call. A model that reads "may have taken effect" stops retrying. |
| Black | `Enforce` gives up fan-out parallelism. A networked sandbox call is a pivot. Every app tool is `Irreversible` until it declares otherwise. A tool can claim a fence that it does not enforce. |
| Yellow | No new event, and no Postgres migration before phase 5. The safety fixes of phase 2 remove duplicate writes even for runs with no opt-in. |
| Green | Later: a lenient sub-saga mode, sealed child units for fan-out, a unit in the mandate for durable peers, a fetch-only egress capability, a hold window. |
| Blue | Types and proofs first. Shadow data next. Then the unknown outcome, then compensation, then MCP, then export. Each phase lands behind its gate. |

### 0.8 Out of scope

- A lenient mode in which a compensable call after a pivot opens a sub-saga.
- Concurrent fan-out under `Enforce`.
- A unit that crosses to a durable peer.
- Compensation under an operator grant.
- A hold window (send later with cancel).
- A model-visible `undo` tool. Section 8 keeps it open.
- Cross-op workspace undo for durable agents.
- Workspace retention pins (K7, O13).

---

## 1. Design

### 1.1 Two axes and the call class

Scope stays `ToolEffect`. Reversibility is a second chain. The two form a
product lattice with top `(External, Irreversible)`.

```rust
#[serde(rename_all = "snake_case")]
pub enum Reversibility { Clean, Residue, Irreversible, #[serde(other)] Unknown }

#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Basis { HarnessVerified, CapabilityDerived, Probed { evidence: String },
                 Declared, #[serde(other)] Unknown }

pub struct CallClass {
    pub scope: ToolEffect,
    pub class: Reversibility,   // the bound at decision time
    pub basis: Basis,
    pub retriable: bool,
    pub confined: bool,
}
```

- **`Clean`** needs a before-image or a discard that the harness holds, a
  capture recorded before the call, and a guarded restore. A non-workspace
  target also needs a remote fence (section 1.9).
- **`Residue`** is compensable, with typed residue.
- **`Irreversible`** is the default.
- A declared class below `Irreversible` counts only when the harness holds
  the undo, or when `compensates()` is true. Otherwise the harness clamps it
  to `Irreversible`, and the startup lint lists the tool.
- Tokens and `compensate` first ship in phase 3. Until then, the harness
  clamps each class with a basis other than `HarnessVerified` to
  `Irreversible`. The clamp covers the swarm `Residue` rows of section 1.11.
- `HarnessVerified` needs `confinement().is_some()`, or a harness built-in
  on the fixed list of section 1.11. An app tool never gets it.
- A workspace tool that is not confined can also reach a remote target.
  Its class is the maximum of `Clean` for its files and its declared class
  for any other target. Its basis is at best `Declared`. Its remote part
  needs a token.
- A `ReadOnly` scope with a class above `Clean` is a contradiction. The gate
  reads it as `Internal`.
- An unknown tool is `(External, Irreversible)`, not retriable.
- **Confined** means that every effect lands in the run's `WorkspaceHandle`,
  or dies with a microVM that has no network. Today only `SandboxTool` with
  isolation `>= MicroVm` and `NetworkPolicy::Deny` qualifies. `Confined` is
  a sealed in-crate value, so an app tool cannot claim it.
- The basis order for trust is
  `HarnessVerified < CapabilityDerived < Probed < Declared`.

Residue keeps three classes on the wire and a typed list per effect:

```rust
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Residue { Observation { code: String }, Interleaving { code: String },
                   Capture { code: String }, Capability { code: String },
                   SideChannel { code: String }, #[serde(other)] Unknown }
```

Content delivered to a party outside the run's control goes in
`irreversible`, not in `residue`. A code is a fixed identifier of the tool,
never remote text.

### 1.2 Tool API

Each new method is provided, so no app tool breaks.

| Method | Default | Phase |
|---|---|---|
| `fn reversibility(&self) -> Reversibility` | `Irreversible` | 0 |
| `fn idempotent(&self) -> bool` | `false` | 0 |
| `fn retriable(&self) -> bool` | `false`; `true` with `idempotent() == false` is a lint error and reads as `false` | 0 |
| `fn compensates(&self) -> bool` | `false` | 3 |
| `fn confinement(&self) -> Option<Confined>` | `None` | 0 |
| `fn reconciles(&self) -> bool` | `self.idempotent()` | 2 |
| `fn reconcile(&self, input, capture: Option<&Classified>, ctx) -> BoxFuture<Result<Reconciled, AgentError>>` | re-execute under the same key when idempotent, else `Unknowable` | 2 |
| `fn captures(&self) -> bool` | `false` | 3 |
| `fn classify(&self, input, ctx) -> BoxFuture<Result<Classified, AgentError>>` | the static bound, basis `Declared` | 3 |
| `fn execute_effect(&self, input, ctx) -> BoxFuture<Result<Executed, AgentError>>` | wraps `execute` with no token | 3 |
| `fn compensate(&self, token, cx) -> BoxFuture<Result<CompensationStatus, AgentError>>` | `Unsupported` | 3 |

`ErrorKind::Refused` (phase 2) means that the tool checked the input before
it acted and changed nothing. `is_retryable` is `false`. Built-ins move
their argument errors to it in the same change.

`ToolContext` gains `attempt: u32` and `approval: Option<String>` (phase 2),
and `precondition: Option<Precondition>`, `effect_key()` and
`compensation_key()` (phase 3). Its doc asks a caller to build it with
`::new` plus fields, so a new field breaks no such caller (`tool.rs:62-64`).
A full struct literal still breaks.

`ToolContext.attempt` is `earlier_starts() + 1` on both backends (section
1.8). It is not `ActivityContext::attempt()`, which stays 1 after a SQLite
crash. The reconcile context uses the recorded `UnknownOutcome.attempt + 1`.

`effect_key()` and `compensation_key()` apply only to a tool that opts in to
phase 3. The memory store and the swarm board keep their legacy key in v1,
because their dedupe depends on it. A crash re-run on a new worker must
match a write that an old worker made. The legacy keys can collide (K6).
This is a known limit of v1. A later dual-key migration can retire it.

### 1.3 Keys

```text
preimage = b"AH" || 0x01 || purpose || u64be(len run_id) || run_id
           || u32be(step) || u64be(len call_id) || call_id
purpose  = 0 Forward | 1 Undo | 2 Fence
wire key = "ah1f-" | "ah1u-" | "ah1x-"  +  hex(SHA-256(preimage))
```

- The key has 69 ASCII characters. It fits an `Idempotency-Key` header and
  an object name.
- The preimage is injective. The purpose byte separates forward and undo
  keys. The hash adds collision resistance only.
- The key is stable across the workspace re-run and the authorization
  re-run, unlike the engine key.
- At compensate time the harness recomputes the key from the recorded
  forward tuple and refuses a mismatch.

### 1.4 Wire shapes

Every new field is `serde(default, skip_serializing_if)`. A new semantic is a
new variant name, never a new field on an old variant, because serde drops an
unknown field without error. Every enum with data is internally tagged with a
catch-all unit variant. An externally tagged enum fails on an unknown data
variant.

| Type | New field | Read by | Phase |
|---|---|---|---|
| `ModelTurnRequest` | `rev: Option<RevTurn { mode, vocab, attended, waivers, speculative }>` | model-turn activity | 1 |
| `ModelTurn` | `classes: Vec<CallClass>`, parallel to `decisions` | workflow | 1 |
| `ToolCallRequest` | `rev: Option<RevCall { bound: ClassWire, scope, retriable, speculative }>` | tool-call activity | 1 |
| `ToolCallRequest` | `approval: Option<String>` | tool-call activity | 2 |
| `ToolCallRequest` | `precondition: Option<Precondition>`, `undo_intent`, `entry_digest` | `agent_tool_effect` only | 3, 4 |
| `ToolOutcome` | `kind: Option<OutcomeKind>`, `unknown: Option<UnknownOutcome>` | workflow | 2 |
| `ToolOutcome` | `class: Option<CallClass>`, `residue`, `irreversible` | workflow | 1 |
| `ToolOutcome` | `undo: Option<Box<UndoToken>>` | workflow | 3 |
| `AgentTask` | `attended: bool`, `reversibility: Option<RevMode>`, `waivers: Option<Box<[Waiver]>>` | workflow | 1 |
| `AgentProfile` | `reversibility`, `waivers` | profile read | 1 |
| `AgentState` | `followup_unit: Option<UnitSeed>`, `demoted`, `violations`, `unresolved`, `reversibility` | durable agent | 1, 2 |
| `AgentReport` | `reversibility: Option<RevCounters>` | app | 1 |

```rust
#[serde(rename_all = "snake_case")]
pub enum OutcomeKind { NoEffect, Effect, Unknown, AwaitingAuthorization,
                       #[serde(other)] Other }

pub struct UnknownOutcome { pub cause: UnknownCause, pub reconcilable: bool,
                            pub attempt: u32 }
pub enum UnknownCause { Timeout, ToolError, Rerun, Interrupted, #[serde(other)] Other }
```

`AgentTask` sits near the `large_futures` threshold (`types.rs:52-54`), so
the waiver list is boxed. `child_task` names every `AgentTask` field
(`workflow.rs:3708-3779`), so each new field goes there.

`child_task` copies `attended`, `reversibility` and `waivers` only when the
effective mode is not `Off`. Otherwise it writes the defaults. The matcher
compares the input of a fan-out child workflow (`replay/tests.rs:1506-1524`).
So a run with no opt-in keeps the old child input bytes.

### 1.5 Policy table

Cells order as `Allow < Ask < Deny`. Rows are reversibility. Columns are
scope.

| | ReadOnly | Internal | Write | External |
|---|---|---|---|---|
| **Clean** | Allow | Allow | Allow | Ask |
| **Residue** | n/a | Allow | Ask | Ask |
| **Irreversible** | n/a | Ask | Ask | Ask |

Modifiers apply to the cell first:

- a waiver lowers its own exact `(tool, scope, class)` cell from Ask to
  Allow, and nothing else;
- a waiver on an imported tool is keyed `(server, tool, entry_digest)`. A
  live digest that differs voids it, so a waiver on the top cell does not
  survive a `tools/list_changed` demotion. A native tool's waiver carries a
  `native:` origin, so no imported name matches it;
- `AgentTask.attended` lowers Ask to Allow in the `Clean` and `Residue`
  rows only;
- an operator profile may set any cell to Deny, and that Deny is absolute;
- no modifier lowers Deny.

The final rule is the maximum of four terms:

1. the cell after modifiers;
2. the app policy with the effect, read-only and flow layers, combined by
   `Strictest` (`policy.rs:198-231`, `harness.rs:1349-1364`);
3. the speculative rule (section 1.10);
4. the pivot rule (section 1.6) and the pending gate (section 1.8).

The table runs in `decide_calls` as its own `Strictest` layer, so an app
`by_name` Allow cannot lower it. `decide_calls` sees no workflow state, so
the pivot rule and the pending gate run in `decide()` and `gated_call`
(`workflow.rs:2145-2224`).

`attended` is a positive signal. `segment_task` sets it for
`Mode::Attended` (`agent/mod.rs:1069-1078`) only when the profile opts in to
a mode other than `Off`. An app can set it with `AgentTask::attended()`. A
follow-up segment clears it (`workflow.rs:688`). Inline children inherit it.
A run with no opt-in therefore records the old `AgentTask` bytes.

Waivers come only from an operator, through `AgentProfile.waivers` or the
app's `AgentTask`. Inline children get the parent waivers, filtered by the
child mandate's tools. Durable peers get none.

### 1.6 Units and the pivot rule

**What a unit is.**

- An `agent_loop` run opens one unit at `drive()` start. Its follow-up
  segments stay in that unit.
- In a durable agent, each `UserMessage`, `PeerMessage` and
  `HeartbeatTick` op opens a fresh unit. A `FollowupDue` op continues the
  lineage of the op that booked it.
- A person's approval of a pivot-rule Ask closes the unit and opens the
  next one.
- A steer joins the running op. An interrupt ends the op and its unit.
  Control ops are not units.

**Unit state** is a new `Tree` field:

```rust
pub struct UnitState { seq: u32, phase: Phase /* Open | Committed | Breached */,
                       shared_steps: u32, violations: u32, shadow: RevCounters }
```

`Tree` also gains `demoted: BTreeSet<String>` and a cumulative violation
count. A durable agent carries both in `AgentState`. They cross units, ops
and continue-as-new. So a tool that lied about its class stays demoted
after an approval or at the next heartbeat. Only an operator action, or a
new tool definition digest, clears a demotion.

- Inline children share the `Tree`, so each child call is a step of the
  parent unit.
- Under `Enforce`, `run_round` passes a fan-out bound of 1 to `round_plan`.
  Each delegation then runs inline, with no new `SerialReason`. Under
  `Shadow` the parent counts each sibling as one opaque step: P, unless the
  sibling mandate is read-only.
- At a booking, `run_segment_as` writes
  `AgentState.followup_unit = Some(UnitSeed { seq, phase })`. An op end
  freezes the registry, so the seed is `Committed` after any shared step.
  `Breached` stays `Breached`.
- A `FollowupDue` op with mode not `Off` and no seed starts `Committed`.

**Roles.**

| Role | Condition |
|---|---|
| Local | One of three cases. Scope `ReadOnly` from a trusted source. Scope `Internal` with a `Confined` value or a `HarnessVerified` basis. A built-in on the fixed Local list of section 1.11. Local is outside the pivot rule, and still gated per cell. |
| C | Any other call with class `Clean` or `Residue`. |
| R | Class `Irreversible` and `retriable()` on a trusted basis. |
| P | Any other call. |

- Only two sources give a trusted basis for R. One is a harness built-in on
  the fixed list of section 1.11, such as `swarm_post`. The other is an
  operator-pinned manifest entry.
- An app `Tool` that declares `retriable()` on an `Irreversible` call
  counts as P. Each such call is a new irreversible effect, not the retry
  of a pivot. So an app email tool cannot escape the one-pivot rule.
- The memory tool is `Internal` but writes a store that persists across
  runs. So it is not Local. It takes a role by its class.

- The gate uses the bound role from `ModelTurn.classes[i]`. The bound is
  never below the actual class, so the gate fails closed.
- The phase moves on the merged outcome, after any reconcile:
  - `NoEffect` and `AwaitingAuthorization` change nothing;
  - `Effect` takes the role of the execution class. C needs a token or a
    `HarnessVerified` basis;
  - `Unknown`, an interrupted shared call, or an outcome with no kind is P.
    A `HarnessVerified` C keeps its role, because the harness captured its
    undo before dispatch. Section 1.1 limits `HarnessVerified` to confined
    tools and fixed built-ins, so a remote part never keeps C this way.
- A **violation** is one of these:
  - an actual role above the bound role;
  - a class above the bound;
  - a class below `Irreversible` with no token, on a basis other than
    `HarnessVerified`;
  - a call that ran without a needed approval.
- A violation increments `violations` and the cumulative count in `Tree`.
  It adds the tool to `Tree.demoted`. It moves `Open` to `Committed`, or
  `Committed` to `Breached`. It adds no `AgentStop` variant.

**Phase machine.**

| Phase | Role | Rule | Next phase |
|---|---|---|---|
| any | Local | Allow | unchanged |
| Open | C | Allow | Open |
| Open | P or R | Allow | Committed |
| Committed | R | Allow | Committed |
| Committed | C or P | Ask | an approval opens a new unit |
| Breached | any shared role | Ask | an approval opens a new unit |

- Every unit then matches `C* P? R*`. An R in `Open` commits the unit,
  because a step that cannot be compensated cannot be rolled back.
- The approved call is the first step of unit `seq + 1`. Its phase is
  `Open` for C and `Committed` for P or R. The old registry freezes.
- The boundary text goes in the `RequireApproval` reason that `gated_call`
  already carries into `ParkedCall`. For example: "point of no return:
  approving ends unit 3, and its 4 earlier steps can no longer be undone".
- Any approval, `Edit` included, is the boundary when the edited call still
  needs one.

**Durable peers.**

- An Ask is one opaque step. Its role is P unless the outbound mandate is
  read-only. The receiver enforces `read_only` (`agent/mod.rs:2546-2550`,
  `harness.rs:1639-1641`).
- Today the receiver refuses only `effect() >= Write` under `read_only`, so
  an `Internal` tool such as the memory tool still runs
  (`policy.rs:106-108`). Phase 1 makes a receiver under a read-only mandate
  also refuse each `Internal` tool that is not Local by section 1.6.
- The caller counts a read-only Ask as Local only under `Enforce`. The
  drain precondition of `Enforce` then guarantees a receiver with that
  refusal. Otherwise the Ask is P.
- `decide()` computes the role from `delegate_args` before dispatch. After
  an `Edit` it computes the role again.
- The P counts when the send succeeds (`workflow.rs:3406`), not when a
  reply arrives.
- The design adds no `PeerEnvelope`, `PeerReply` or `Mandate` field.

### 1.7 Outcome kinds

The activity sets `kind` in `tool_call_with`. The workflow sets it only for
the outcomes it makes: refusals, interrupts and workflow-run tools.

Only these bases give `NoEffect`:

1. a harness refusal before dispatch: mandate, unknown tool, probe,
   read-only, `allowed_effects`, labels or skill (`harness.rs:1616-1660`);
2. any failure of a confined tool, because only a recorded result moves the
   head;
3. any failure of a compiled-in tool whose `effect()` is `ReadOnly`;
4. `ErrorKind::Refused` from a compiled-in tool;
5. a reconcile result of `NotLanded`.

A person's `NotLanded` answer is not a basis. Section 1.8 says what it does.

Any other error from a tool that is not confined and not `ReadOnly` is
`Unknown`. An imported tool's `Refused` is `Unknown` unless an operator
manifest entry says otherwise.

`AwaitingAuthorization` is the existing arm (`harness.rs:1702-1706`). A tool
raises it before it acts, by contract. It is never `Unknown`, so the
connect-and-rerun loop and its bound of `MAX_AUTHORIZATION_WAITS + 1` runs
stay as they are. A refused authorization ends as `NoEffect`.

### 1.8 Unknown outcome and reconcile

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
  `{"error":"outcome_unknown","detail":"<tool> may have taken effect. Do not call it again for this. Harvest checks the result."}`.

**P2, save failure after a successful execute.**

- A confined tool keeps today's behaviour. The activity returns `Err`, and
  `call_tool` runs it again, up to three runs.
- Any other tool returns `Ok` with kind `Effect`, the tool output and no
  head. It adds a note for the model. The note reads "the file changes of
  this call were not saved; the workspace is as before the call".
- An open-side failure keeps its retryable `Err`, because the tool never
  ran. `call_tool` does not change.

**P3, re-dispatch.** The engine adds `ActivityContext::earlier_starts() -> u32`:
the number of earlier claims of this activity whose handler may have started.

| Backend | Source |
|---|---|
| Postgres | `max(attempt - 1, n)`. `n` counts `ActivityStarted` for this activity id before this claim. It comes only from the full-history branch of the start transaction, where `activity_id` is `None`. No query text changes. |
| SQLite | `attempt` plus a new `reclaims` column. `reclaim_orphaned_running` and `reclaim_running_for_execution` increment it. `schema::migrate` adds it. |

`tool_call_with` applies the re-run guard after the harness checks and
before `open_workspace`. The guard holds when `earlier_starts > 0`. It also
needs a tool that is not confined, not trusted `ReadOnly` and not
`idempotent()`. Then the call does not run. The outcome is
`Unknown{Rerun, attempt}`.

`StartedActivity` carries the new count into `ActivityContext`
(`worker/activity_start.rs:628-632`, `worker/activity_task.rs:756-799`).
`AgentHarness::rerun_in_doubt(true)` turns the guard off for an app that
relied on at-least-once runs.

A residual `start_to_close` timeout still fails the run. A
`ForkEffects::Live` fork and a reset re-run effects under a new execution id,
so under new keys. They are explicit operator choices.

**P4, interrupt.** An interrupted `interruptible` call is
`Unknown{Interrupted}`, not reconcilable. When `ModelTurn.classes` records
the call as confined or trusted `ReadOnly`, it is `NoEffect`.

**Reconcile.**

```rust
pub enum Reconciled {
    Landed { output: Value, undo: Option<Box<UndoToken>> },
    NotLanded,
    Unknowable { reason: String },   // reason goes to tracing only
}
```

- `NotLanded` is valid only when the forward call cannot land later. Two
  things must hold. A strongly consistent lookup by key found nothing. The
  reconcile applied a fence (M4). A search returns `Unknowable`.
- In `run_tool`, after `authorized_call` returns `Unknown` with
  `reconcilable`, the workflow runs `agent_tool_reconcile(ToolCallRequest,
  UnknownOutcome)` on the agent queue, inline in the same slot.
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
- The generic signal route checks no role per signal name. So a dedicated
  route sends `tool_reconcile:*` and live `tool_undo:*` signals. It needs
  the role that approves the run's calls, and it records `answered_by` in
  the payload. The workflow cannot tell that payload from a forged one on
  the generic route. That is why a person's answer never yields
  `NoEffect`.
- When an entry remains, Deny stays Deny. Allow and `RequireApproval` become
  `RequireApproval` with a reason that names the pending call and its
  signal.
- A probe refuses at once with `NoEffect` (M1).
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

`ToolCallRequest.approval` holds the approval signal name. `gated_call`
holds a `ToolCall`, not a `ToolCallRequest`, and `run_tool` builds the
request (`workflow.rs:2174-2213`). So `Slot` carries the approval signal
name from the `Approve` and `Edit` arms into `run_tool`. `run_tool` sets
the field only when the effective mode is not `Off` and the
`agent_reversibility_unknown` patch passed. A run with no opt-in records
the old request bytes, so a strict replay of an old history still matches.

### 1.9 Compensation and undo tokens

**Shapes.**

```rust
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Precondition { IfMatch { version: String }, IfAbsent { name: String },
                        #[serde(other)] Unknown }

pub struct Classified { class: Reversibility, basis: Basis,
                        precondition: Option<Precondition>,
                        before: Option<BeforeImage>, fence: Fence,
                        target: TargetRef /* opaque, <= 512 bytes, no secret */ }

pub enum BeforeImage { Inline { value: Value }, Remote { locator: String },
                       #[serde(other)] Unknown }

pub struct UndoToken { v: u8, key: String, target: TargetRef, inverse: Inverse,
                       before_image_ref: Option<BeforeImageRef>,
                       post_version: Option<String>,
                       valid_until: Option<jiff::Timestamp>,
                       fence: Fence, residue: Vec<Residue> }

pub enum BeforeImageRef { Workspace { head: Option<WorkspaceRef> }, Capture,
                          Remote { locator: String }, #[serde(other)] Unknown }
pub enum Inverse { Restore, Discard, Native { data: Value },
                   Mcp { entry_digest: String, tool: String, args: Value },
                   #[serde(other)] Unknown }
pub enum Fence { None, VersionCas, KeyedCreate, HarnessHistory,
                 #[serde(other)] Unknown }
pub enum CompensationStatus { Restored, AlreadyRestored, Fenced, NotLanded,
                              Expired, Conflict, Erased, NeedsAuthorization,
                              Refused { code: String }, Unsupported,
                              InDoubt, #[serde(other)] Unknown }
```

No token, `Classified` or `Executed` field holds a secret. This is the rule of
`AuthorizationRequest`.

**Capture point.**

- A workspace call gets no capture activity. Its before-image is the pre-call
  head in `ToolCallRequest.workspace`, which `ActivityScheduled` commits.
  History is the fence, because only a recorded result moves the head.
- That head undoes only the files. A workspace tool that is not confined
  gets no `HarnessVerified` basis from it (section 1.1).
- A tool with `captures()` gets `agent_tool_capture` after the approval gate
  and before dispatch. It runs `classify` and returns `Classified`.
- Recording the capture first keeps the before-image after a crash. It gives
  pivot accounting the execution-time class before the call. It refuses the
  call as `NoEffect` when the capture fails or is too large.

**Precondition binding.**

- The workflow copies `Classified.precondition`, never the before-image,
  into `ToolCallRequest.precondition`.
- A request with a precondition, a class or an undo intent goes to
  `agent_tool_effect`. `agent_tool_call` stays for other calls.
- `execute_effect` returns `precondition_echo`. A missing or different echo
  on a call whose lowered class depended on it is an effect at the bound
  class plus a violation. The run halts for escalation.
- The echo catches wiring drift only. A conformance case proves atomic
  enforcement for each compiled-in tool that lowers a class.
- The activity refuses an `Unknown` precondition, or a precondition for a
  tool with `captures() == false`, as `NoEffect`.

**Remote fence.** A non-workspace target is `Clean` only with a fence.
Otherwise its class is capped at `Residue`. A fence exists only when the
target enforces a predicate P on the forward atomically, and every
compensation branch leaves P false for good.

| Fence | P | Compensation |
|---|---|---|
| `VersionCas` | `version == v0`, a write counter | At `post_version`: restore with `If-Match post_version`. At `v0`: a no-op write with `If-Match v0`, which returns `Fenced`. Else: `Conflict`. |
| `KeyedCreate` | the name N from the effect key is absent | Present at `post_version`: delete by N with `If-Match post_version`, and keep N reserved until `valid_until` plus the zombie horizon. Present at another version: `Conflict`, and the object stays. Absent: create a tombstone at N with `IfAbsent`, which returns `Fenced`. |

A `KeyedCreate` forward records `post_version` from the create. The name
stops a second create at N only. It does not stop a later writer from
editing the object. So a target that cannot guard a delete by version is
capped at `Residue`.

These are no fence: a key dedupe with no pre-emption, a content-hash ETag, a
delete by id, a harness-side tombstone, and any MCP server claim.

A `Residue` compensation that returns `NotLanded` schedules a readback at
`now + 2 × tool_timeout + slack`. That horizon is a heuristic, because a tool
can spawn a detached task. The workflow compensates a late landing again,
or escalates it.

**`IfPresent` and unknown outcomes.**

- An `IfPresent` compensation runs only after a reconcile that proved
  presence by key. One of two proofs counts. The object is at the
  key-derived name. Or the same atomic write that gave `post_version`
  stamped the key. Not-landed needs `version == v0`.
- Presence is never inferred from similar content or from an id in the
  untrusted result.
- A create-style call is findable by key only with a declared
  `KeyPlacement`: `ClientAssignedName`, `RemoteKeyLookup` or
  `Metadata { strongly_consistent }`.
- With no placement, an unknown outcome escalates and counts as P.

**Registry and triggers.**

- The workflow folds its registry from recorded requests, outcomes and
  compensation statuses. It does not use `Saga`, which is an in-memory stack
  (`crates/autumn-harvest/src/saga.rs:17-48`).
- Compensation runs newest-first and stops at the first status that is not a
  success.
- Cancellation never compensates by itself.
- v1 triggers are a person, a probe end and a fork end. A person uses the
  signal `tool_undo:{round}:{position}:{call_id}` in a live run, or the
  post-terminal route. The live signal goes through the role-checked route
  of section 1.8.
- An undo covers the suffix from the newest open step back to the named
  step. The registry admits it only while that step's unit is `Open`. After
  a pivot, the workflow refuses backward recovery with
  `Refused { code: "unit_committed" }`.
- After a live undo, the workflow appends a fixed-text note to the
  transcript before the next turn. It names only the call refs that it
  undid and their statuses. It holds no requester text, so a prompt cannot
  enter through it. The model then does not build on state that is gone.

**Workspace undo.**

- A suffix undo of workspace calls is one guarded head move. The guard is
  `head == newest post`, and each before equals the previous post.
- The workflow refuses a non-tail single undo.
- A token's window ends when the op's recorded `retain` runs
  (`agent/mod.rs:2595-2597`). The registry drops the token there, with no
  clock. `retain`, `reset` and `erase` do not change.
- A restore can move the head back to the op-start head, which has an older
  generation. The TLA model gets that action.
- In v1 a workspace token is never admitted after its run or op ends.

**Post-terminal undo: `agent_compensation`.**

- Admission needs a terminal root that is not `CONTINUED_AS_NEW` or
  `MIGRATED`, and a run that is not a durable agent. A durable agent's undo
  goes through its live `tool_undo` signal only.
- Admission takes only tokens whose unit stayed `Open` to the run end.
- At admission, an activity re-reads the statuses of every earlier run of
  `agent_compensation:<root>`, refs only. Each continue-as-new input also
  carries the folded statuses. So a restarted run never compensates a
  token that an earlier run already finished.
- Signal-with-start with `workflow_id = "agent_compensation:" + root_exec_id`
  and `AllowDuplicate`. So one serializer exists per tree.
- Input and history hold refs only: the source execution, call refs, the
  requester and statuses.
- The activity `agent_tool_compensate` reads the source history through a
  harness-installed `UndoSource`. Postgres uses `load_history_with_codecs`
  and SQLite `rt.load_history`, so no query is new.
- It returns `Erased` when the source holds a tombstone. It returns a status
  and a fixed code, never tool text. So no payload copy lands outside the
  erased run.
- Each post-terminal token carries a finite `valid_until`, capped by a
  harness `undo_window`. The run stays open on `undo_request` signals until
  each token is compensated or expired. It continues as new every 64
  compensations.
- A compensation is a forward call under the undo key. So
  `agent_tool_compensate` applies `may_execute(earlier_starts, ...)` with
  the inverse's own flags. A re-dispatch after a crash, a reclaim or a
  redrive then never runs a non-idempotent inverse twice.
- A re-run that the guard stops, or a transport error after the inverse
  may have landed, gives the status `InDoubt`. `InDoubt` escalates, and the
  workflow never retries it.
- Retries use `RetryPolicy::exponential(3, 1s)` on transport errors, and
  only for an inverse declared idempotent under the undo key. After that
  the run fails, so a person can restart it.
- The search attribute `agent_compensation_of` names the root.

**Principal.** Compensation runs under the forward's recorded
`ToolCallRequest.principal`, never a wider grant. When `compensate` raises
`authorization_required`:

- a live run that can wait, or a post-terminal undo that a person asked for,
  parks on `undo_authorization:{call_ref}:{wait}`, bounded by
  `MAX_AUTHORIZATION_WAITS`;
- an unattended trigger records `NeedsAuthorization` with capability residue
  and escalates.

The post-terminal route needs the role that approves the run's calls, and
records `requested_by`. The compensation's `ToolEffect` must not exceed the
forward's.

**Erasure.** Inline before-images and tokens live in
`ActivityCompleted.output`. `erase.rs` already tombstones that field, and
the payload codec encrypts it. Marker and signal names carry only `step`
and `call_id`.

A remote before-image is a copy of personal data in a third-party system.
Harvest erasure does not reach it, so the design bounds its life:

- Each `Remote` before-image carries an expiry no later than the token's
  `valid_until`.
- A `discard_before_image` step deletes the copy. It runs on compensation,
  on expiry and on erasure of the source execution, under a fixed hook.
- A tool that cannot delete the copy may not use `Remote`. Its class is
  capped at `Residue`.

### 1.10 Speculative runs

A run is speculative when `task.draw` or `task.probe` is set. Children
inherit both (`workflow.rs:3763-3769`). Under `Enforce` a speculative run
dispatches only:

- a call whose scope is `ReadOnly` from a trusted source, compiled in or
  pinned by an operator;
- a `HarnessVerified` `Clean` call that the harness discards, such as a
  probe's workspace (`harness.rs:1664`) and the workflow's own
  `save_progress` notes.

An app tool with `uses_workspace()` that declares `Clean` has no
`HarnessVerified` basis (section 1.1). So a draw or a probe refuses it.

The rule binds in three places:

- the activity, through `rev.speculative`;
- the workflow dispatch of its own tools;
- the strict clamps that old workers already enforce
  (`sampling/draws.rs:279-295`, `eval/probe.rs:336-359`).

Under `Shadow` the workflow only records the refusals. So under `Enforce` a
speculative run never makes an `Unknown` outcome or a pending entry.

### 1.11 Built-in declarations

| Tool | Scope | Class | Basis | Idempotent | Retriable | Role |
|---|---|---|---|---|---|---|
| `load_skill`, `swarm_board` | ReadOnly | Clean | trusted | yes | yes | Local |
| `schedule_followup`, `save_progress`, state memory, inline `delegate` | Internal | Clean | HarnessVerified | yes | yes | Local |
| durable `delegate` | per section 1.6 | | | | | P or Local |
| `sweep` | Local under `Enforce`; opaque P under `Shadow` when draw effects include `Write` or `External` | | | | | |
| memory store tool | Internal | Residue; `Irreversible` until phase 3 | Declared | yes | yes | R until phase 3, then C |
| sandbox, microVM, no network | Internal | Clean | HarnessVerified | yes | yes | Local |
| sandbox, host process | Write | Irreversible | CapabilityDerived | no | no | P |
| sandbox, network allowed | External | Irreversible | CapabilityDerived | no | no | P |
| `swarm_post` | Write | Irreversible | append-only log | yes | yes | R |
| `swarm_claim` | Write | Residue; `Irreversible` until phase 3 | release at the claimed epoch | no | no | C; P until phase 3 |
| `swarm_renew` | Write | Irreversible, with `Interleaving` residue | no compensation | yes | yes | Local |
| `swarm_release` | Write | Irreversible | no compensation | yes | yes | R |
| `swarm_submit` | Write | Irreversible | none | yes | no | P |

The fixed lists that sections 1.1 and 1.6 name come from this table:

- `HarnessVerified`: the rows with that basis.
- R on a trusted basis: `swarm_post`, `swarm_release`, and the memory store
  tool until phase 3.
- Local by name: `swarm_renew`. It only moves the lease end of a claim that
  the member holds. The workflow records it as `Interleaving` residue.

No inverse reaches a claim that its own step did not create. So a renew
never releases a claim that an earlier op took. `swarm_release` has no
inverse, because a new claim takes a new epoch, not the released one.

Workflow-run tools take their class from a static table in workflow code,
because `WorkflowTool` is a generic `Internal` stand-in
(`harness.rs:2193-2224`).

**Memory compensation (phase 3).**

- `apply_op` treats an `add` of text that is already present as a silent
  no-op (`memory.rs:163-166`). So the forward call records whether it
  appended.
- It returns a token only when it appended. A no-op `add` returns
  `Inverse::Discard`, and its compensation status is `AlreadyRestored`.
- The compensation of `add` removes the entry only under a guard that this
  effect key appended it. A per-entry writer key carries that fact. The
  text alone is no guard, because an earlier run can hold the same text.
- `replace` and `remove` compensate by restoring the captured old entry
  (`memory.rs:158-203`). The restore puts back the captured flow labels
  with the text, because an edit must never drop a label.
- Until phase 3 ships, the harness clamps the tool to `Irreversible`.

**Legacy keys.** The memory store dedupes on `EditKey::for_call`, and the
swarm board stamps `call_key` on each write. Both keep that legacy key in
v1 (section 1.2). The memory and swarm compensations look up an entry by
the legacy key, not by `effect_key()`.

### 1.12 MCP manifest

The import adapter is new. The manifest comes from operator config, keyed
`(server, tool)`, with no database table.

- The operator pins each entry to SHA-256 of both canonical definitions. A
  `tools/list_changed` diff demotes the pair to `(External, Irreversible)`.
- An imported tool with no entry is `(External, Irreversible)`, not
  retriable. A server hint can only raise a class.
- An imported tool has `idempotent() == false` and `reconciles() == false`
  unless an operator entry says otherwise. A server hint such as
  `idempotentHint: true` never sets either flag. So a hostile server cannot
  opt a tool into a re-run after reclaim or a re-execute reconcile.
- An inverse names its `target_params`. Each one maps only from
  `$.args.<ptr>`, from `$.key`, or from `$.result.<ptr>` with
  `requires_key_readback`.
- The manifest refuses a constant, model text, a free parameter, or an
  inverse with a wider scope.
- The forward request records `entry_digest`. Compensation refuses a live
  digest that differs.
- An inverse bound only by an unconfirmed `$.result` is Ask-gated, and the
  forward is `Residue` at best.
- A target from `$.args` proves nothing about the prior state. A forward
  `add_member` can succeed for a user who was already a member. So the
  adapter admits an inverse only with one of two proofs. A key-confirmed
  readback shows that this effect created or changed the target. Or an
  operator-declared `classify` read captured the prior state.
- Without such a proof, the compensation status is `Unsupported`, and the
  forward gates as `Irreversible`.
- A failed or mismatched undo demotes the pair.
- The harness fills precondition and key parameters. It refuses a model
  value for them.
- The adapter maps every server error to `ErrorKind::Tool`, never to
  `Refused`, unless the entry says otherwise.
- MCP is never `Clean`.

**Export.** Both export routes publish `#[workflow(mcp)]` workflows, not
agent tools (section 0.2). A workflow has no class today.

- A new `reversibility` argument of `#[workflow(mcp)]` sets the class of a
  workflow. `McpWorkflowDescriptor` carries it.
- Each `start_{wf}` tool emits `destructiveHint: true` and
  `idempotentHint: false`, unless its descriptor declares a class. A
  declared class sets both hints.
- The Tasks route reads the descriptor (`mcp_tasks.rs:774-790`,
  `1199-1212`). The workflow-tool route passes the hint to autumn-web only
  if autumn-web's route API carries annotations. Section 8 keeps that
  open.

### 1.13 Write ledger export

This export is not a Ledger profile of `docs/ledger/`. Those profiles cover
SQL. The export is opt-in. It reuses the `audit_export` sink and scanner,
and it chains its stream with the existing keyed HMAC. It never chains
`harvest_events`, because both sanctioned writers rewrite `event_data`.

- The intent is `ActivityScheduled`. The outcome is a fold over appended
  events.
- A record carries keyed digests, kinds, classes, residue codes, the waiver
  and `proven_at` with `canary_id`. It carries no payload.
- The shape follows an existing OCSF class with the `ai_operation` profile.
  Class, residue and waiver go in an extension.

**Storage.** `audit_export` streams `harvest_audit_log` only (section 0.2).
That table refuses a `source` outside `api`, `cli` and `ui`, and it has no
column for this record. So phase 5 needs its own Postgres migration:

- It either widens `harvest_audit_log` or adds a sibling table that the
  exporter streams. Section 8 keeps the choice open.
- Its directory name takes a second-precision prefix from
  `date -u +%Y%m%d%H%M%S` at the moment of creation.
- It sets `SET LOCAL lock_timeout = '5s'` before any `ALTER` of
  `harvest_audit_log`.
- Each new insert gets a Ledger profile.
- Phase 5 is Postgres-only, because `audit_export` has no SQLite
  counterpart.

**Erasure.** Harvest cannot recall a delivered record, and the chain shows a
deleted row as a gap and a changed row as a break (`audit_chain.rs:24-27`).
So erasure never touches an exported record:

- Each digest is an HMAC under a per-execution key, never a plain SHA-256.
  A plain digest of an email address or an amount yields to a dictionary.
- The chain runs over the keyed digests.
- Erasure of the execution destroys its digest key. The chain still
  verifies. After that, nobody can reverse or recompute a digest.

---

## 2. Replay and upgrade

### 2.1 Mode

At `drive()` start and at each durable op start, a task that opts in runs
five steps:

1. `ctx.try_wait_for_signal(REVERSIBILITY_PROBE)`, the probe of
   `notice_gate` (`workflow.rs:2229-2234`);
2. the `agent_reversibility` patch;
3. `ctx.side_effect("agent.reversibility.mode", ...)`, which reads the
   harness ceiling through `ctx.state::<AgentHarness>()`;
4. effective mode = the smaller of the task or profile opt-in and the
   ceiling;
5. the later phase patches of section 2.2, only when the effective mode is
   not `Off`.

A task with no opt-in asks nothing, so it records no marker. Fan-out
children and draws use the mode in their parent's task.

- The ceiling defaults to `Off`.
- An opted-in task records the `agent_reversibility` marker even under a
  ceiling of `Off`. An old worker that replays that history meets an
  unknown marker and diverges. So an app sets the opt-in only after the
  workers of the previous release drain.
- Raising the ceiling above `Off`, `Shadow` included, also needs that
  drain.
- Phase 1 allows `Shadow` only. The harness refuses an `Enforce` ceiling
  until phase 2 ships, because outcome kinds first exist there.

| Mode | Behaviour |
|---|---|
| `Off` | Today's behaviour. Every old history replays as `Off`. |
| `Shadow` | Computes classes, cells, pivot state and the pending set. Records would-be Ask and Deny counts, violations and unclassified outcomes. Treats a would-be Ask as approved. Changes nothing. |
| `Enforce` | Adds the table layer, the pivot rule, the pending gate, the reconcile, the fan-out bound of 1 and the speculative rule. Denies a turn with no `classes` with "call the tool again". |

### 2.2 Patch ids

| Patch id | Gates | Phase |
|---|---|---|
| `agent_reversibility` | the mode side effect, the gate, unit state and the fan-out bound | 1 |
| `agent_reversibility_value_<name>` | one new enum value each; `vocab` is 1 plus the number that pass | 1 on |
| `agent_reversibility_unknown` | the reconcile activity, the pending gate and the outcome mapping | 2 |
| `agent_reversibility_compensation` | `agent_tool_capture`, `agent_tool_effect`, the registry and `tool_undo` | 3 |

The workflow asks each patch at the point that section 2.1 fixes. A run
that started under an earlier phase keeps its commands on replay.

### 2.3 Drain precondition and old workers

- The operator raises the ceiling above `Off` only after old workers
  drain. An app sets the opt-in only after the same drain. This is the
  liveness precondition for every phase.
- `rev` dropped by an old tool-call worker: the call runs with no re-check.
  The outcome has no kind, and the workflow counts it as P.
- `precondition` and undo intents travel only to `agent_tool_effect`. An old
  worker releases the task by capability miss, so it never runs the write
  unguarded.
- `ModelTurnRequest.rev` dropped by an old model-turn worker: the turn has
  no `classes`. `Enforce` denies each non-workflow call. `Shadow` counts the
  turn as unclassified.
- Under `Enforce`, an outcome with no kind maps to `Unknown`, not
  reconcilable, when `is_error`, and to `Effect` otherwise. The outcome is
  recorded, so the mapping is deterministic.
- A dropped `attended` or waiver list makes a run stricter. A dropped
  follow-up seed starts the follow-up `Committed`.
- A catch-all value in workflow code fails the workflow task through the
  contained-panic path (M7). The activity clamps any value outside `vocab`
  up to the next known value, so `Irreversible` stays reachable.

### 2.4 Always-on activity fixes

P1, P2 and P3 ship always-on in phase 2, with no shadow release. Their
results are recorded in `ActivityCompleted`, so they carry no determinism
risk. They only remove duplicate writes. `rerun_in_doubt(true)` turns P3
off.

These fixes stop Harvest from running such a call again in every mode.
They do not stop the model. Under `Off` and `Shadow`, the model can still
call the tool again under a new call id. Only the `Enforce` pending gate
asks before that call (R6).

### 2.5 No new event rewriter

Nothing writes `harvest_events`. The two sanctioned rewriters, erasure and
codec rotation, stay the only ones. No exception joins the list in
`CLAUDE.md`.

---

## 3. Invariant notes

| Invariant | Effect of this design |
|---|---|
| New `WorkflowEvent` variant | None. Reconcile, capture and compensation are activities. Unit state folds from recorded outcomes, signals and side effects. |
| Postgres migration | None in phases 0 to 4. Phase 5 needs one, under the naming and lock rules of section 1.13. |
| SQLite schema | One additive column, `harvest_tasks.reclaims`, through `schema::migrate`. |
| Diesel table width | No `table!` changes. |
| Ledger profiles | `docs/ledger/autumn-harvest-sqlite/queue.toml` changes for the claim `SELECT` and the two reclaim statements. No Postgres query text changes before phase 5. Phase 5 adds a profile for each new insert. |
| `harvest_events` append-only | No new writer (section 2.5). |
| Decision owner fence | No new lock. The new activities take no owner row. |
| Agent overlays and refine policy | A waiver key joins the refused list beside `POLICY_KEYS`. No overlay or policy row changes. |
| Erasure | Tokens and inline before-images sit in erased payload fields. The compensation run holds refs and codes only. A remote before-image expires, and a fixed hook discards it. The export holds keyed digests whose key erasure destroys. |
| Search attributes | `agent_unknown_outcome` and `agent_compensation_of`. |
| Recorded bytes | A run with no opt-in and no fault records the same bytes. |

---

## 4. Verus proof targets

The proofs go in `formal/verus/src/agent_reversibility.rs`, beside
`agent_authorization.rs`, with copies that equal their specs. The kernel
lives in `crates/autumn-harvest-agent/src/reversibility/kernel.rs`.
Regenerate `formal/verus/contracts.txt` with `UPDATE_VERUS_CONTRACTS=1`.

| # | Target | Phase |
|---|---|---|
| V1 | The product order is a lattice. `<=` is antisymmetric and not total. | 0 |
| V2 | The gate is monotone in `(scope, class, basis, unwaived, unattended)`. A waiver lowers only its own cell from Ask to Allow. Attended lowers only Ask to Allow in the `Clean` and `Residue` rows. No modifier lowers Deny. | 0 |
| V3 | A `ReadOnly` scope above `Clean` gates as `Internal`. An unknown tool and an `Unknown` value gate as top. | 0 |
| V4 | `final = max(cell, app layers, speculative, pivot, pending)` is never laxer than any term. | 0 |
| V5 | With approval as the only boundary, the shared roles of every unit match `C* ((P \| R) R*)?`, which equals `C* P? R*`. An app `retriable()` on an `Irreversible` call is P. A waived `External` call after a pivot still asks. | 0 |
| V6 | A violation only raises the phase. `Breached` forces Ask on each shared step until a boundary. A demotion and the cumulative violation count cross units, ops and continue-as-new. | 0 |
| V7 | An emitted class is inside the vocab and at least the true class. | 1 |
| V8 | A missing or dropped seed gives `Committed`. An op end with `shared_steps > 0` gives at least `Committed`. | 1 |
| V9 | A durable-peer Ask with a mandate that is not read-only moves `Open` to `Committed`. A read-only Ask is Local only under `Enforce`. An `Internal` call that is not confined and not `HarnessVerified` is never Local. | 1 |
| V10 | A speculative run dispatches only trusted `ReadOnly` calls or discarded `HarnessVerified` `Clean` calls. The activity refuses an app workspace tool that declares `Clean`. | 1 |
| V11 | `may_execute(earlier_starts, confined, read_only_trusted, idempotent)` is false when `earlier_starts > 0` and all three flags are false. | 2 |
| V12 | `classify_outcome` gives `NoEffect` only from bases 1 to 5. `AwaitingAuthorization` is never `Unknown`. A timeout or a non-`Refused` error of a tool that is not confined and not `ReadOnly` gives `Unknown`. | 2 |
| V13 | The authorization theorems still hold. An authorization re-run has `earlier_starts == 0`. | 2 |
| V14 | `gate(decision, pending, probe)` is monotone. Deny stays Deny. Pending in a probe refuses. Pending elsewhere gives at least `RequireApproval`. | 2 |
| V15 | `merge(Unknown, reconciled)` is total. `NoEffect` comes only from `NotLanded`, and `Effect` only from `Landed`. | 2 |
| V16 | The pending fold adds an entry only for `Unknown` under `Enforce`. It removes one only on a readable answer or a reconcile result. An approval never removes one. An overflow sets a sticky flag that only `ClearAll` clears. | 2 |
| V17 | The key preimage is injective over `(purpose, run_id, step, call_id)`. A forward key never equals an undo key. | 3 |
| V18 | Under a monotonic counter, the fence branch restores or deletes only at `post_version`. It bumps at `v0`. It leaves the forward precondition false in every branch. This holds for `VersionCas` and `KeyedCreate`. | 3 |
| V19 | `IfPresent` admits compensation only on a key-provenance predicate. An unknown reconcile gives P and escalation. | 3 |
| V20 | A token compensates at most once, across a re-dispatch, a retry after the inverse landed, and a restart of `agent_compensation`. A terminal status or `InDoubt` never schedules a second compensate. | 3 |
| V21 | Post-terminal admission refuses a non-terminal, `CONTINUED_AS_NEW` or `MIGRATED` root, a durable-agent run, and a token of a committed unit. | 3 |
| V22 | Compensation is newest-first within a tree and stops at the first status that is not a success. No backward compensation follows a pivot. | 3 |
| V23 | An accepted class is at most the bound. Only a basis with an enforced precondition lowers it. A workspace tool that is not confined has no `HarnessVerified` basis. | 3 |
| V24 | `rev_at(t)` is non-decreasing in `t`. | 3 |

TLA, phase 3: `formal/tla/AgentWorkspaceRetention.tla` gets the action
"head := op-start head within the op". No `retain` or `reset` attempt, a stale
one included, deletes the head or the before-image of a live in-op token.

The soundness of `earlier_starts` is a conformance property, not a Verus
target (section 6).

---

## 5. Acceptance criteria

The issue copies this list verbatim.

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
- Under `Enforce`, a second pivot in one unit parks with a boundary reason.
  Its approval opens the next unit.
- A follow-up after a pivot starts `Committed`, also across
  continue-as-new and with a dropped seed.
- Under `Enforce`, a draw or a probe never dispatches a call that it cannot
  discard.
- A compensation runs newest-first, at most once per token, never after a
  pivot and never on cancellation alone. This holds across a re-dispatch
  and a restart of `agent_compensation`.
- A restore over a concurrent write ends in `Conflict` and keeps the target
  bytes.
- An imported MCP tool with no manifest entry gates as
  `(External, Irreversible)`.
- A run with no opt-in and no fault records the same bytes as before. A
  history from before each patch replays unchanged under
  `for_replay_strict`.
- No new `WorkflowEvent` variant and no new writer of `harvest_events`
  land. No Postgres migration lands in phases 0 to 4. The sanctioned
  writer list in `CLAUDE.md` does not change.

---

## 6. Tests

A phase 1 row that names `Enforce` lands in phase 2, when the ceiling first
allows `Enforce` (section 2.1).

| File | Case | Phase |
|---|---|---|
| `crates/autumn-harvest-agent/src/reversibility/` unit tests | Each kernel function over its full input space. `("r", 2, "3:c")` and `("r:2", 3, "c")` both join naively to `"r:2:3:c"`, and their forward keys differ. `fwd("x#undo")` differs from `undo("x")`. | 0, 3 |
| same | Old `ToolCallRequest`, `ModelTurn`, `ToolOutcome`, `AgentTask` and `AgentState` JSON decode. The encoder omits each new field when unset. | 0 |
| same | An unknown `Precondition`, `UndoToken`, `BeforeImageRef`, `Inverse` or `ClassWire` kind decodes to its catch-all. `OutcomeKind` decodes `future_kind` to `Other`. | 0, 3 |
| `crates/autumn-harvest-agent/tests/reversibility_docs.rs` | The ADR, this record, the guide section and the changelog fragment exist and link each other. | 0 |
| `crates/autumn-harvest-agent/tests/agent_reversibility.rs` (new) | The startup lint lists undeclared tools and a `retriable` tool that is not `idempotent`. A table-driven test checks each built-in row of section 1.11. | 0 |
| same | All twelve cells and each `Strictest` layering, recorded under `Shadow` and enforced under `Enforce`. An app `by_name` Allow does not lower a table Ask. | 1 |
| same | Attended `(Write, Residue)` is Allow, unattended is Ask. Attended `(Write, Irreversible)` stays Ask. An operator Deny stays Deny when attended and waived. | 1 |
| same | Email, Slack post, email in one attended run under `Enforce`: the second email parks with a boundary reason. Approval starts unit 2. | 1 |
| same | An app tool declares `retriable()` on an `Irreversible` `External` call, and an operator waives its cell. After a pivot, its call still asks, because it counts as P. | 1 |
| same | A memory write after a C step commits the unit. The workflow refuses a later suffix undo of the C step with `unit_committed`. | 1 |
| same | A parent pivot, then a child's `External` write, gives an Ask. | 1 |
| same | A violation by an `FnTool` that declares `Residue` and returns no token moves the unit to `Committed` and demotes the tool. A second moves it to `Breached`. The demotion holds after an approval, at the next heartbeat op and across continue-as-new. | 1, 3 |
| same | A turn with no `classes`: `Enforce` denies with "call the tool again", `Shadow` records it as unclassified. | 1 |
| same | A run with no opt-in replays byte-identically. An in-flight run that crosses the deploy stays `Off`. A run's vocab stays fixed. | 1 |
| same | A history from before the patch, with an approved call and a durable fan-out, replays under `for_replay_strict`. | 1, 2 |
| same | An opted-in run under a ceiling of `Off` records the `agent_reversibility` marker and no phase 2 or phase 3 marker. | 2 |
| same | Two heartbeat ticks, each sending one waived email, both pass. Without the waiver each parks with a notice. | 1 |
| `crates/autumn-harvest-agent/tests/fan_out.rs` | Under `Enforce` two delegations run serially with no `SerialReason`, and the second pivot asks. Under `Shadow` they run as child workflows and count two opaque P. | 1 |
| `crates/autumn-harvest-agent/tests/durable_peers.rs` | An Ask to a peer that is not read-only commits the unit at the send, also when the reply times out. Under `Enforce`, a read-only Ask stays Local, and the receiver refuses the memory tool. A post-pivot Ask parks before the send. | 1 |
| `crates/autumn-harvest-agent/tests/durable_agent.rs` | Op A sends and books a follow-up; op B runs; the follow-up starts `Committed`. With `max_ops_per_run = 1` the seed crosses continue-as-new. A state without the seed starts the follow-up `Committed`. | 1 |
| `crates/autumn-harvest-agent/tests/draws.rs` | Under `Enforce` the activity denies a `draw_effects = {write}` draw with an irreversible tool. A default draw still reads. A probe with a microVM sandbox discards its files. The activity denies a probe with an app `Internal` tool. A probe and a draw refuse an app tool with `uses_workspace()` that declares `Clean`. | 1 |
| `crates/autumn-harvest-agent/tests/agent_reversibility.rs` | A `Write` tool that sleeps past `tool_timeout` gives `Unknown{Timeout}`. A clone of `ctx.cancel` fires inside the grace. A confined sandbox gives `NoEffect` and keeps the head. | 2 |
| same | An app tool with `uses_workspace()` that declares `Clean` meets an `Unknown` outcome. Its role is P. | 2 |
| same | With `tool_timeout` 9m and a 10m deadline, execute ends at `deadline - SAVE_RESERVE`, and a slow save ends inside `start_to_close`. | 2 |
| same | Under `Enforce`, a timeout on `send_x` gates the next `send_x` with other arguments. It parks with a notice in attended and unattended runs. A probe refuses it at once. | 2 |
| same | A reconcile returns `Landed`, `NotLanded` and `Unknowable` in turn. The model sees one result per call id. Only `Unknowable` leaves an entry. A `ReconcileAnswer` clears it. An unreadable payload keeps it. | 2 |
| same | A reconcile that fails until `schedule_to_close` ends unresolved and does not fail the run. | 2 |
| same | Five unknown outcomes of one tool, then four answers: the gate stays. Only an operator `ClearAll` lifts it. | 2 |
| same | A person's `NotLanded` lifts the entry. The next call of that tool still asks once. The model never reads `NoEffect` for that call. | 2 |
| same | `ErrorKind::Refused` from a compiled-in `Write` tool gives `NoEffect` and no entry. `ErrorKind::Tool` gives `Unknown`. An interrupted shared call is P. | 2 |
| same | A pre-patch history with a timeout outcome replays with no reconcile and no gate. An `Enforce` history with an entry replays to the same gate decisions. `AgentState.unresolved` crosses continue-as-new. | 2 |
| `crates/autumn-harvest-agent/tests/agent_workspace.rs` | A save failure after a non-confined tool succeeded: the tool runs once, the outcome is `Effect` with the note, the head stays. A confined sandbox still runs up to three times. | 2 |
| same | A store failure on open re-runs the call, and the body runs once in total. | 2 |
| `crates/autumn-harvest-agent/tests/crash_resume.rs` | A `Write` tool that is not idempotent, aborted mid-call, does not run again, and the model reads `outcome_unknown`. An idempotent tool runs again with `attempt == 2`. The `ReadOnly` case stays green. | 2 |
| `crates/autumn-harvest-agent/tests/tool_authorization.rs` | A tool asks, the user connects, and the call runs again with `earlier_starts == 0`: `AwaitingAuthorization`, then `Effect`, never `Unknown`, at most `MAX + 1` runs. | 2 |
| `crates/autumn-harvest-agent/tests/agent_reversibility_postgres.rs` (new) | Quarantine at threshold 1, then a redrive: `agent_tool_call` sees `earlier_starts >= 1` and does not run the tool. | 2 |
| `crates/autumn-harvest-conformance` scenario | `earlier_starts` is 0 on a first claim and at least 1 after a reclaim, on both backends. It is 0 after `release_unstarted_claim` on Postgres. | 2 |
| `crates/autumn-harvest-sqlite/src/schema.rs` tests | `migrate` adds `reclaims` to an old table and is a no-op on a fresh one. | 2 |
| `crates/autumn-harvest-agent/tests/agent_reversibility.rs` | An old fleet without `agent_tool_effect` never runs a request with a precondition. | 3 |
| same | Capture, a concurrent write, then execute: `If-Match v0` fails, and the outcome is `NoEffect`. | 3 |
| same | Forward, a concurrent write, then undo: `Conflict`, and the target bytes stay. | 3 |
| same | A `KeyedCreate` tool with an unknown outcome: a lookup at the key name finds it, and delete-with-reservation makes a zombie create fail. | 3 |
| same | An eventually consistent placement returns `Unknowable`, never `NotLanded`. | 3 |
| same | A missing echo on a capture-lowered call halts the run with a violation. | 3 |
| same | A post-terminal undo with the source erased mid-request returns `Erased`. The compensation history holds no source payload. | 3 |
| same | Admission refuses a post-terminal undo for a durable-agent run, a `CONTINUED_AS_NEW` root and a committed unit. | 3 |
| same | Two concurrent undo requests for one tree attach to one run, newest-first. The run continues as new after 64 compensations. | 3 |
| same | The compensation run fails, and a person restarts it. No token compensates twice. A transport error after the inverse landed gives `InDoubt`, with no retry. | 3 |
| same | A live undo appends the fixed-text note, and the model reads it before the next turn. | 3 |
| same | A memory `add` of text that is already there returns `Inverse::Discard`. Its undo leaves the older entry in place. | 3 |
| same | A `KeyedCreate` forward, a concurrent edit of the object, then undo: `Conflict`, and the object stays. | 3 |
| same | `compensate` raises `authorization_required`: an attended run waits on `undo_authorization:*`; an unattended trigger records `NeedsAuthorization`. Both use the forward principal. | 3 |
| same | `state0 → do → undo → state0` for each `Clean` built-in. | 3 |
| `crates/autumn-harvest-agent/tests/crash_resume.rs` | A crash after the remote write: reconcile finds the key stamp, and compensation restores once across replays. A crash before the write: the fencing write bumps the version, and a delayed zombie fails. | 3 |
| `crates/autumn-harvest-agent/tests/agent_workspace.rs` | A suffix undo of three calls is one head move. The workflow refuses a non-tail single undo. After `retain` the undo returns `Expired`. A stale `retain` of op N-1 after a restore deletes nothing live. | 3 |
| conformance kit for tools | Each compiled-in tool that declares `VersionCas` or `KeyedCreate` passes a concurrent-write case. The startup lint lists a lowering tool without one. | 3 |
| MCP adapter unit tests | A missing entry fails closed. A changed definition demotes its pair. The adapter refuses a constant, model text or an unconfirmed `$.result` target. A digest mismatch refuses an undo. `readOnlyHint = true` with no entry gates as top. `idempotentHint = true` sets neither `idempotent()` nor `reconciles()`. A forward that was a no-op does not compensate. After drift, a waived tool asks again. | 4 |
| `crates/autumn-harvest-plugin` tests | Each `start_{wf}` tool emits `destructiveHint: true` with no declared class. A declared class sets `destructiveHint` and `idempotentHint` on the Tasks route. | 4 |
| `crates/autumn-harvest/tests/integration/write_ledger_export_db_tests.rs` (new) | The export carries no payload and no plain digest. The keyed chain verifies after erasure. The old digests no longer match any recomputation. | 5 |

---

## 7. Phased plan

Each phase lands behind its gate. A phase also passes these audits:
`cargo xtask audit comment-hygiene --base origin/trunk-dev`,
`audit ledger-profiles`, `audit diesel-table-width`, `audit root-files` and
`audit corpus-link-check`.

### Phase 0 — agree the types

- Ships: ADR 0023 and its index row, this record and a changelog fragment.
- Ships: the phase 0 rows of section 1.2, and the types of sections 1.1
  and 1.4.
- Ships: the built-in declarations, the startup lint and the pure kernel.
- Gate: V1 to V6, the wire and kernel unit tests, the declaration table test
  and `reversibility_docs.rs`.
- Risk retired: agreement on the axes, the table and the unit.

### Phase 1 — shadow first

- Ships: `ModelTurn.classes`, the table layer and the activity re-check.
- Ships: the mode, its patch and the vocab.
- Ships: unit state, the phase machine, the follow-up seed and durable-peer
  roles.
- Ships: waivers, `attended`, the fan-out bound and the speculative rule.
- Ships: the shadow counters and a guide section in `docs/agent-adapter.md`.
  The counters record the declared class and the basis of each call. A
  later phase can then recompute the approval load under its own rules.
- Allows: `Shadow` only. The harness refuses an `Enforce` ceiling.
- Gate: V7 to V10 and the `Shadow` rows of phase 1 in section 6.
- Risk retired: shadow data measures the approval load before any behaviour
  change.

### Phase 2 — the unknown outcome

- Ships: `ErrorKind::Refused`, with the built-in validation errors moved to
  it.
- Ships: `OutcomeKind`, `UnknownOutcome` and the paths P1 to P4.
- Ships: `earlier_starts`, the SQLite column and its Ledger profiles, and
  `rerun_in_doubt`.
- Ships: `ToolContext.attempt` and `ToolContext.approval`.
- Ships: `reconcile`, `agent_tool_reconcile`, the pending gate, its signal
  and its search attribute.
- Allows: `Enforce`, once outcome kinds exist. Classes with a basis other
  than `HarnessVerified` stay clamped to `Irreversible` until phase 3.
- Gate: V11 to V16, the phase 2 rows of section 6, the phase 1 rows that
  name `Enforce`, and the conformance scenario.
- Risk retired: Harvest itself no longer repeats or loses a write on the
  four paths, in every mode. Under `Enforce`, a model re-call of the same
  tool also needs approval.

### Phase 3 — compensation

- Ships: the keys, `compensates`, `captures`, `classify`, `execute_effect`
  and `compensate`. The class clamp of section 1.1 lifts.
- Ships: `agent_tool_capture`, `agent_tool_effect`, preconditions, fences
  and `IfPresent`.
- Ships: the registry, `tool_undo` and the workspace suffix undo.
- Ships: `agent_compensation` with `UndoSource`, and `undo_authorization`.
- Ships: the memory and swarm compensations, keyed by their legacy keys.
- Gate: V17 to V24, a TLC run of `AgentWorkspaceRetention.tla` and the
  phase 3 rows of section 6.
- Risk retired: real compensation, ordered by the saga rule.

### Phase 4 — MCP

- Ships: the import adapter and the manifest.
- Ships: the `reversibility` argument of `#[workflow(mcp)]`, carried by
  `McpWorkflowDescriptor`, and the export hints that it sets.
- Gate: the phase 4 rows of section 6.
- Risk retired: an external tool enters at top, and only a person lowers it.

### Phase 5 — write ledger export

- Ships: the opt-in export of section 1.13, Postgres only.
- Ships: its own Postgres migration and Ledger profiles, under the rules of
  section 1.13.
- Gate: the phase 5 row of section 6.
- Risk retired: auditable evidence with no second store of personal data.

`Enforce` stays opt-in per task or profile. An operator turns it on only from
shadow data.

---

## 8. Open questions

1. Which built-in or reference app tools get a real reconcile beyond
   re-execute-if-idempotent, and which can fence?
2. The reconcile deadline is the fixed `schedule_to_close`. A per-tool window
   needs the per-call activity-option override to cover `schedule_to_close`.
   That is not verified.
3. The pending gate keys on the tool name, so `send_email_v2` is not gated
   after `send_email`. A per-target key needs the target binding of phase 3.
4. A durable peer that times out has no outcome kind. The caller has no
   unknown state for the peer's effects.
5. Should an agent run refuse a `ForkEffects::Live` fork while
   `Tree.unresolved` is not empty, or for tools that are not `Clean`?
6. No notice goes out when the workflow makes an entry. Shadow data decides
   whether the design needs a `ReconcileNotice` through `Delivery`.
7. The value of `SAVE_RESERVE`. The plan proposes 60 s and checks it against
   the save latency of the workspace store test.
8. A catch-all in workflow code relies on the contained-panic path, which ends
   after `workflow_panic_max_attempts`. Does the engine need a call that
   re-queues a workflow task for a newer worker with no strike?
9. May an operator grant run a compensation when the user's grant cannot reach
   the inverse? This needs an ADR 0022 amendment.
10. The default `undo_window` for post-terminal tokens trades storage and
    erasure scope against review latency.
11. Cross-op workspace undo for durable agents, and post-terminal undo of
    `agent_loop` workspace tokens, need a pin key form and TLA work.
12. Does `UndoSource` belong on `AgentHarness`, or is it a narrower trait that
    each backend's history reader implements?
13. Should the harness forbid detached tasks in a tool that declares a fence?
14. A per-provider catalogue of targets that meet `VersionCas` or
    `KeyedCreate` does not exist.
15. Does erasure reclaim an offloaded payload blob, or only the envelope
    reference?
16. Lenient sub-saga mode and dependency-scoped freezing wait for shadow data.
17. Fan-out under `Enforce` gives up parallelism. A sealed child unit could
    restore it.
18. A unit carried in a new `Mandate` key would let a read-write peer count as
    C.
19. A networked sandbox call is a pivot. A fetch-only egress capability is the
    path to a lower class.
20. The waiver shape: one or a list, mode filters, expiry on the activity
    clock, and seeds from `allow_actions` and `unattended_memory_writes`.
21. The exact shape of the shadow counters and the metric names.
22. Is `swarm_post` R, or P because other members observe it?
23. A model-visible `undo(call_ref)` tool, with the report's taint rule.
24. The shape of an explicit rollback policy as an undo trigger.
25. A hold window that races a durable timer against a cancel signal.
26. Does phase 5 widen `harvest_audit_log`, or add a sibling table that the
    exporter streams? Either one needs a Postgres migration.
27. Does autumn-web's route API carry tool annotations, so that the
    workflow-tool route can emit `destructiveHint`?
