# Design — reversibility of agent writes, phase 3: compensation

This record is phase 3 of the [write-reversibility design][hub], the hub.
[ADR 0023](../adr/0023-write-reversibility.md) records the decision. The hub
holds the shared model, the corrections, the conflicts and the phase index.
Where this record and the hub differ, the hub wins.

Tracking issue: #2972. This record read the facts below at commit
`6c94681`.

**Phase 3 adds no new `WorkflowEvent` variant and no migration.** It adds
one new workflow, `agent_compensation`, and new activities:
`agent_tool_capture`, `agent_tool_effect` and `agent_tool_compensate`. An
opted-in run whose effective mode is not `Off` records the
`agent_reversibility_compensation` patch. The class
clamp of the [hub two-axes section][h11] lifts. A run that does not opt in
and meets no fault records the same bytes as before.

---

## 1. Problem

`ToolEffect` measures who can see a change. It does not say whether the
harness can take the change back. Harvest can enforce the saga rule:
compensable steps, then at most one pivot, then retriable steps only. That
rule needs real compensation for the compensable steps.

Until phase 3, no tool returns a token, and no `compensate` exists. So the
harness clamps each class with a basis other than `HarnessVerified` to
`Irreversible`. Phase 3 ships the keys, the capture, the fences, the undo
tokens and the compensation runs. The clamp then lifts. Issue #3052 lifted
it, under the patch only ([section 5.5](#55-memory-compensation-and-legacy-keys)).
The [hub problem][h01] states the larger gap. The [hub units section][h15] defines
the C role that a token makes real.

## 2. Facts found before the plan

A short path is under `crates/autumn-harvest-agent/src/`, unless the path
names another crate.

**Idempotency keys**

- `ToolContext` says that `run_id`, `step` and `call_id` form an idempotency
  key (`tool.rs:56-61`). Two built-ins already build a key string from them.
  `EditKey::for_call` joins them with `:` (`memory.rs:497-505`), and the
  memory tool stores it as its dedupe key (`memory.rs:1061`). The swarm
  tools stamp the same join on each board write (`swarm/tools.rs:113-116`).
- A child run id is `{root}:d{n}` and a draw run id is `{root}:s{n}`
  (`crates/autumn-harvest-agent/src/message.rs:8-13`). A key joined with `:`
  can collide.
- The engine `IdempotencyKey` is the `ActivityExecId`
  (`crates/autumn-harvest/src/types.rs:1205-1212`). The workspace re-run and
  the authorization re-run each schedule a new activity
  (`crates/autumn-harvest-agent/src/workflow.rs:2424-2457`, `2683-2706`). So
  the engine key changes across them.

[K6 in the hub][hk] and the keys of [section 5.3](#53-keys) rest on these
facts.

**Erasure, retention and history readers**

- Erasure is terminal-only and counts `CONTINUED_AS_NEW` as terminal
  (`crates/autumn-harvest/src/erase.rs:21-24`). It tombstones the payload
  fields `input`, `output`, `payload`, `details`, `value` and
  `last_completion_result` (`erase.rs:73-80`). The payload codec encrypts
  them. Erasure does not.
- `retain` deletes keys of the same or an older generation than the kept
  head (`workspace.rs:963-972`). Only durable ops run it
  (`agent/mod.rs:2718-2720`, `2323-2339`).
- `holds_tombstone` refuses an erased source before any decoder
  (`eval.rs:1704-1708`, `2245-2257`). Issue #3046 moved the predicate to
  `crates/autumn-harvest-agent/src/reversibility/source.rs`. App helpers read history through
  `load_history_with_codecs` (`postgres.rs:752-753`, in the helper at
  `crates/autumn-harvest-agent/src/postgres.rs:746-757`) and
  `rt.load_history` (`sqlite.rs:687-693`).
- The refine readers use `load_history_inflated` (`postgres.rs:1395-1418`)
  and `SqliteReader::load_history` (`sqlite.rs:432-448`). With no
  offloader, `load_history_inflated` is `load_history_with_codecs`
  (`crates/autumn-harvest/src/store.rs:1797-1807`).
- Erasure reaches only terminal children on the same shard
  (`crates/autumn-harvest/src/erase.rs:35-38`).
- A retry of an activity counts as an earlier start
  (`crates/autumn-harvest/src/context/activity/info.rs:155`).
- History retention is off by default, with type and tenant overrides and
  legal holds (`crates/autumn-harvest/src/retention/config.rs:87-108`,
  `:283`).
- A deleted history loads as empty
  (`crates/autumn-harvest/src/store.rs:1444-1468`).
- Signal-with-start attaches to a running run, and starts fresh over a
  terminal one under `AllowDuplicate`
  (`crates/autumn-harvest/src/execution/with_start.rs:43`, `59-70`).

The post-terminal undo, the workspace undo window and the erasure rules of
[section 5.4](#54-compensation-and-undo-tokens) rest on these facts. The
[hub facts][h02] hold the capability miss. An old worker releases an
`agent_tool_effect` task by capability miss.

## 3. Options and decisions

Three corrections of the [hub][hk] bind this phase:

- [K5][hk]: a key dedupe is no fence, so a Stripe hold is `Residue`, not
  `Clean`.
- [K6][hk]: each tool that opts in to phase 3 gets a length-prefixed,
  purpose-tagged key. The memory store and the swarm board keep the legacy
  key in v1.
- [K7][hk]: no retention pins in v1. A workspace window ends at its op
  `retain`.

Two conflicts of the [hub][hm] bind it too:

- [M4][hm]: `NotLanded` needs a strongly consistent lookup by key and a
  fence that the reconcile itself applied.
- [M6][hm]: a request with a precondition or an undo intent goes to
  `agent_tool_effect`.

Two options of the hub bind it: [O28][h05] and [O31][h05]. Each generic
signal ingress refuses `tool_undo:*`, `undo_authorization:*` and
`undo_request:*`. The `undo` answer routes deliver `tool_undo:*`. The
`authorization` answer routes deliver `undo_authorization:*`. Only the
post-terminal route sends `undo_request:*`.

| # | Option | Verdict |
|---|---|---|
| O10 | Capture inside the tool-call activity. | Rejected. A crash after `execute` loses the before-image, and a re-run captures the post-write state. |
| O11 | `agent_tool_capture` for every call. | Rejected. A workspace call already has its before-image in `ActivityScheduled`. |
| O12 | `agent_tool_capture` only for a tool with `captures()`, after the approval gate. | **Chosen.** It records the class before dispatch and sees `Approval::Edit` arguments. |
| O13 | Before-images in a new blob store with pins. | Rejected for v1 ([K7][hk]). |
| O14 | A delimited key `run:step:call#undo`. | Rejected ([K6][hk]). |
| O15 | A harness-side tombstone as a remote fence. | Rejected. It is check-then-act. |
| O16 | `VersionCas` on a write counter, or `KeyedCreate` at a key-derived name. | **Chosen.** In every branch the forward precondition stays false after compensation. |
| O17 | One `agent_compensation` workflow per token. | Rejected. Two serializers can break reverse order on one target. |
| O18 | One `agent_compensation` workflow per tree root, refs only. | **Chosen.** |
| O27 | Compensation under an operator grant. | Rejected for v1. It needs an ADR 0022 amendment. |

[Question 9](#11-open-questions) asks whether a later version may allow O27.
The hub lists compensation under an operator grant as [out of scope][h08].

## 4. Reverse brainstorm

| # | Failure | Answer | Phase |
|---|---|---|---|
| R12 | An old worker drops `precondition` and writes unguarded. | Such a request goes only to `agent_tool_effect`. An old worker releases it by capability miss. | 3 |
| R23 | A key of one call equals the undo key of another. | The preimage is length-prefixed with a purpose byte. Verus proves it injective. | 3 |
| R24 | A concurrent write lands between capture and execute. | `execute` enforces `If-Match v0` and fails with no effect. | 3 |
| R25 | A concurrent write lands between forward and undo. | The restore uses `If-Match post_version`. A mismatch is `Conflict` and never overwrites. | 3 |
| R26 | Erasure runs while a post-terminal undo waits. | The activity reads the parent chain of the source and returns `Erased` on a tombstone. The compensation run holds refs only. An erasure between the read and the inverse is a known limit ([question 12](#11-open-questions)). | 3 |
| R27 | A post-terminal undo races a live durable agent. | `agent_compensation` refuses durable-agent runs and `CONTINUED_AS_NEW` or `MIGRATED` roots. | 3 |

This record owns R12 and R23 to R27. R12 keeps its source number. It
lives here because `precondition` and `agent_tool_effect` ship in this
phase. Two rows that other records own also name phase 3:

- R7, in the [phase 2 record][p2]: a zombie forward lands after a readback
  found nothing. `NotLanded` needs a fence that the reconcile applied (M4).
  The fences ship in this phase.
- R19, in the [phase 1 record][p1-rb]: a tool declares `Residue` but returns
  no token. That is a violation. Tokens first exist in this phase.

The hub owns R30 to R38, on the reserved signal namespaces. R34 and R36
bind this phase: a forged `tool_undo`, a forged post-terminal request and a
generic start of `agent_compensation` must not start a compensation
([hub section 0.6][h06]).

## 5. Design

Phase 3 adds `ToolCallRequest.precondition`, `undo_intent`,
`ToolOutcome.undo` and `ReconcileRequest.capture`. The `entry_digest` of the same request row ships with
the import adapter of phase 4. The [hub wire table][h13] gives each shape
and its reader.

### 5.1 Tool API: phase 3 methods

Each new method is provided, so no app tool breaks.

| Method | Default | Phase |
|---|---|---|
| `fn compensates(&self) -> bool` | `false` | 3 |
| `fn captures(&self) -> bool` | `false` | 3 |
| `fn classify(&self, input, ctx) -> BoxFuture<Result<Classified, AgentError>>` | the static bound, basis `Declared` | 3 |
| `fn execute_effect(&self, input, ctx) -> BoxFuture<Result<Executed, AgentError>>` | wraps `execute` with no token | 3 |
| `fn compensate(&self, token, cx) -> BoxFuture<Result<CompensationStatus, AgentError>>` | `Unsupported` | 3 |
| `fn key_placement(&self) -> Option<KeyPlacement>` | `None` (#3042) | 3 |
| `fn fence(&self) -> Fence` | `Fence::None` (#3040) | 3 |
| `fn fence_case(&self) -> Option<FenceCase>` | `None` (#3040) | 3 |
| `fn discards_before_image(&self) -> bool` | `false` (#3047) | 3 |
| `fn discard_before_image(&self, copy, ctx) -> BoxFuture<Result<(), AgentError>>` | refuses with `ErrorKind::Refused` (#3047) | 3 |

The last five rows shipped with their tickets, after the first five were
planned. `fence()` gates whether a claimed capture fence counts. A tool that
declares `discards_before_image` must override `discard_before_image`.

The [phase 0 record][p0-api] adds `reversibility()`, `idempotent()`,
`retriable()` and `confinement()`. The [phase 2 record][p2] adds
`reconciles()` and `reconcile()`. [M3][hm] fixes the signature of
`reconcile` from phase 2 (#3011). The [hub Tool API summary][h12] lists all
of them.

- Phase 3 fills `Classified` and `UndoToken`, which phase 2 ships opaque. It
  adds their constructors and serde.
- It passes the capture in `ReconcileRequest.capture` and moves
  `Landed.undo` into `ToolOutcome.undo`. It adds `Reconciled` builders such
  as `with_undo`.
- A change of the default `reconcile` body is allowed and must be recorded.
  A change of its signature is not.

Phase 3 adds `precondition: Option<Precondition>`, `effect_key()`,
`fence_key()` (#3042) and `compensation_key()` to `ToolContext`. The [phase 2 record][p2] adds
`attempt: u32` and `approval: Option<String>`. The `ToolContext` doc asks a
caller to build it with `::new` plus fields, so a new field breaks no such
caller (`tool.rs:64-65`). A full struct literal still breaks.

Phase 3 also adds `undo_deadline: Option<jiff::Timestamp>` to `ToolContext`
(#3033). It is the latest `valid_until` and `Remote` expiry that the harness
accepts for this call. It is `Some` only for a tool with `captures()` or
`compensates()`, in a run whose mode is not `Off`, with a non-zero window.
`ToolContext::new` sets `None`. `ToolContext` is not `Serialize`
(`tool.rs:66`), so this is not a wire field.

### 5.2 Effect keys and legacy keys

`effect_key()` and `compensation_key()` apply only to a tool that opts in to
phase 3. The memory store and the swarm board keep their legacy key in v1,
because their dedupe depends on it. A crash re-run on a new worker must
match a write that an old worker made. The legacy keys can collide
([K6][hk]). This is a known limit of v1. A later dual-key migration can
retire it.

### 5.3 Keys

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

### 5.4 Compensation and undo tokens

The [phase 2 record][p2] defines `earlier_starts`, `may_execute` (V11) and
the reconcile. This section builds on them.

**Shapes.**

```rust
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Precondition { IfMatch { version: String }, IfAbsent { name: String },
                        #[serde(other)] Unknown }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Classified { class: Reversibility, basis: Basis,
                        precondition: Option<Precondition>,
                        before: Option<BeforeImage>, fence: Fence,
                        target: TargetRef /* opaque, <= 512 bytes, no secret */ }

pub enum BeforeImage { Inline { value: Value },
                       #[non_exhaustive] Remote { locator: String,
                           #[serde(default, skip_serializing_if = "Option::is_none")]
                           expires_at: Option<jiff::Timestamp> },
                       #[serde(other)] Unknown }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct UndoToken { v: u8, key: String, target: TargetRef, inverse: Inverse,
                       before_image_ref: Option<BeforeImageRef>,
                       post_version: Option<String>,
                       valid_until: Option<jiff::Timestamp>,
                       fence: Fence, residue: Vec<Residue> }

pub enum BeforeImageRef { Workspace { head: Option<WorkspaceRef> }, Capture,
                          #[non_exhaustive] Remote { locator: String,
                              #[serde(default, skip_serializing_if = "Option::is_none")]
                              expires_at: Option<jiff::Timestamp> },
                          #[serde(other)] Unknown }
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

- Both are filled in place from the phase 2 opaque types (#3011). Neither
  derives `Hash` or `Default`. Each stays `Send` and `Sync`.
- `UndoToken` is a struct, not a tagged enum. `v` is its version. A token
  with an unknown `v` decodes, and `compensate` gives `Unsupported`.
- Every `UndoToken` field after `v` takes a serde default, so a newer token
  still decodes.
- `BeforeImage::remote(locator, expires_at)` and the matching
  `BeforeImageRef` constructor build a `Remote` (#3033). They take a
  timestamp, not an `Option`, so a tool cannot leave the expiry out.
- A missing `expires_at` is invalid by rule, not by decode failure. The
  capture is refused, or the token is refused. A strict decode error would
  fail the run under [M7][hm].
- `UndoToken::with_valid_until(at)` sets a tool's bound. The harness keeps
  the minimum of it and the window, and never raises it (#3033).
- A token from `reconcile` counts as an undo for the outcome role only after
  the harness checks it as it checks a token from `execute_effect`.

No token, `Classified` or `Executed` field holds a secret. This is the rule
of `AuthorizationRequest`.

**As built (#3035).** These shapes fill what the record leaves open:

- `compensate` takes `ctx: &ToolContext`. It names the forward call and
  its recorded principal. `ctx.compensation_key()` is the undo key.
- `Executed` has no serde. Its public fields are `output`, `undo`,
  `precondition_echo`, `residue` and `irreversible`.
- `UndoIntent` is a unit enum: `Token`, with the catch-all `Unknown`.
- `TargetRef` is a transparent string. `TargetRef::new` refuses more than
  512 bytes. A longer decoded ref reads as invalid.
- The live undo payload is `UndoRequest { requested_by }`. The tree
  payload is `TreeUndoRequest { calls: Vec<CallRef { exec, step, call_id
  }>, requested_by }`.
- `undo_authorization_signal(call_ref, wait)` takes the call ref as text.
  A live run passes `{round}:{position}:{call_id}`.
- `fit_recorded` drops a token larger than one result share. With no room
  left, it drops the token before the class. A dropped token fails
  closed.

**Capture point.**

- A workspace call gets no capture activity. Its before-image is the
  pre-call head in `ToolCallRequest.workspace`, which `ActivityScheduled`
  commits. History is the fence, because only a recorded result moves the
  head.
- That head undoes only the files. A workspace tool that is not confined
  gets no `HarnessVerified` basis from it (the [hub two-axes section][h11]).
- A tool with `captures()` gets `agent_tool_capture` after the approval gate
  and before dispatch. It runs `classify` and returns `Classified`.
- Recording the capture first keeps the before-image after a crash. It gives
  pivot accounting the execution-time class before the call. It refuses the
  call as `NoEffect` when the capture fails or is too large.

**As built (#3036).**

- The workflow learns `captures()` from the recorded model turn. An
  `Enforce` run that passed the patch sets `RevTurn.compensation` (issue
  #3052). The model-turn activity then
  lists each capturing call in `ModelTurn.captures`.
- The activity repeats the harness checks before `classify`. A refused
  check, a failed `classify`, an invalid capture and a capture over
  `capture_limit` each give a fixed refusal code.
- `MAX_CAPTURE_BYTES` is 128 KiB. Base64 growth keeps it under the offload
  threshold of 256 KiB. A lower result cap lowers the limit.
- A retryable tool error or a timeout fails the attempt. The activity makes
  at most three attempts. A failed activity refuses the call.
- `Captured` holds its `Classified` inline. A box deref is a raw pointer in
  MIR, and `harvest-verify` cannot prove a workflow that reads one.
- The workflow does not use the capture yet. Issue #3037 binds its
  precondition.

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

**As built (#3037).**

- The workflow sets `undo_intent` only for a tool with `compensates()`.
  The model-turn activity lists each such call in `ModelTurn.compensates`,
  under the patch only. The workflow reads that recorded list, so replay
  never asks a tool.
- A captured call goes to `agent_tool_effect` even with no precondition,
  because the capture holds its class.
- `agent_tool_effect` has the same timeout and retry policy as
  `agent_tool_call`. It runs on both backends.
- The effect activity refuses a request with no `rev`, an `Unknown` undo
  intent, and a precondition for a workspace tool. Each refusal comes
  before the tool runs.
- `agent_tool_call` refuses a request that carries a precondition or an
  undo intent. So no worker of this phase runs such a write unguarded.
- The activity keeps the token of `execute_effect` only for the intent
  `Token` and a tool with `compensates()`. A missing or different echo
  drops the token.
- The activity records the echo breach in `ToolOutcome.violations`. The
  unit fold counts it as a violation, with the hub path: the unit moves
  to `Committed` or `Breached`, and the tool is demoted. Each later shared
  step then asks. That is the halt for escalation. No `AgentStop` variant
  is new.
- `fit_recorded` never drops a violation. A workflow meets an unknown
  violation through the contained-panic path ([M7][hm]).
- On Postgres an old worker releases the workflow task that would schedule
  `agent_tool_effect`, by capability miss on that activity handler. So the
  write is never scheduled there, and a worker of this phase resumes it.
  An old SQLite runtime fails the drive with no handler for the activity.

**Remote fence.** A non-workspace target is `Clean` only with a fence.
Otherwise its class is capped at `Residue`. A fence exists only when the
target enforces a predicate P on the forward atomically, and every
compensation branch leaves P false for good.

| Fence | P | Compensation |
|---|---|---|
| `VersionCas` | `version == v0`, a write counter | At `post_version`: restore with `If-Match post_version`. At `v0`: a no-op write with `If-Match v0`, which returns `Fenced`. Else: `Conflict`. |
| `KeyedCreate` | the name N from the effect key is absent | Present at `post_version`: delete by N with `If-Match post_version`, and keep N reserved for good. Present at another version: `Conflict`, and the object stays. Absent: create a tombstone at N with `IfAbsent`, which returns `Fenced`. |

A `KeyedCreate` forward records `post_version` from the create. The name
stops a second create at N only. It does not stop a later writer from
editing the object. So a target that cannot guard a delete by version is
capped at `Residue`.

The reservation of N never expires. A late forward can arrive after any
time-based horizon, because a tool can spawn a detached task. A released
name makes `IfAbsent` true again, and that late forward then creates the
object after the compensation. A target qualifies for `Clean` in one of two
ways:

- It keeps the reservation or the tombstone at N for good.
- It enforces a deadline that the forward request carries, and it refuses
  a create after that deadline atomically. The reservation can then end at
  that deadline.

A target that does neither is capped at `Residue`.

These are no fence: a key dedupe with no pre-emption, a content-hash ETag, a
delete by id, a harness-side tombstone, and any MCP server claim.

**As built (#3039).**

- The kernel holds the branch as three functions. `fence_step(at_post,
  at_before)` gives `Undo`, `Bump` or `Conflict`. `fence_guard` gives
  the guard of its write: the post-call version, the pre-call state, or
  none. `fence_status(step, landed)` gives `Restored`, `Fenced` or
  `Conflict`.
- A target where both `at_post` and `at_before` hold breaks the counter
  rule, so it gives `Conflict`. A token with no `post_version` never
  reads as at it.
- A guard that fails between the read and the write gives `Conflict`, and
  nothing is written. V18 proves this for a write at any later version.
- For `KeyedCreate`, the pre-call state is the absent name. Its fencing
  write is a tombstone with `IfAbsent` at the forward key of the token.
- `reversibility::plan_fence(token, before, current)` maps the three
  functions to `Precondition` guards for a tool. It gives `None` for a
  token with no remote fence.
- `kernel::remote_fence` holds only for `VersionCas` and `KeyedCreate`.
  `HarnessHistory` fences only the workspace, and a captured call never
  uses it.
- `agent_tool_capture` records the accepted fence and the class under
  `kernel::fenced_class`. A fence counts only with its predicate: an
  `IfMatch` for `VersionCas`, and an `IfAbsent` at the forward key itself
  for `KeyedCreate`. The tombstone of a compensation goes at that key, so
  a longer name that only holds the key would stay free (review fix). Each other claim records `Fence::None`,
  and a `Clean` class then records `Residue`.
- The `Fence` doc lists the non-fences with the reason for each. None of
  them is a `Fence` kind, so a tool cannot name one.
- The effect activity did not compare the fence of a token with the
  fence of its capture. The review fix of #3052 compares them: a token
  that claims a remote fence counts only when the fence equals the fence
  that the sent precondition proves. A token that fails is refused.

**As built (#3040).**

- `Tool::fence` declares the remote fence of a tool. The default is
  `Fence::None`. The capture accepts a claimed fence only when it equals
  the declared one. So the lint sees each fence that a capture can claim.
- `Tool::fence_case` gives a `FenceCase`, which builds a fresh `CaseRig`:
  the tool over a `FenceTarget`, and a forward input. The target reads
  itself, writes as another writer now, and arms a write that lands inside
  the next write of the tool, before its guard.
- `reversibility::conformance::check` runs five scenarios through
  `tool_capture`, `tool_effect_with_starts` and
  `compensate_call_with_starts`. A forward after or under a concurrent
  write fails and writes nothing (R24). An undo after or under one gives
  `Conflict` and writes nothing (R25). After a `Restored` undo, the same
  forward fails (V18).
- The race inside a write catches a tool that checks the version and then
  writes in a second step. A write before the call cannot catch it, because
  the tool then reads the moved version.
- `check_each` runs the kit for each tool of a list with a remote fence. No
  built-in declares one. The fixtures of the cases are one `VersionCas`
  tool and one `KeyedCreate` tool.
- The startup lint lists `Finding::NoFenceCase` for a tool with a remote
  fence and no case. A startup cannot run a case, because a case writes a
  target. So the lint reads the declaration, and the test of the app runs
  the case. A tool with a remote fence is never undeclared.
- The kit proves only what the target of the case does. A case over a test
  double must model the guarded write of the real target.

A `Residue` compensation that returns `NotLanded` schedules a readback at
`now + 2 × tool_timeout + slack`. That horizon is a heuristic, because a
tool can spawn a detached task. The workflow compensates a late landing
again, or escalates it.

**`IfPresent` and unknown outcomes.**

- An `IfPresent` compensation runs only after a reconcile that proved
  presence by key. One of two proofs counts. The object is at the
  key-derived name. Or the same atomic write that gave `post_version`
  stamped the key. Not-landed needs `version == v0`.
- Presence is never inferred from similar content or from an id in the
  untrusted result.
- A create-style call is findable by key only with a declared
  `KeyPlacement`: `ClientAssignedName`, `RemoteKeyLookup` or `Metadata {
  strongly_consistent }`.
- With no placement, an unknown outcome escalates and counts as P.

**As built (#3042).**

- `Tool::key_placement` declares a `KeyPlacement`. The default is `None`.
  `ClientAssignedName`, `RemoteKeyLookup` and `Metadata {
  strongly_consistent: true }` are a strong lookup. Eventually consistent
  metadata, no placement and the catch-all `Unknown` are not.
- `ReconcileRequest.capture` carries the recorded capture. The workflow
  sets it in an `Enforce` run that passed the compensation patch. A
  `Shadow` run never reconciles. A request with no
  capture writes no field, so a phase 2 request keeps its bytes.
- The activity passes the capture to `Tool::reconcile`. A tool applies its
  fencing write under `ToolContext::fence_key`, the `ah1x-` key.
- The rule binds a compensable call only: a call with a capture or an
  undo intent. Each other call keeps the phase 2 contract, and its token
  goes.
- A `NotLanded` names its pre-call state with `Reconciled::with_absence`:
  `AtVersion` for `If-Match v0`, `NameAbsent` for `If-Absent`. The harness
  compares it with the recorded precondition. `kernel::kept_verdict` keeps
  `NotLanded` only under a strong lookup at that state. Each other
  `NotLanded` reads as `Unknowable`.
- A `Landed` names its proof with `Reconciled::with_presence`: `KeyName`
  for a name that holds the forward key, `KeyStamp` for the forward key at
  the post-call version of the token. `kernel::if_present` keeps the token
  only on such a proof under a strong lookup.
- The token must also name the forward key, have a known version and a
  valid target. The call must carry the intent `Token`, and the tool must
  compensate. Else the output stays, the token goes, and the call is P.
- `fit_recorded` can still drop a kept token, which fails closed.
- The recorded reconcile result holds the kept token, and the workflow
  reads it into the merged outcome. So the registry adds an entry, as for a
  token of `agent_tool_effect`. Each other merged result holds no token.
- A compensation that gives `NotLanded` for a token with no remote fence
  queues one readback (`kernel::readback_due`). At the end of the run the
  workflow waits one durable timer of `READBACK_SECS`, 1260 s. It then runs
  `agent_tool_compensate` again for each queued entry. A late landing is
  compensated. Any status that is not a success logs a warning for a
  person.
- The readback does not change the fold of the token, so no pass runs the
  token again. A failed run and a cancel run no readback.
- A durable op takes its queue before its tree folds into the state,
  because the fold drops it. The op runs the readbacks at its end.

**Registry and triggers.**

- The workflow folds its registry from recorded requests, outcomes and
  compensation statuses. It does not use `Saga`, which is an in-memory stack
  (`crates/autumn-harvest/src/saga.rs:17-48`).
- Compensation runs newest-first and stops at the first status that is not a
  success.
- Cancellation never compensates by itself.
- v1 triggers are a person, a probe end and a fork end. A person uses the
  signal `tool_undo:{round}:{position}:{call_id}` in a live run, or the
  post-terminal route `POST /workflows/{id}/agent-compensation`. Its `{id}`
  is the root execution.
- `tool_undo:` is a reserved signal namespace ([hub section 1.6][h16]).
  Each generic signal ingress refuses it. Of the management API routes,
  only the `undo` answer routes deliver the live signal, under the answer
  grant. The route decodes the undo request and writes `requested_by` from
  the audit actor.
- An undo covers the suffix from the newest open step back to the named
  step. The registry admits it only while that step's unit is `Open`. After
  a pivot, the workflow refuses backward recovery with `Refused { code:
  "unit_committed" }`.
- After a live undo, the workflow appends a fixed-text note to the
  transcript before the next turn. It names only the call refs that it undid
  and their statuses. It holds no requester text, so a prompt cannot enter
  through it. The model then does not build on state that is gone.

**As built (#3041).**

- `reversibility/registry.rs` holds the fold. Each recorded outcome with
  a token adds an entry of refs: round, position, call id, step, unit,
  and whether the token has a `valid_until`. The token stays in history.
- The run reads the undo signal of each entry before each turn, next to
  the steers. A person can send it while the run waits on an approval.
  Several requests in one read take the oldest named step.
- `kernel::undo_allowed` needs the named step in the current unit, and
  that unit `Open`. A unit number only goes up, so each newer entry is in
  the same unit. Any other case refuses the whole undo with
  `unit_committed`.
- `kernel::compensated` is the success test of the pass: `Restored`,
  `AlreadyRestored`, `Fenced` and `NotLanded`. `NotLanded` is a success,
  because nothing landed to undo. Issue #3042 adds its later readback.
- `kernel::pass_step` stops the pass for good at the first other status.
  A settled entry keeps its recorded status and runs nothing. An entry
  with no `valid_until` gives `Expired` and runs nothing.
- The workflow clock is not read. The activity clock checks a past
  `valid_until`, as #3033 decides.
- The compensate input is `{root, call}` with this execution as the root,
  so a live undo of a fan-out child names the child run. A failed,
  timed-out or unscheduled activity reads `InDoubt`.
- A probe end is a run with `task.probe`, and a fork end is a run with
  `task.draw`. Each one compensates back to the oldest open entry when the
  run ends normally. A failed run and a cancel compensate nothing.
- The note names at most 16 calls one by one, and counts the rest. A call
  id with other characters reads as its round and position. A recorded
  code that is not a fixed harness code reads as a plain refusal.
- Strict replay reads an undo signal that the run never drained as
  unconsumed history. This holds for any signal name.

**Workspace undo.**

- A suffix undo of workspace calls is one guarded head move. The guard is
  `head == newest post`, and each before equals the previous post.
- The workflow refuses a non-tail single undo.
- A token's window ends when the op's recorded `retain` runs
  (`agent/mod.rs:2718-2720`). The registry drops the token there, with no
  clock. `retain`, `reset` and `erase` do not change.
- A restore can move the head back to the op-start head, which has an older
  generation. The TLA model gets that action.
- In v1 a workspace token is never admitted after its run or op ends.

**As built (#3043).**

- A workspace call gets no token in `ToolOutcome.undo`. The registry adds
  a `WorkspaceLink` from history instead: the head in the recorded request
  and the head after the recorded result. A call that left the head adds
  no link. The post-terminal admission reads tokens only, so it never
  admits a workspace call.
- The pass walks the links newest first with `registry::HeadWalk`. A link
  must end at the head that the walk expects. A restored link makes the
  walk expect its before. After the pass the workflow sets the head once,
  to the before of the oldest restored link. No activity and no event
  carry the move. The drained signal and the recorded results rebuild it
  on replay.
- A link that does not chain gives `Refused { code: "not_tail" }`. The
  head then stays, and the pass stops. The suffix rule of #3041 already
  sends each newer call with a named one, and every head move of an
  `Enforce` run that passed the patch adds a link. So no live path reaches `not_tail`
  today. The unit tests of `registry.rs` prove the guard.
- A link alone gives `Restored`. An entry with a link and a token restores
  its link only when its inverse succeeds.
- `fold_segment` ends each open link that has no token when the op moved
  the head, so its `retain` runs next. It keeps the undo names in
  `AgentState::expired_undos`, up to `registry::MAX_EXPIRED_UNDOS` (256).
  The next op answers an undo of one with `Expired`. An entry with a
  remote token keeps its own window, so it is not listed.
- `AgentWorkspaceRetention.tla` splits an op into `Begin`, `Write`,
  `Undo` and `End`. `BeforeImagesPresent` holds in the design. A token
  that outlives its `retain` breaks it
  (`AgentWorkspaceRetentionTokenOutlivesRetain.cfg`).

**As built (#3044).** Each `Clean` built-in of [phase 0 section
5.4][p0-builtins] names a harness-held undo, so `Fence::HarnessHistory` has
users.

- The workflow runs `schedule_followup`, `save_progress`, state memory and
  an inline `delegate` itself. Before each such call changes state, the
  workflow keeps the state that it changes in `registry::HeldUndo`: the
  booked follow-up, the progress notes or the memory blocks. The call then
  adds a registry entry with no token, whose fence is
  `Fence::HarnessHistory`.
- Nothing new is recorded. The workflow takes the before-image from the
  state that replay rebuilds from the recorded calls. So a run with no
  undo replays byte-identically, and the entries exist only under the
  `agent_reversibility_compensation` patch.
- A restore sets the state back to its before-image in workflow code, with
  no activity and no clock. A state that already equals its before-image
  gives `AlreadyRestored`.
- An entry under the harness history fence that settled with a success
  reads back `AlreadyRestored`. Its target is harness state, and the
  suffix rule undoes each newer change first. So a second undo finds the
  before-image in place. A workspace link of #3043 has no token, so it
  reads back the same way. An entry with a token keeps its recorded
  status.
- An inline `delegate` adds its entry before the entries of its child.
  `Registry::enter_child` sets a floor for the child, so a child reads
  only its own entries and never restores the state of its parent. An
  undo of the delegation runs over each child call, newest first. The
  state of a child ends with the child, so each child entry gives
  `AlreadyRestored`. The delegation entry itself holds no state, and it
  gives `Restored`.
- A booked follow-up starts when its segment ends. Each open follow-up
  entry then settles with `Expired`, because a restore could not take the
  started segment back.
- A durable op commits its held state in the snapshot of `fold_segment`.
  Its open held entries then join `AgentState::expired_undos`, so the
  next op answers an undo of one with `Expired`.
- The no-network microVM sandbox is a confined workspace tool. Its
  harness-held undo is the workspace link of #3043.
- A before-image lives only in workflow memory. Replay rebuilds it from
  history, so an erasure of that history reaches it. No activity input, no
  event and no snapshot field holds a copy.

**As built (#3045).** The `undo` answer routes deliver the live undo.

- `AnswerKind::Undo` has the route segment `undo` and accepts
  `tool_undo:` only. No kind accepts `undo_request:`, so the `undo` and
  `authorization` routes refuse it with `400` `answer_kind_mismatch`.
- `POST /workflows/{id}/agent-answers/undo/{signal_name}` and its by-id
  form serve Postgres and SQLite. Each takes the admin gate as a route
  layer, so it needs the answer grant. `audit::AGENT_ANSWER_ROUTES` lists
  both, and each request writes one `workflow.agent_answer` row.
- The route decodes an `UndoRequest` and encodes it again with the audit
  actor as `requested_by`. So a field that the binary does not know is
  dropped, and a forged requester is overwritten. A body that does not
  decode gets `400` `undecodable_answer`, and no signal goes in.
- The workflow reads only whether a request decodes. It never shows
  `requested_by` to the model, so the actor stays in history as audit
  data.
- `harvest agents answer` takes the kind `undo`, and the Vantage answer
  form has an "Undo call" button.
- Under the class clamp, a tool with a token is a pivot, so a route undo
  of it gets `unit_committed`. The Postgres test proves the delivery and
  the note. A SQLite test restores a state memory edit through the route.
  Issue #3052 lifts the clamp, so the Postgres route undo now restores a
  `Residue` write that compensates.

**As built (#3046).** The source reader of question 12 ships.

- `reversibility::UndoSource` is sealed. Its read `run(exec)` sits on a
  supertrait in a private module, and returns the stored state, workflow
  name and id, parent and decoded history of one run.
- `postgres::Sources` and `sqlite::Sources` implement it over their refine
  reads. Postgres reads `parent_id` from the row it already loads. SQLite
  adds `SqliteReader::parent`, an existing read. No query is new.
- `AgentHarness::undo_source` installs one beside `refine_sources`. The
  harness wraps it in the crate-private `FindForward` of #3038.
- `read_source` walks from `call.exec` up to `root`, at most
  `MAX_SOURCE_CHAIN` (64) runs. A ref that does not parse, or a chain that
  does not reach `root`, gives `not_in_tree`. That check comes first, so
  data of another tree never decides the status.
- A tombstone in any run read gives `Erased`, before any decode. It also
  wins over a failed read or a missing run higher in the chain. A missing
  run gives `Expired`, and a failed read gives `source_unreadable`. An
  empty history of the source run gives `Expired`.
- `forward_call` finds the call by its step and call id. It reads the
  token from an `agent_tool_effect` result, or from an
  `agent_tool_reconcile` result that the `IfPresent` rule kept. A re-run
  keeps the newest token. An undecodable input or result of those
  activities gives `source_unreadable`.
- Two codes are new. `no_token` is a ref with no recorded token.
  `call_ambiguous` is a ref whose step and call id match tokens of two run
  ids, for example an inline delegate that repeats the ids of its parent.
  `CallRef` holds no run id, so the reader refuses both. Each settles the
  token, and the undo note may name it.
- The read runs inside the stage budget of the attempt, so it keeps the
  cancel grace (lesson f). A read that times out gives
  `source_unreadable`.
- After an earlier start, a source status that leaves the token open
  gives `InDoubt`. The earlier start may have run the inverse before a
  crash, and an open token would let a later activity run it again. The
  reader cannot tell whether the inverse is idempotent, because it read
  no token. A status that settles stays as it is.
- `holds_tombstone` moved to `reversibility/source.rs`. `eval::task_of`
  reads the same predicate.
- A tool output that holds an object equal to the tombstone reads as
  erased. That fails closed: the token settles, and no inverse runs.

**Post-terminal undo: `agent_compensation`.**

- Admission needs a terminal root that is not `CONTINUED_AS_NEW` or
  `MIGRATED`, and a run that is not a durable agent. A durable agent's undo
  goes through its live `tool_undo` signal only.
- Admission takes only tokens whose unit stayed `Open` to the run end.
- The admission activity reads the root state and workflow name through the
  same `UndoSource` (#3034).
- At admission, an activity re-reads the statuses of every earlier run of
  `agent_compensation:<root>`, refs only. Each continue-as-new input also
  carries the folded statuses. So a restarted run never compensates a token
  that an earlier run already finished.
- The post-terminal route calls the engine signal-with-start with
  `workflow_id = "agent_compensation:" + root_exec_id` and
  `AllowDuplicate`. So one serializer exists per tree.
- `agent_compensation` is a reserved workflow type ([hub section
  1.6][h16]). Each generic start ingress refuses it with `403`: start,
  signal-with-start, update-with-start, `batch_start`, a schedule create or
  update, rerun and fork. The hub lists which of them SQLite has. A fork with a new input or a
  new id would otherwise start a second serializer.
- The request signal is `undo_request:tree`, under the reserved prefix
  `undo_request:`. Each generic signal ingress refuses it. No answer route
  accepts it. So only the post-terminal route starts the type or signals
  it, and its grant check and `requested_by` stamp always run.
- Input and history hold refs only: the source execution, call refs, the
  requester and statuses.
- The activity `agent_tool_compensate` reads the source through the
  `UndoSource` that `AgentHarness::undo_source` installs ([question
  12](#11-open-questions)). Postgres uses `load_history_inflated`, and
  SQLite uses `SqliteReader::load_history`. No query is new.
- Its input holds refs only: `root`, `exec` and `call`. A live `tool_undo`
  uses the same shape, with `exec` equal to `root`.
- It reads each run on the parent chain from `exec` to `root`. A tombstone
  in any of them gives `Erased`, before any decode.
- A chain that does not reach `root` gives `Refused { code: "not_in_tree"
  }`. A missing run gives `Expired`.
- A failed read or decode gives `Refused { code: "source_unreadable" }`.
  No reader gives `Refused { code: "undo_source_missing" }`.
- Each of these returns before `may_execute` and before the inverse. A read
  failure is a status, never an activity error. So a retry never turns it
  into `InDoubt`.
- `source_unreadable` and `undo_source_missing` leave the token `Open`. A
  later attempt is a new activity.
- The read and the inverse run in this one activity. A separate read
  activity would put the token into the compensation history.
- It returns a status and a fixed code, never tool text. So no payload copy
  lands outside the erased run.
- The principal and the effect bound come from the recorded source request,
  never from the input.
- The activity that checks a token sets `valid_until = min(tool value,
  activity clock + undo_window)` and records it (#3033). A non-workspace
  token always has one.
- Admission records `Expired` for a token whose `valid_until` is absent or
  past. It returns one `close_by`, the latest `valid_until` it admitted.
- At each attempt, `agent_tool_compensate` checks the tombstone (`Erased`),
  then an empty source (`Expired`), then the clock (`Expired`). All three
  come before any compensate call. A clock miss after an earlier start of
  the same compensate gives `InDoubt`.
- The run waits on `undo_request:tree` behind a durable timer to
  `close_by`. It then records `Expired` for each unfinished ref, discards
  each `Remote` copy and completes. It continues as new every 64
  compensations.
- A compensation is a forward call under the undo key. So
  `agent_tool_compensate` applies `may_execute(earlier_starts, ...)` with
  the inverse's own flags. A re-dispatch after a crash, a reclaim or a
  redrive then never runs a non-idempotent inverse twice.
- A re-run that the guard stops, or a transport error after the inverse may
  have landed, gives the status `InDoubt`. `InDoubt` escalates, and the
  workflow never retries it.
- Retries use `RetryPolicy::exponential(3, 1s)` on transport errors, and
  only for an inverse declared idempotent under the undo key. After that the
  run fails, so a person can restart it.
- The search attribute `agent_compensation_of` names the root.

**As built (#3048).** The serializer ships. The post-terminal route of
#3049 starts it.

- `agent_compensation` takes `CompensationInput { root }`, under the id
  `compensation_workflow_id(root)`. `postgres::undo_tree` and
  `sqlite::undo_tree` call signal-with-start with `AllowDuplicate`. Each
  stamps no actor. The route of #3049 stamps `requested_by`.
- The source run names its open tokens in the new field
  `AgentReport.open_undos`: each call with an open token in an open unit at
  the end, by `Registry::open_undos`. Only a run past the patch holds a
  token, so a run with no opt-in records the same bytes.
- A run with no report, such as a failed or a cancelled run, admits no
  token. That fails closed.
- Two activities are new: `agent_compensation_admit` and
  `agent_compensation_close`. Each runs inside the stage budget of its
  attempt. The admission returns refs, statuses and timestamps only.
- The admission reads each run of the tree first, the asking run included.
  A run that does not decode refuses every call with `source_unreadable`,
  and each token stays open.
- The admission then reads the root. `kernel::root_undoable` refuses a
  live root (`root_running`, which leaves the token open), a continued root
  (`root_continued`), a moved root (`root_migrated`) and a durable agent
  (`durable_agent`).
- A named call that `open_undos` does not list gets `unit_committed`, or
  the status of the token search, such as `no_token`. The undo of a named
  call covers the suffix of the open tokens of its run, newest first.
  `kernel::token_undoable` gives `Expired` to a token with no bound or a
  past one.
- The fold of an earlier run reads three places: its input, its report and
  each `agent_tool_compensate`. A compensate that failed for good reads
  `InDoubt`. A compensate with no result is an unfinished attempt (#2975,
  below).
- The run waits on `undo_request:tree` behind a timer to the latest
  admitted bound, plus one second. It waits even when each admitted token
  settled, so a later request attaches to it. A run that admitted no token
  ends at once.
- At the close the close activity deletes the copies of each open call,
  and the run records `Expired` for it. It never runs an inverse.
- The cap of 64 compensations cuts a pass. The cut pass goes back to the
  queue by its named call, and the run continues as new. The next
  admission reads the suffix again, and a settled token keeps its status.
- A token that a status settled with a success has no step. A token that
  a status settled otherwise ends the pass. The admission returns the
  statuses of the calls of the request and of their suffixes only.
- The JSON of an admission stays within `admission_limit` of the result
  cap, at most 128 KiB (lesson a). The oldest steps of the last pass go
  first, and the pass is marked `cut`. A cut pass whose steps each
  succeeded goes back to the queue. With no room for one step, the named
  call gets `admission_too_large`, and the token stays open.
- A request names no call whose run is not an execution id, or whose call
  id is longer than 128 bytes (lesson d). A run queues at most 1024 calls,
  and one admission reads at most 64.
- The search attribute is set after the first drain. A signal at the
  cursor makes the cycle read as a replay, and a replay drops the upsert.
- `execution::list_runs_by_workflow_id` is new. It lists the runs of one
  business id, index-backed, with a Ledger profile. SQLite pages the
  existing execution list, so no SQLite query is new.
- `ROOT_RUNNING` joins the codes that leave a token open.
- V21 is proven: `root_undoable` and `token_undoable` mirror the kernel,
  and a restart admits no settled token.
- Adding `open_undos` breaks a struct literal of `AgentReport` outside the
  crate. The changelog fragment says so.

**As built (#2975).** A run can end after its inverse landed and before the
result is recorded, for example when its worker dies and an operator
terminates the run. The fold of an earlier run now reads such an attempt.

- An unfinished attempt is an `ActivityScheduled` of `agent_tool_compensate`
  with no completion, no failure and no timeout. It counts whether the
  activity started or not, because a start can be lost too.
  `kernel::count_attempt` counts the attempts of each call.
- The history does not say whether the inverse is idempotent. The token does,
  and it stays in the source run. So `admit_token` decides, and
  `kernel::token_undoable` takes the count as the earlier starts of
  `may_compensate`.
- A token with an unfinished attempt gets `InDoubt` at the admission. The run
  records it, stops the pass and never runs the inverse. The report and each
  continue-as-new input carry it with the other statuses.
- An inverse that is idempotent under the undo key is admitted again. When its
  bound passed, it gives `InDoubt`, not `Expired`, as the clock miss of the
  compensate activity does.
- A recorded status that settled the token wins over an unfinished attempt. An
  unfinished readback of a `NotLanded` is one such case.
- No query, event variant or migration is new. The recorded bytes of a run
  with no unfinished attempt do not change.

**As built (#3049).** `POST /workflows/{id}/agent-compensation` starts the
serializer on Postgres and SQLite.

- `audit::AGENT_COMPENSATION_ROUTE` names the route. It is `Mutating`, in
  `ADMIN_SCOPE_ROUTES`, and audited under `workflow.agent_answer`. Each
  backend mounts it behind its admin gate, so it needs the answer grant. A
  custom role that names the route passes.
- The route sends the same signal-with-start as `undo_tree`:
  `AllowDuplicate`, `compensation_workflow_id(root)`, the input
  `CompensationInput::new(root)` and `undo_request:tree`. The Postgres
  handler calls the checked body of the generic route,
  `signal_with_start_checked`, past its reserved-type refusal. SQLite calls
  `signal_with_start_outcome`. No generic ingress changes.
- The route decodes a `TreeUndoRequest`, stamps the audit actor as
  `requested_by` over any client value, and encodes it again.
  `reversibility::tree_request_refusal` refuses an empty request, more than
  1024 calls, and a call that `requested` would drop, with `400`
  `invalid_undo_request` (lesson d). The run keeps its own check, through
  the same `valid_call`.
- The route refuses a child root with `400` `not_root`. This fixes a gap of
  #3048: the admission accepted a child as the root. A second run per tree
  would hold a second fold, so a token could compensate twice. The
  admission now refuses a root with a parent with the open code `NOT_ROOT`,
  before `kernel::root_undoable`. That check is outside the proven kernel.
- The route takes no idempotency key and does not read the root state. A
  repeat attaches or starts fresh, and the fold settles each token once. A
  live root gets `root_running` from the admission.
- The plugin installs no undo source. A plugin compensation run admits no
  token until the embedder installs one (#3046).

**As built (#3038).**

- The input is `CompensateRequest { root, call: CallRef }`. `call.exec`
  is the exec of the record. The result is `Compensated { status }`, a
  struct, so a later field such as an authorization request is additive.
- `AgentHarness::compensate_call_with_starts(forward, token, ...)` holds
  the checks and the inverse. The source reader passes the recorded
  request and token. `tool_compensate_with_starts` is the activity body.
  It reads through a crate-private finder that #3046 installs. With none,
  it gives `undo_source_missing`.
- The checks run in this order: version, target cap, opt-in, key,
  mandate, `compensates()` without the workspace, effect, labels, clock.
  The effect check refuses a tool above `rev.scope`, outside
  `allowed_effects` or `probe_effects`, or a write in a read-only run.
- The inverse is idempotent only when its token says so:
  `UndoToken::with_idempotent_inverse`, a serde-default field. A token
  of an old tool reads `false`, which is the strict reading.
- A refusal after an earlier start gives `InDoubt`, as `refused_path`
  does for a forward call. A clock miss is one such refusal.
- A tool error of kind `Refused` gives `Refused { code: "tool_refused" }`.
  A tool status `Refused` keeps no tool code, and a tool status `Unknown`
  reads `InDoubt`. Each other error and a timeout go through
  `after_failure`.
- `rerun_in_doubt` does not reach the compensate guard. It is a forward
  setting.
- `kernel::settles` decides which statuses settle a token. All settle
  except `undo_source_missing`, `source_unreadable` and
  `NeedsAuthorization`. The tool asks before it acts, by contract, so a
  re-run after an answer is a new activity (V13). `Unknown` settles.
- `kernel::fold_token` never goes back. So the fold over every earlier
  run, or the fold that a continue-as-new carries, gives one answer. A
  reset fork that lost a later status cannot reopen a token, provided
  the fold reads the source run of the reset. That read is #3048 work.
- The activity policy is `exponential(3, 1s)`. A token that is not
  idempotent never returns a retryable error, so it never retries. A
  per-call override (`execute_activity_raw_with_opts`) is not needed.
- The inverse budget keeps the cancel grace and the report reserve, as
  the reconcile does. A hung inverse ends inside its deadline.
- Each `Compensated` is at most 64 bytes, the outcome envelope.

**Undo window (#3033).**

```rust
pub const DEFAULT_UNDO_WINDOW: Duration = Duration::from_hours(24);
pub const MAX_UNDO_WINDOW: Duration = Duration::from_hours(720);
impl AgentHarness {
    #[must_use]
    pub const fn undo_window(mut self, window: Duration) -> Self
}
```

- The window W counts from the call, not from the run end.
  `agent_tool_capture` gives the tool `ctx.undo_deadline = capture clock +
  W`.
- `agent_tool_effect` sets `valid_until = min(tool value, effect clock +
  W)`. A `Reconciled::Landed` token gets the same clamp on the clock of the
  reconcile activity (#3011).
- The value is recorded in `ActivityCompleted.output`, and replay reads it
  there. The activity reads W through `harness(ctx)`, never from workflow
  code.
- A `Remote` expiry is set at capture, before the run end is known. The run
  end is not in history, and retention deletes it. So the call is the
  anchor.
- With one W per worker, expiry follows call order. That keeps the
  newest-first stop sound.
- The setter cuts a value above `MAX_UNDO_WINDOW` down to the cap. The
  startup lint lists the cut. A non-zero value below one hour is kept, and
  it fails closed.
- `undo_window(Duration::ZERO)` turns off every non-workspace token, live
  and post-terminal. The hub class clamp stays, so no token gets the C role.
  Workspace undo does not change.
- If a deploy moves W to zero between the gate and the effect, the effect
  refuses the token. That takes the no-token violation path (R19) and fails
  closed.
- Only `AgentHarness` sets W. A later profile, task or manifest window may
  only lower it, as a `min` with the harness value. It would be an additive
  `Option<u64>` with `serde(default, skip_serializing_if =
  "Option::is_none")`.
- A deploy changes only the tokens minted after it.
- A workspace token takes no window. It ends at the op `retain`, with no
  clock ([K7][hk]).
- In a live run, the registry drops a token at `valid_until`. A `tool_undo`
  on it gives `Expired`.
- `Expired` is final for that token, and it is not a success. The
  newest-first pass stops there, and older tokens of the tree stay.
- A later request after `close_by` starts a fresh run under
  `AllowDuplicate`. Its admission re-reads the earlier statuses.
- From `valid_until` on, `rev_at` reads `Irreversible` (V24).
- No `CompensationStatus` is new. An `Expired` counter follows the replay
  suppression of `reversibility::metrics`.
- W is read only by `agent_tool_capture`, `agent_tool_effect`, the
  reconcile check, `agent_tool_compensate` and the opted-in model-turn
  clamp. So a run that is `Off` or does not opt in records the same bytes.
- `close_by` is a timestamp in `agent_compensation` history, not payload.
  So the run still holds refs and codes only.

Retention has no pin ([K7][hk]). The worker cannot read
`RetentionConfig`, and a deleted source gives `Expired`. So the operator
keeps the history retention at W or longer for these:

- the source workflow type;
- `agent_compensation`;
- each tenant override that can match either of them. A tenant override
  wins over a type override.

A restart that cannot see the earlier statuses of a failed
`agent_compensation` run could run an unfenced inverse twice. Retention
counts from close, and a compensation run closes after the forward call.
So retention of W or longer is enough. A legal hold extends retention, never
the window.

**Principal.** Compensation runs under the forward's recorded
`ToolCallRequest.principal`, never a wider grant. When `compensate` raises
`authorization_required`:

- a live run that can wait, or a post-terminal undo that a person asked for,
  parks on `undo_authorization:{call_ref}:{wait}`, bounded by
  `MAX_AUTHORIZATION_WAITS`;
- an unattended trigger records `NeedsAuthorization` with capability residue
  and escalates.

`undo_authorization:` is a reserved signal namespace too
([hub section 1.6][h16]). Of the management API routes, only the
`authorization` answer routes deliver its `AuthorizationAnswer`.

**As built (#3050).** A compensation that needs the user to connect an
account parks, or records `NeedsAuthorization`. No route and no recorded
type is new.

- The signal name is `undo_authorization_name(call, wait)`. Its call ref is
  `{exec}:{step}:{call_id}`, for a live run and for a post-terminal run.
  This replaces the `{round}:{position}:{call_id}` ref of "As built
  (#3035)". The harness knows only the `CallRef`, and it builds the name.
- `CompensateRequest` takes an optional `UndoPark { waits, timeout_secs }`.
  Only a caller that a person can answer sets it. An unattended request
  writes no field, so its bytes do not change.
- `Compensated` takes `parked`, a serde-default flag. A parked result is
  55 bytes, inside `MAX_COMPENSATED_BYTES` (lesson a). It holds no request
  and no end user.
- The harness sends the notice itself. It builds `ParkedAuthorization`
  from the recorded forward call: its run id, session and principal. The
  activity names the run that waits from its own context, never from its
  input. So no history copies the request, the reason or the end user. The
  notice goes out only when the request has an `UndoPark`, the kernel
  `ask_step` lets it wait, and `AuthorizationRequest::checked` passes. A
  failed notice still parks, as for a forward call.
- The input refuses an unknown field, so a request cannot name a principal
  or a signal.
- A live run parks when `ask_step(waits, can_wait)` waits, with the
  `can_wait` rule of a forward call: no probe, and not unattended. It asks
  `authorization_gate`, then waits through `await_answer`, the wait half of
  `await_authorization`. A durable agent also races an interrupt. An
  interrupt marks the op as interrupted.
- A post-terminal run parks for a named call that a request with a
  `requested_by` named. The route stamps one. An engine call through
  `undo_tree` with no actor is unattended. The run carries the marks in
  `CompensationInput.attended`, within the bound of its queue. It waits
  with `receive_signal_timeout` for `DEFAULT_AUTHORIZATION_TIMEOUT_SECS`.
  It does not ask `authorization_gate`, because the workflow type is new.
- `Connected` runs the inverse again on a new activity, with
  `ToolContext.authorization_waits` one higher. The tool asks before it
  acts, so `earlier_starts` is 0 and `may_compensate` admits it (V13).
- Each other end records `NeedsAuthorization`. That status leaves the
  token open, so a later request compensates it. The harness logs the
  ask at `warn` for a person. That is the escalation, and the open token
  is the capability residue.
- The readback of issue #3042 stays unattended.
- An undo wait is not a forward connect wait. `pending_authorizations`
  reads the notice activity of a run, so it does not list an undo wait.
  The app reads the notice from its `Delivery` instead.

The post-terminal route needs the answer grant of [hub section 1.6][h16].
It joins `CLASSIFIED_ROUTES` as `Mutating`, so a custom role can name it.
It joins `ADMIN_SCOPE_ROUTES`, so the `mutate` scope does not reach it. It
records `requested_by` from the audit actor. It joins the SQLite router too,
under `require_harvest_admin`, as the answer routes do. It writes one
`workflow.agent_answer` audit row. The compensation's
`ToolEffect` must not exceed the forward's.

**Erasure.** Inline before-images and tokens live in
`ActivityCompleted.output`. `erase.rs` already tombstones that field, and
the payload codec encrypts it. Marker and signal names carry only `step` and
`call_id`.

A remote before-image is a copy of personal data in a third-party system.
Harvest erasure does not reach it, so the design bounds its life:

- Each `Remote` before-image carries an expiry no later than the token's
  `valid_until`.
- A `discard_before_image` step deletes the copy. It runs on compensation,
  on expiry and on erasure of the source execution, under a fixed hook.
- A tool whose target does not itself delete the copy at `expires_at` may
  not use `Remote`. Its class is capped at `Residue` (#3033).
- Capture refuses an expiry later than `ctx.undo_deadline` as `NoEffect`.
  A token whose `Remote` expiry is later than its `valid_until` gets no C
  role and counts a violation.

**As built (#3047).** The window and the erasure hook ship. No other
ticket built the window of #3033, so this one does.

- `DEFAULT_UNDO_WINDOW` (24 h), `MAX_UNDO_WINDOW` (720 h) and
  `AgentHarness::undo_window` ship. The setter is not `const`, because it
  logs a warning when it cuts a value to the cap.
- That warning is the only report of a cut window. The startup lint lists
  no cut, and no `Expired` counter ships. Each `Expired` status still goes
  to the history and to the report of its run. A later ticket can add the
  lint finding and the counter.
- `agent_tool_capture` sets `ctx.undo_deadline`. A window of zero gives
  `None`, so each `Remote` copy is late.
- `agent_tool_effect` and `agent_tool_reconcile` clamp each token with the
  kernel function `undo_valid_until`. A window of zero drops the token.
  A token whose copy outlives the bound is dropped with the new
  `Violation::LateExpiry`.
- The capture refuses a late copy as `capture_late_expiry`. The record
  asks for a violation there too. A refused capture records no outcome, so
  no violation counts yet.
- A copy from a tool whose `Tool::discards_before_image` is false caps the
  class at `Residue`.
- `Tool::discard_before_image` deletes one copy under the context of the
  recorded call, so the principal is the recorded one. The default
  refuses. Each delete runs inside the stage budget, at most
  `DISCARD_TIMEOUT` (30 s), so it keeps the cancel grace.
- The harness deletes a copy that no record names: a refused capture, and
  a token that the clamp or the result cap dropped. An expired copy is
  skipped, because its target already deleted it.
- `agent_tool_compensate` deletes the copies of the call when the status
  settles the token: the copy of its capture and the copy of its token. A
  locator names one copy, and the later expiry wins.
- The engine adds `erase::ErasureHook` and `register_erasure_hook`. The
  three Postgres entry points run each hook for each execution node,
  before the tombstone, inside the erase transaction. The hook gets the
  connection and the execution id only.
- A copy that a hook cannot delete is an `EraseFailure` of its node, and
  the erasure goes on. A hook error fails the whole erasure, and no
  Harvest row changes. A remote delete for an earlier node stays done, so
  a retry is safe and finds fewer copies (review fix).
- `postgres::Discards` is the hook of the agent crate. It reads the
  history through the erase connection, then deletes each recorded copy
  through its tool. A tool that the harness does not hold leaves a failure
  that names the locator and the expiry.
- A history or an activity that does not decode is one failure, and the
  scan goes on. So a payload under another codec never blocks the erasure
  of the Harvest copies, and one unreadable activity hides no other copy.
- The hooks are process-wide. A process that serves the erase route must
  register `Discards`. The plugin does not register it yet.
- SQLite has no erasure, so it has no hook.
- No migration, no new query and no new `WorkflowEvent` variant. A run
  that does not opt in records the same bytes.

**As built (review fixes, #3052).** The review of phase 3 found these
defects. Each fix has a test that failed before it.

- An execution id has more than one spelling. The fold, the admission and
  the workflow input now key each call on `compensation::canonical`, so a
  second spelling never reopens a settled token.
- A compensate that failed or timed out for good, or whose payload broke
  a cap, records `InDoubt`. The compensation run no longer fails on it,
  and a later admission reads `ActivityTimedOut` as a failure.
- A compensate request of a `NotLanded` wait sets `readback_follows`. The
  activity then keeps the remote copies of the token, because the queued
  readback can still find the write. The field is absent from the bytes
  when it is false.
- A tool token counts only when `token_holds` accepts it at the effect
  key. A token that claims a remote fence counts only when the fence
  equals `sent_fence`. A token that fails either check is dropped, and the
  run reports `Violation::TokenRefused`.
- A `KeyedCreate` fence counts only for an `IfAbsent` at the forward key
  itself, not at a longer name that holds the key.
- A compensating tool that `undo_window(ZERO)` clamps to `Irreversible`
  claims no undo, so the lift reports no R19 violation for it.
- The discard scan groups recorded copies per call, not per tool name. So
  each copy keeps the principal of its own call.
- The plugin route starts the compensation run on the queue of the root.
- After its close, the compensation workflow drains the request channel
  once more. A request that came during the close reopens the run, so no
  request is lost. A signal that queues nothing restarts the wait timer.
- An undo in a unit anchors in the open unit only. A name of a committed
  unit gets the `unit_committed` note, and end compensation reads the open
  unit only.
- A reset or fork copy reads its own events only, after the last
  `WorkflowForked` marker. A token that exists only in the copied part is
  refused with `copied_token`. So a copy never compensates an effect of
  its source run. A copy with a recorded fork or an overridden effect
  result has no own token.
- The erasure hook module is inlined in `erase.rs`, so the core module
  count of the SQLite feasibility guard holds.
- The effect activity dropped the `residue` and the `irreversible`
  effects of `Executed`. `EffectExtras` now carries both onto
  `ToolOutcome`, on the post-execute discard too, because the tool ran.
  A reported irreversible effect survives each compensation. So the
  recorder raises the live class to `Irreversible`, and the fold reads
  the call as P, token or not. A reported residue raises a `Clean` class
  to `Residue`. The raise never lowers a class. It comes before the
  result cap. A raised class above the bound breaks it, as any live
  excess does. The fold of a captured call replaces the class with the
  accepted class (V23). So `fold_accepted` applies the same raise after
  that. An enforced precondition proves the prior state, not that
  nothing escaped. Both raises read only whether a report is there. The
  workflow still never branches on a code. `fit_recorded` cuts a report
  over one result share to one entry of each list, with an empty code.
  It cuts any report so before the token and the class, so the fold
  keeps its floor. The tests are
  `the_effect_records_the_residue_and_the_irreversible_effects_of_the_tool`,
  `a_reported_irreversible_effect_keeps_the_call_a_pivot` and
  `an_outcome_with_a_report_fits_the_result_cap`.
- The post-terminal run did not set `readback_follows`. So an unfenced
  `NotLanded` deleted its remote copies at once, and no readback ran. A
  delayed forward could then land and stay. Each first compensate of
  `agent_compensation` now sets the flag, as a live undo does. The
  harness reports the kept copies in `Compensated::readback`, so the run
  reads a target again exactly when its copies stay. After the passes of
  an admission the run waits one durable timer, then compensates each
  such token again. The wait is `READBACK_SECS`, as in a live undo. One
  timer serves each due token, so a sooner bound never shortens it. A
  shorter wait would read the other targets before a late landing. The
  harness gives `Expired` after the bound, so a readback that the wait
  takes past a bound runs nothing. Only when each bound has passed is
  the wait zero. The readback runs before
  the next request, a continue-as-new and the close, so no input carries
  it. The fold keeps the status that settled the token (V20), and the
  admission reads the readback of a history the same way.
  `CompensationReport.readbacks` holds the status of each readback. The
  tests are `an_unfenced_not_landed_reads_back_before_the_close`,
  `a_fenced_not_landed_reads_nothing_back` and
  `the_readback_waits_inside_the_undo_window`.

Known limit (V22 across runs). V22 holds within one run. A tree has one
serializer, but it compensates the runs of the tree in the order that their
requests arrive. A fan-out of children, or a parent and a child, can then
compensate an older effect of one run before a newer effect of another. A
later ticket can order the calls of a tree by their landing time.

Decision (Shadow mode). `Shadow` only records, as the hub plan says. A
`Shadow` run still asks the phase 3 patch in the same place, so replay
stays deterministic. The patch acts only under `Enforce`
(`RevRun::acts`, issue #3052):

- A `Shadow` run schedules no capture. So a capture that would fail
  refuses nothing.
- A `Shadow` call takes the plain path of phase 2. Its request holds no
  precondition and no undo intent, so it mints no token.
- A `Shadow` run keeps no registry. So end compensation, the readback and a
  live `tool_undo` never act. The run reads no undo signal, as a run with
  no opt-in does. A post-terminal undo finds no token and gives
  `no_token`.
- A `Shadow` run reads its classes under the clamp, as under phase 2. The
  model turn then lists no captures and no compensating calls. The lift
  holds only where a token holds the undo. A lifted bound with no token
  would count an R19 violation and demote the tool. A durable agent keeps
  a demotion, so it would gate the tool in a later `Enforce` op.

So the `Shadow` counters of phase 3 equal those of phase 2. They do not
preview the lift. No counter counts a would-be compensation, because a
`Shadow` run holds no token to count. The tests of each acting path run
under `Enforce`, which phase 2 allows as a ceiling.

**As built (durable op readback, #3105).** A live undo in a durable op
queued its readback, but the op never ran it. `run_segment_as` folded the
tree and dropped the queue. So a late forward could land after the undo
and stay. The fix has these parts:

- `DueReadbacks::take` takes the queue out of the registry before
  `fold_segment`. A transient field of the state keeps it until the op
  ends. It is not serialized, so no snapshot holds it. A `Mutex` in
  `AgentRun` would hide a write from harvest-verify.
- `AgentRun::handle` runs the readbacks after the op. So the peer reply
  and the delivery do not wait 1260 s. A peer sender waits 600 s by
  default, so a wait before the reply would time it out.
- The snapshot of the state and the checkpoint come after the readback.
  An op that arrives during the wait stays in the inbox.
- An interrupt during the wait stops no readback. The next op drops the
  interrupt.
- A failed op runs its readbacks too. A failed `agent_loop` run ends, but
  a durable agent lives on, so the late forward can still land.
- The run end of `drive_tree` uses the same `DueReadbacks` and
  `readbacks`.
- It acts only under `Enforce` with the phase 3 patch (`RevRun::acts`).
- The wait is `READBACK_SECS`, as at a run end. One timer serves each
  readback of the op. The harness gives `Expired` after the bound of a
  token, so the readback stays inside the undo window. The harness reads
  the real clock, so a test of a bound that passes during the wait would
  need a real wait. The harness tests cover `Expired`.
- It adds no `WorkflowEvent` and no migration. Phase 3 is not in a
  release, so the new timer needs no versioning patch.

The tests are in `reversibility::op_readback_tests`.

### 5.5 Memory compensation and legacy keys

The memory store tool row of the [phase 0 built-in
declarations][p0-builtins] is `Residue`, and `Irreversible` until phase 3.
Its role is R until phase 3, then C. The `swarm_claim` row is `Residue`, and
`Irreversible` until phase 3.

**Memory compensation (phase 3).**

- `apply_op` treats an `add` of text that is already present as a silent
  no-op (`memory.rs:163-166`). So the forward call records whether it
  appended.
- It returns a token only when it appended. A no-op `add` returns
  `Inverse::Discard`, and its compensation status is `AlreadyRestored`.
- The compensation of `add` removes the entry only under a guard that this
  effect key appended it. A per-entry writer key carries that fact. The text
  alone is no guard, because an earlier run can hold the same text.
- `replace` and `remove` compensate by restoring the captured old entry
  (`memory.rs:158-203`). The restore puts back the captured flow labels with
  the text, because an edit must never drop a label.
- A tracked `replace` onto the text of another entry is refused. The
  writer key is held per text, so the edit would take the writer of the
  other entry, and an undo of that entry could then leave it behind.
  The inverse has the same guard: the undo of a `replace` whose old text
  another entry now holds gives `Conflict`.
- Until phase 3 ships, the harness clamps the tool to `Irreversible`.

**Legacy keys.** The memory store dedupes on `EditKey::for_call`, and the
swarm board stamps `call_key` on each write. Both keep that legacy key in v1
([section 5.2](#52-effect-keys-and-legacy-keys)). The memory and swarm
compensations look up an entry by the legacy key, not by `effect_key()`.

**As built (#3051).** The memory store tool and `swarm_claim` compensate.
The class clamp still holds until #3052, so each of them stays P or R in a
unit. No migration, no new query and no new `WorkflowEvent` variant.

- `MemoryBlock` takes `writers`, the legacy key of the tracked edit that
  wrote each entry, by entry text. It is serde-default and skipped when
  empty. Only a tracked edit sets one. An untracked edit drops the writer
  of each text that it removes, so a stale writer never guards an undo.
- `MemoryStore` takes three provided methods. `compensates()` is `false`
  by default. `apply_tracked` applies an edit with `apply_tracked_op` and
  returns a `Tracked` with its `MemoryUndo`. Its default calls
  `apply_labelled` and returns no undo. `undo_edit` applies `undo_op` once
  for an undo key. Its default refuses. `InMemoryMemoryStore` and
  `DbMemoryStore`, so the SQLite and Postgres stores, implement all three.
  `MemoryTool::compensates()` returns the value of its store.
- `MemoryTool::execute_effect` runs the tracked edit under the legacy
  `EditKey::for_call`. An `add` that changed nothing returns a token with
  `Inverse::Discard`, whose compensation is `AlreadyRestored`. Every other
  change returns `Inverse::Native` with its `MemoryUndo`. The undo of a
  `replace` or a `remove` holds the old entry: its text, labels, writer
  and place. The token sits in the erased output of the effect, so an
  erasure reaches the old text. The plain `execute` stays untracked, so a
  run with no opt-in writes the same bytes.
- `MemoryTool::compensate` recomputes the legacy key from the forward call
  that `ctx` names. It never reads a key from the token. The store applies
  the undo once for `EditKey(ctx.compensation_key())`, so the inverse is
  idempotent. An `ah1u-` key holds no `:`, so it never equals a legacy key.
- The undo of an `add` removes only the entry that carries the legacy key.
  With no such entry, it is `AlreadyRestored`. The undo of a `replace` puts
  the old entry back in place of the entry that carries the key. The undo
  of a `remove` puts the old entry back at its place. A text that is back
  already gives `AlreadyRestored`.
- A clear moves the scope generation on. The undo of a `replace` or a
  `remove` after a clear gives `Conflict`, so it never brings back text
  that a reset or an erasure removed. So does an old entry that no longer
  fits the size limit.
- A no-op `add` still adds the labels of its run to the entry, as before.
  Its undo keeps them, because an undo never drops a label.
- A re-run reads the stored key. The store keeps whether a tracked `add`
  appended with its key, so the re-run returns the same change. A key that
  an old worker or an untracked write stored holds no such fact. So does
  the key of a `replace` or a `remove`, whose old entry lives only in the
  token. Such a re-run writes nothing and returns no token, which fails
  closed. The store never keeps an old text outside the token, so a removed
  entry does not stay in the store.
- A token over the result share is dropped by `fit_recorded`, and the edit
  stays with no undo (lesson a).
- `swarm_claim` returns a token from `execute_effect`. A claim that took
  the item holds `Inverse::Native` with the item and the epoch. A claim
  that kept an older claim, or that took nothing, holds `Inverse::Discard`,
  so its undo never touches the older claim.
- A claim stamps no key on the board. Its epoch is its key, because the
  board moves the epoch on at each new claim. The compensation releases
  the claim at that epoch, as the member of the forward session. The fence
  matches holder and epoch, so it never releases an older or a later
  claim. A refused fence gives `AlreadyRestored`. The inverse is
  idempotent. A claim is not idempotent, so no re-run reaches it after an
  earlier start (V11).
- `swarm_claim` uses the workspace. The harness check of #3038 refused a
  workspace tool. It now refuses only a tool that does not compensate. The
  token of a workspace tool covers its target outside the workspace. The
  registry undoes its files by the head move of #3043, and only after the
  token status is a success.
- The other swarm tools keep no token, because `compensates()` is false
  for each of them.

**As built (#3052).** The class clamp lifts. No migration, no new query,
no new `WorkflowEvent` variant and no new patch.

- `kernel::lift(class, verified, compensable)` is the clamp of the
  `verified || compensable` basis. The recorder applies it only in an
  `Enforce` run that passed the `agent_reversibility_compensation` patch,
  on a worker whose undo window is above zero. Any other run keeps the
  clamp, so a run with no opt-in records the same bytes. A window of zero keeps the
  clamp too, because no token outside the workspace can exist.
- A compensable target outside the workspace that is not
  `HarnessVerified` is `Clean` only with a remote fence that its capture
  binds (`fenced_class`). Otherwise it records `Residue`.
- A kept class below `Irreversible` is a C step. The recorder then clears
  its R eligibility, so the memory store tool leaves the trusted R list on
  a store that compensates. On a store whose `compensates()` is false the
  tool keeps the clamp and the role R. Phase 1 record row 5 keeps that
  case. `swarm_claim` records `Residue` and C. The table test
  `native_builtin_declarations` pins the lifted class and role of each
  built-in.
- The readers of a recorded class do not clamp it again in a lifted run:
  the table cell (`kernel::gated_in`), the unit gate and the fold
  (`kernel::role_in`), the refusal and the run rules. The fold reads a
  token as the undo of the call, so a C step that returns no token is a
  violation (R19). Phase 1 record row 7 holds both halves.
- R19 also binds a tool that the lift did not keep. Its recorded class is
  `Irreversible`, and `declared` keeps a class below it. A call of it that
  ran with no error and no token is a violation (`landing::claims_undo`).
  A read changes nothing, and a trusted R call holds its role by retry, so
  neither claims an undo. So the memory store tool on a store that does not
  compensate is no violation. An `FnTool` that declares `Clean` or
  `Residue` cannot compensate, so each call of it breaks its bound. The
  guide tells an app to declare `Irreversible` for it.
- V23: `kernel::accepted_class` gives the class that pivot accounting
  accepts for a captured call. Only a capture that bound an `IfMatch` or
  an `IfAbsent` precondition, on a call that ran and echoed it, lowers the
  recorded bound, and only to the captured class. `kernel::harness_verified`
  never verifies an unconfined workspace tool. `declared_class` reads it.
- V24: `kernel::rev_at(class, valid_until, t)` reads a known class as
  `Irreversible` from the bound of its token on. The compensate check of
  #3033 reads it. Verus proves both clauses in
  `formal/verus/src/agent_reversibility.rs`.
- The #2992 exemption of the marked built-ins still holds. The startup
  lint skips a built-in whose own sealed marker binds, because the table
  test pins each built-in row with its lifted class. The `clamped` lint of
  an app tool now reads the lift: a tool that compensates is not clamped.
- The phase 3 route walk is
  `only_the_undo_answer_routes_and_the_post_terminal_route_accept_an_undo`
  in `reserved_signal_namespaces/route_walk.rs`. With the generic walk it
  proves criterion 4 of [section 8](#8-acceptance-criteria). The Postgres
  route undo of #3045 now compensates a C step, so its test installs
  `postgres::Sources` as the undo source of the worker.

## 6. Replay and upgrade

- The `agent_reversibility_compensation` patch gates `agent_tool_capture`,
  `agent_tool_effect`, the registry and `tool_undo`. The workflow asks it
  only when the effective mode is not `Off`. A run that started under an
  earlier phase never schedules these commands on replay ([M5][hm]).
- `precondition` and undo intents travel only to `agent_tool_effect`. An old
  worker releases the task by capability miss, so it never runs the write
  unguarded. Past its redelivery budget, such a run fails. So the drain of
  old workers stays the liveness precondition ([M6][hm]).
- Every new field is `serde(default, skip_serializing_if)`. Every enum with
  data has a catch-all unit variant, so `Precondition`, `BeforeImage`,
  `BeforeImageRef`, `Inverse`, `Fence` and `CompensationStatus` decode an
  unknown kind.
- Capture and compensation are activities, so phase 3 adds no
  `WorkflowEvent` variant. Nothing new writes `harvest_events` ([hub section
  2.4][h24]).
- Tokens and inline before-images sit in erased payload fields. The
  compensation run holds refs and codes only. A remote before-image expires,
  and a fixed hook discards it.
- Phase 3 adds the search attribute `agent_compensation_of`.
- A phase 2 workflow drops a phase 3 `ToolOutcome.undo`, so that call is
  not compensable. A phase 2 worker refuses a `ReconcileRequest` with a
  capture. The call stays gated (#3011).

The [hub mode section][h21], the [hub patch ids][h22] and the [hub drain
precondition][h23] hold the shared rules. The [hub invariant notes][h3] list
each engine invariant.

## 7. Verus proof targets

The proofs go in `formal/verus/src/agent_reversibility.rs`. The kernel lives
in `crates/autumn-harvest-agent/src/reversibility/kernel.rs`. The [hub Verus
section][h4] states the contract regeneration and indexes every target.

| # | Target | Phase |
|---|---|---|
| V17 | The key preimage is injective over `(purpose, run_id, step, call_id)`. A forward key never equals an undo key. | 3 |
| V18 | Under a monotonic counter, the fence branch restores or deletes only at `post_version`. It bumps at `v0`. It leaves the forward precondition false in every branch. This holds for `VersionCas` and `KeyedCreate`. | 3 |
| V19 | `IfPresent` admits compensation only on a key-provenance predicate. An unknown reconcile gives P and escalation. | 3 |
| V20 | A token compensates at most once, across a re-dispatch, a retry after the inverse landed, and a restart of `agent_compensation`. A terminal status or `InDoubt` never schedules a second compensate. A token with an unfinished attempt in any earlier run is never admitted for an inverse that is not idempotent (#2975). | 3 |
| V21 | Post-terminal admission refuses a non-terminal, `CONTINUED_AS_NEW` or `MIGRATED` root, a durable-agent run, and a token of a committed unit. It also refuses a token whose `valid_until` is absent or past (#3033). | 3 |
| V22 | Compensation is newest-first within one run and stops at the first status that is not a success. No backward compensation follows a pivot. Order across the runs of a tree is a known limit, below. | 3 |
| V23 | An accepted class is at most the bound. Only a basis with an enforced precondition lowers it. A workspace tool that is not confined has no `HarnessVerified` basis. The kernel fns are `accepted_class`, `harness_verified`, `lift` and `lifted_role` (#3052). | 3 |
| V24 | `rev_at(t)` is non-decreasing in `t`. The clamp `min(tool, anchor + window)` never raises a tool's bound, and a kept `Remote` expiry is at most `valid_until` (#3033). The kernel fns are `undo_valid_until`, `remote_expiry_kept` and `rev_at` in `reversibility/kernel.rs` (#3052). | 3 |

TLA, phase 3: `formal/tla/AgentWorkspaceRetention.tla` gets the action
"head := op-start head within the op". No `retain` or `reset` attempt, a stale
one included, deletes the head or the before-image of a live in-op token.
Issue #3043 adds the action `Undo` and the invariant `BeforeImagesPresent`.

## 8. Acceptance criteria

- A compensation runs newest-first within one run, at most once per token,
  never after a pivot and never on cancellation alone. Order across the
  runs of a tree is a known limit (section 5.4, "Review fixes"). This holds across a re-dispatch and
  a restart of `agent_compensation`.
- A restore over a concurrent write ends in `Conflict` and keeps the target
  bytes.
- A `tool_undo`, `undo_authorization` or `undo_request` signal on any
  generic signal ingress is refused, and no compensation starts or resumes.
  A generic start ingress refuses `agent_compensation`.
- Of the management API routes, only the `undo` answer routes and the
  post-terminal route accept an undo, under the answer grant. Embedder
  engine calls stay open ([O30][h05]).

The [hub acceptance criteria][h5] hold the shared rows, such as
byte-identical histories for a run with no opt-in.

## 9. Tests

| File | Case | Phase |
|---|---|---|
| `crates/autumn-harvest-agent/src/reversibility/` unit tests | A window above `MAX_UNDO_WINDOW` is cut to it. Zero and small values are kept (#3033). It is in `discard_tests.rs`, with the clamp of `valid_until` (#3047). | 3 |
| same | `("r", 2, "3:c")` and `("r:2", 3, "c")` both join naively to `"r:2:3:c"`, and their forward keys differ. `fwd("x#undo")` differs from `undo("x")`. | 3 |
| same | An unknown `Precondition`, `BeforeImageRef` or `Inverse` kind decodes to its catch-all. An `UndoToken` with an unknown `v` decodes, and `compensate` gives `Unsupported`. | 3 |
| same | A tool-written token in `Reconciled::Landed` with a wrong key is refused and does not set the C role (#3011). | 3 |
| `crates/autumn-harvest-agent/tests/agent_reversibility.rs` | An old fleet without `agent_tool_effect` never runs a request with a precondition. | 3 |
| same | Capture, a concurrent write, then execute: `If-Match v0` fails, and the outcome is `NoEffect`. | 3 |
| same | Forward, a concurrent write, then undo: `Conflict`, and the target bytes stay. | 3 |
| same | A `KeyedCreate` tool with an unknown outcome: a lookup at the key name finds it, and delete-with-reservation makes a zombie create fail. | 3 |
| same | An eventually consistent placement returns `Unknowable`, never `NotLanded`. | 3 |
| same | A missing echo on a capture-lowered call halts the run with a violation. | 3 |
| same | A post-terminal undo with the source erased mid-request returns `Erased`. The compensation history holds no source payload. | 3 |
| same | A child token whose root or ancestor is erased gives `Erased`, while the child on another shard is not erased. A ref outside the tree of `root` gives `Refused { code: "not_in_tree" }` (#3034). The chain cases are in `reversibility/source_tests.rs`. A real ref outside the tree is in `agent_reversibility.rs` mod `undo_source` and `agent_reversibility_postgres.rs` (#3046). | 3 |
| same | A source read with identity codecs over encrypted rows gives `Refused { code: "source_unreadable" }`. No inverse runs, and the token stays `Open`. A later request compensates on a new activity (#3034). It is in `agent_reversibility_postgres.rs` (#3046). | 3 |
| same | A token past `valid_until` gives `Expired`, `compensate` never runs, and older tokens stay. A clock miss after an earlier start gives `InDoubt` (#3033). | 3 |
| same | A tool `valid_until` later than the window is lowered. An earlier one is kept (#3033). | 3 |
| same | A `Remote` expiry later than `undo_deadline` at capture gives `NoEffect` with a violation. A token whose `Remote` expiry is later than its `valid_until` gets no C role, with a violation (#3033). The capture refusal and the dropped token are in `reversibility/discard_tests.rs`. `agent_reversibility.rs` mod `remote_copy` proves that the refused copy is deleted (#3047). | 3 |
| `crates/autumn-harvest-agent/tests/agent_reversibility_postgres.rs` | A Postgres erasure discards the `Remote` image of the run. A compensation discards the copy of its call. A hook that cannot delete a copy reports it, and the events are still scrubbed (#3047). | 3 |
| `crates/autumn-harvest/tests/integration/erasure_hook_db_tests.rs` | Each of the three erase entry points runs the hook for each node before its tombstone. A hook error fails the erasure, and no Harvest row changes. A remote copy that a hook deleted for an earlier node stays deleted (#3047). | 3 |
| `crates/autumn-harvest-agent/tests/agent_reversibility.rs` | `undo_window(ZERO)` keeps the clamp and mints no non-workspace token. A workspace suffix undo still works (#3033). | 3 |
| same | A source deleted by retention gives `Expired`. An erased source gives `Erased`, before any clock check (#3033). | 3 |
| same | `agent_compensation` closes at `close_by` and discards each `Remote` copy (#3033). The close is in `reversibility/compensation_tests.rs` (#3048). | 3 |
| same | Admission refuses a post-terminal undo for a durable-agent run, a `CONTINUED_AS_NEW` root and a committed unit. It is in mod `compensation_run`, with an erased source (#3048). | 3 |
| same | Two concurrent undo requests for one tree attach to one run, newest-first. The run continues as new after 64 compensations. The attach is in mod `compensation_run`. The C-step cases are in `reversibility/compensation_tests.rs` (#3048). | 3 |
| same | The compensation run fails, and a person restarts it. No token compensates twice. A transport error after the inverse landed gives `InDoubt`, with no retry. A compensate that failed or timed out for good records `InDoubt` in the run, and a later admission reads it the same way. The fold cases are in `reversibility/compensation.rs` (review fix). | 3 |
| same | The worker dies after the inverse landed, and the run ends with no recorded result. The restart gives `InDoubt`, and the inverse ran once. An idempotent inverse runs again. The SQLite cases are in `reversibility/compensation_tests.rs`, and the Postgres case is in `agent_reversibility_postgres.rs` (#2975). | 3 |
| same | Each spelling of one execution id names one call, so a second spelling never reopens a settled token. A reset or fork copy refuses each token that it copied with `copied_token` (review fix, `reversibility/compensation.rs` and `reversibility/source_tests.rs`). | 3 |
| same | A live undo appends the fixed-text note, and the model reads it before the next turn. | 3 |
| same | A memory `add` of text that is already there returns `Inverse::Discard`. Its undo leaves the older entry in place. A `replace` and a `remove` restore the text with its labels. A claim undo releases only its own epoch, and a kept claim keeps the older claim. A re-run matches by legacy key. These are in mod `legacy_keys`, with the store suite cases in `tests/agent_stores_suite/mod.rs` on SQLite and Postgres (#3051). | 3 |
| same | A `KeyedCreate` forward, a concurrent edit of the object, then undo: `Conflict`, and the object stays. | 3 |
| same | `compensate` raises `authorization_required`: an attended run waits on `undo_authorization:*`; an unattended trigger records `NeedsAuthorization`. Both use the forward principal. The activity half is in mod `undo_authorization`. The workflow waits are in `reversibility/authorization_tests.rs`, because a workflow C step needs the `Confined` basis under the class clamp (#3050). | 3 |
| `crates/autumn-harvest-plugin/tests/reserved_signal_namespaces.rs` | A live `tool_undo` on the generic signal route and on the by-id signal route each gets `403`. No compensation runs, and the registry is unchanged. | 3 |
| same | The same `tool_undo` through the `undo` answer route compensates. The recorded payload carries `requested_by` from the actor. | 3 |
| same | A generic start of `agent_compensation`, a signal-with-start of `agent_compensation:<root>` and a fork of an `agent_compensation` run with a new input each get `403` `reserved_workflow_type`. No compensation starts. A fork and a rerun of a live compensation run get the same `403` (#3049). | 3 |
| same | An `undo_request:tree` signal on the generic signal route, on the by-id signal route and through signal-with-start each gets `403`. No compensation starts or resumes. | 3 |
| same | The `undo` and `authorization` answer routes each refuse an `undo_request:` name with `400`. | 3 |
| `crates/autumn-harvest-plugin/tests/reserved_signal_namespaces/compensation.rs` | The post-terminal route needs the grant, refuses a malformed, unknown or child root and a bad request, starts one run per tree on the queue of the root, stamps the actor, and writes one audit row per request. A generic forge never reaches the run (#3049, review fix). | 3 |
| `crates/autumn-harvest-plugin/tests/sqlite_plugin.rs` | The SQLite post-terminal route starts a compensation. A SQLite generic start of `agent_compensation` gets `403`. It is in `sqlite_plugin/reserved_parity.rs` (#3049). | 3 |
| same | A forged `undo_authorization` `Connected` on each generic route gets `403`. The compensation stays parked. It is in `sqlite_plugin/reserved_parity.rs`, over a stand-in run that parks on the name. The `authorization` route resumes it (#3050). | 3 |
| same | The post-terminal route refuses a caller with the `mutate` scope, and admits a custom role that names it. The role case is the shared check `the_compensation_route_needs_the_answer_grant` of `tests/support/role_contract.rs`, run on both backends (#3049). | 3 |
| same | `state0 → do → undo → state0` for each `Clean` built-in that the workflow runs: state memory, `save_progress`, `schedule_followup` and an inline `delegate`. A second undo of the call gets `AlreadyRestored`, and strict replay passes (#3044). The no-network microVM sandbox row is in `agent_workspace.rs`. | 3 |
| `crates/autumn-harvest-agent/tests/crash_resume.rs` | A crash after the remote write: reconcile finds the key stamp, and compensation restores once across replays. A crash before the write: the fencing write bumps the version, and a delayed zombie fails. | 3 |
| `crates/autumn-harvest-agent/tests/agent_workspace.rs` | A suffix undo of three calls is one head move. The workflow refuses a non-tail single undo. After `retain` the undo returns `Expired`. A stale `retain` of op N-1 after a restore deletes nothing live. A second undo of a restored sandbox call gets `AlreadyRestored` (#3044). | 3 |
| conformance kit for tools: `crates/autumn-harvest-agent/src/reversibility/conformance.rs`, cases in `crates/autumn-harvest-agent/tests/agent_reversibility.rs` mod `conformance` (#3040) | Each compiled-in tool that declares `VersionCas` or `KeyedCreate` passes a concurrent-write case. The startup lint lists a lowering tool without one. | 3 |

The [phase 0 record][p0-tests] holds the rest of the two kernel unit test
rows. They test each kernel function over its full input space, and the
`Reversibility` and `OutcomeKind` catch-alls. The [phase 1 record][p1-tests] holds the
two rows marked `1, 3`. One is the violation row: an `FnTool` that declares
`Residue` and returns no token. The other is the refusal of a suffix undo
with `unit_committed` after a memory write commits the unit.

## 10. Gate and what it ships

- Ships: the keys, `compensates`, `captures`, `classify`, `execute_effect`
  and `compensate`. The class clamp of the [hub two-axes section][h11]
  lifts.
- Ships: `agent_tool_capture`, `agent_tool_effect`, preconditions, fences
  and `IfPresent`.
- Ships: the registry, `tool_undo` and the workspace suffix undo.
- Ships: `agent_compensation`, the sealed `UndoSource` with its Postgres
  and SQLite readers, `AgentHarness::undo_source`, and
  `undo_authorization`.
- Ships: `AgentHarness::undo_window`, `ToolContext.undo_deadline` and
  `UndoToken::with_valid_until`.
- Ships: the `undo` answer routes with the decode of the undo request, and
  the post-terminal route, on both backends. `agent_compensation` is
  already in `RESERVED_WORKFLOW_TYPES`: the reserved-namespace fix put it
  there before this phase. The name builders of `tool_undo`,
  `undo_authorization` and `undo_request` join the prefix test of
  [hub section 1.6][h16].
- Ships: the memory and swarm compensations, keyed by their legacy keys.
- Gate: V17 to V24, a TLC run of `AgentWorkspaceRetention.tla` and the phase
  3 rows of [section 9](#9-tests).
- Risk retired: real compensation, ordered by the saga rule.

Phase 3 also passes the audits of the [hub phased plan][h61].

Status (#3052): the gate closes. V17 to V24 verify, and the phase 3 rows of
[section 9](#9-tests) pass. V22 holds within one run. The review fixes in
section 5.4 narrow it and list the order across runs as a known limit. The hub phase index reads `landed`. The
[upgrade guide](../upgrading/agent-compensation.md) lists each change that
an app sees.

## 11. Open questions

The hub keeps the numbers of the open questions. This record owns these
nine.

**9.** May an operator grant run a compensation when the user's grant cannot
reach the inverse? This needs an ADR 0022 amendment. O27 rejects it for v1.

**10.** The default `undo_window` for post-terminal tokens trades storage
and erasure scope against review latency.

Answer (#3033):

- The window runs from the call, with a default of 24 hours and a cap of
  30 days. A short window fails closed, because a late undo gets `Expired`.
  A long default adds exposure that cannot be pulled back from minted
  tokens.
- 24 hours covers review on the same working day. An operator raises it from
  evidence. The 30-day cap bounds the life of a remote copy that erasure
  left behind.
- The call is the anchor, because a `Remote` expiry is set at capture. The
  run end is not in history, and retention deletes it.
- The setting is on `AgentHarness` only. Only durable agents read a profile,
  and any client fills the task of a generic start. A later setting only
  lowers it, and a tool lowers it through its token.
- Zero turns off remote tokens and keeps the class clamp. So zero can only
  narrow, and no live token on a durable agent loses its clock.
- Workspace tokens end at `retain`, because history is their fence.
- There is no retention pin, so a deleted source gives `Expired`. The worker
  cannot read the engine retention config.
- The operator keeps the retention of the source type, of
  `agent_compensation` and of each tenant override at W or longer. Otherwise
  a restart could lose the earlier statuses and run an inverse twice.
- Erasure gives `Erased` first, so the window never revives an erased
  source.
- The target enforces the `Remote` expiry, because no Harvest run is sure to
  be alive at that time.
- An expired token gives `Expired` with no tool call, and the run closes at
  `close_by`. A clock miss after an earlier start gives `InDoubt`, because
  the inverse may have landed.

Decided in #3033.

**11.** Cross-op workspace undo for durable agents, and post-terminal undo
of `agent_loop` workspace tokens, need a pin key form and TLA work.

**12.** Does `UndoSource` belong on `AgentHarness`, or is it a narrower
trait that each backend's history reader implements?

Answer (#3034): a narrow sealed trait, in an `AgentHarness` slot.

- `UndoSource` lives in `reversibility/source.rs`. Its read sits on a
  private supertrait. No code outside the crate can call or implement it.
  An app reader could return a cached copy from before an erasure, or a
  made-up principal.
- `postgres::Sources` and `sqlite::Sources` implement it. They are the
  refine readers, so no reader is new.
- `AgentHarness::undo_source` installs it in its own field, apart from
  `refine_sources`. One install never grants the other.
- The read returns the stored state, the workflow name and id, the parent
  and the decoded history. Admission needs the raw state and the name. A
  private function finds the forward call. Phase 4 reads `entry_digest`
  there, so the trait does not change.
- Postgres decodes with the worker codecs and inflates offloaded fields.
  Otherwise an offloaded token would not decode. SQLite has no codec.
- The reader keeps no cache and never writes. So `harvest_events` gains no
  rewriter.
- `holds_tombstone` moves out of the `eval` module. The compensator and
  `eval::task_of` share it, so one predicate exists.
- The check walks the parent chain from `exec` to `root`, because erasure
  reaches only terminal children on the same shard.
- A read failure is a recorded status, never an activity error. A retry
  would count as an earlier start and give a false `InDoubt`.
- Only `agent_tool_compensate` and the admission activity read the source.
  The `agent_compensation` workflow code never does, so replay is not
  affected.
- An Off run never schedules these activities, so it records the same bytes.

Known limits, recorded against R26:

- An erasure that commits between the read and the inverse is not closed.
  The window is one activity attempt, because the reader keeps no cache.
- A live suffix undo reads the chain once per token. The history cap bounds
  it.
- `sqlite::Sources` needs a file path. An in-memory database disables undo,
  and fails closed.
- A `PostgresAgents` with the wrong codecs fails closed as
  `source_unreadable`.
- Retention can delete the source before `valid_until`, which gives
  `Expired`. [Question 10](#11-open-questions) sets the retention rule.

Decided in #3034.

**13.** Should the harness forbid detached tasks in a tool that declares a
fence?

**14.** A per-provider catalogue of targets that meet `VersionCas` or
`KeyedCreate` does not exist.

**15.** Does erasure reclaim an offloaded payload blob, or only the envelope
reference?

**23.** A model-visible `undo(call_ref)` tool, with the report's taint rule.

**24.** The shape of an explicit rollback policy as an undo trigger.

[hub]: DESIGN-2972.md
[h11]: DESIGN-2972.md#11-two-axes-and-the-call-class
[h01]: DESIGN-2972.md#01-problem
[h15]: DESIGN-2972.md#15-units-and-the-pivot-rule
[hk]: DESIGN-2972.md#03-corrections-to-the-report
[h02]: DESIGN-2972.md#02-facts-found-before-the-plan-shared-by-several-phases
[hm]: DESIGN-2972.md#04-conflicts-resolved-against-the-code
[h08]: DESIGN-2972.md#08-out-of-scope
[p2]: DESIGN-2972-2-unknown-outcome.md
[p1-rb]: DESIGN-2972-1-shadow.md#4-reverse-brainstorm
[h13]: DESIGN-2972.md#13-wire-shapes
[p0-api]: DESIGN-2972-0-types.md#52-tool-api-phase-0-methods
[h12]: DESIGN-2972.md#12-tool-api
[p0-builtins]: DESIGN-2972-0-types.md#54-built-in-declarations
[h24]: DESIGN-2972.md#24-no-new-event-rewriter
[h21]: DESIGN-2972.md#21-mode
[h22]: DESIGN-2972.md#22-patch-ids
[h23]: DESIGN-2972.md#23-drain-precondition-and-old-workers
[h3]: DESIGN-2972.md#3-invariant-notes
[h4]: DESIGN-2972.md#4-verus-proof-targets
[h5]: DESIGN-2972.md#5-acceptance-criteria
[p0-tests]: DESIGN-2972-0-types.md#9-tests
[p1-tests]: DESIGN-2972-1-shadow.md#9-tests
[h61]: DESIGN-2972.md#61-audits-every-phase-passes
[h05]: DESIGN-2972.md#05-options-and-decisions
[h06]: DESIGN-2972.md#06-reverse-brainstorm-how-can-this-design-fail
[h16]: DESIGN-2972.md#16-reserved-signal-namespaces
