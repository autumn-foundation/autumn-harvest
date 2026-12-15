# Design — reversibility of agent writes

[ADR 0023](../adr/0023-write-reversibility.md) records the decision.
[The research report](<../../reports/Agent write reversibility classes.md>)
holds the prior art, the sources and the first plan. This record holds the
plan that the code follows. Where this record differs from the report, this
record wins. [Section 0.3](#03-corrections-to-the-report) lists the
corrections. [Section 0.4](#04-conflicts-resolved-against-the-code) records
each conflict between two positions and its resolution against the code.

The plan is split into one record per phase, listed in the
[phase index](#62-phase-index) below. This record is the hub. It holds the
shared model, the rules that span phases and the cross-cutting questions.

Tracking issue: #2972. This record read the facts below at commit `6c94681`.
[Section 29 of the agent guide](../agent-adapter.md#29-reversibility-of-agent-writes-issue-2972)
documents what has shipped for an app author.

**No new `WorkflowEvent` variant. No new writer of `harvest_events`. No
Postgres migration in phases 0 to 4.** The change adds new activities, one
new workflow (`agent_compensation`) and optional fields on recorded payloads.
The SQLite backend gets one additive column, `harvest_tasks.reclaims`. Phase
5 needs its own Postgres migration and new SQLite tables, on both backends
(the storage section of the [phase 5 record][p5]). The user decided that
phase 5 ships with full SQLite parity. A run that does not opt in and meets
no fault records the same bytes as before.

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

The [phase 2 record][p2] fixes the four paths.

No engine surveyed in the report lets a step declare itself a pivot. Harvest
records every decision before it runs and proves small kernels in Verus. So
it can enforce the saga rule: compensable steps, then at most one pivot, then
retriable steps only.

[Section 1.5](#15-units-and-the-pivot-rule) of this record defines the
shared unit model. The [phase 1 record][p1] enforces it.

### 0.2 Facts found before the plan, shared by several phases

These facts bind more than one phase. Each phase record lists the facts that
only it uses, with path:line. A short path is relative to
`crates/autumn-harvest-agent/src/` for an agent file, and to
`crates/autumn-harvest/src/` for an engine file.

| Fact group | Record |
|---|---|
| Tools and effects | [phase 0][p0] and [phase 2][p2], each under the subheading "Tools and effects". Its key facts are under "Idempotency keys" in [phase 3][p3] |
| Outcome paths and re-dispatch paths | [phase 2][p2] |
| Run tree, ops and units; `PeerReply`, the mandate wire and `DelegationRecord` | [phase 1][p1] |
| Idempotency keys; erasure, retention and history readers | [phase 3][p3] |
| MCP | [phase 4][p4] |
| Audit export | [phase 5][p5] |

**Capability miss**

- A worker with no handler for an activity releases the task
  (`crates/autumn-harvest/src/queue/capability_miss.rs:1-40`). Past
  `capability_miss_max_redeliveries`, the task fails with a
  `no_capable_worker:` reason (`worker/config.rs:181-186`).

[M6](#04-conflicts-resolved-against-the-code) and the
[drain precondition](#23-drain-precondition-and-old-workers) cite this fact.
So does R12 in the [phase 3 record][p3].

**Durable agent state**

- `AgentState` is `#[serde(default)]` with no `deny_unknown_fields`
  (`crates/autumn-harvest-agent/src/agent/mod.rs:1209-1222`). An old worker
  drops a new field at a checkpoint.

The [phase 1 record][p1] relies on this fact for the dropped follow-up seed
(R16). The [phase 2 record][p2] relies on it, because a rollback to an old
worker drops `AgentState.unresolved`.

**Decisions and the notice gate**

- `decide()` acts on every recorded decision of a non-batch call
  (`crates/autumn-harvest-agent/src/workflow.rs:2145-2166`). `gated_call`
  sends a notice to every run except a probe (`workflow.rs:2183-2193`).

[M1](#04-conflicts-resolved-against-the-code) cites this fact. The pivot
rule of phase 1 and the pending gate of phase 2 both run there.

**Wire and replay**

- `ToolOutcome` holds `content`, `is_error`, `workspace` and
  `authorization` (`crates/autumn-harvest-agent/src/types.rs:972-987`).
  `ToolCallRequest` has optional fields and no `deny_unknown_fields`
  (`types.rs:893-950`).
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

[Section 2.1](#21-mode), [section 2.2](#22-patch-ids),
[section 2.3](#23-drain-precondition-and-old-workers) and
[M7](#04-conflicts-resolved-against-the-code) use these facts.

**Signal ingress and its authorization**

In this group, a short path is relative to `crates/autumn-harvest-plugin/src/`.
The code of these facts did not change between commit `6c94681` and commit
`ca793dc`.

These management paths deliver a signal whose name or payload the caller
chooses:

- `POST /workflows/{id}/signal/{signal_name}` runs `signal_workflow`
  (`api/router.rs:388-391`, `api/signal_query.rs:36`).
- `POST /workflows/by-id/{workflow_name}/{workflow_id}/signal/{signal_name}`
  resolves the business id, then calls `signal_workflow`
  (`api/router.rs:243-246`, `api/by_id.rs:322-352`).
- `POST /workflows/{workflow_name}/signal-with-start` reads `signal_name`
  from the body (`api/router.rs:321-324`, `api/workflow_bodies.rs:589`). It
  also reaches a run that is already live.
- The MCP tool `signal_{wf}` calls `signal_workflow` on Postgres
  (`mcp_tools.rs:1227-1276`). On SQLite it calls the SQLite signal handler
  (`sqlite/mcp.rs:204-230`).
- The MCP Tasks method `tasks/update` answers an open wait with a payload
  that the client chooses (`mcp_tasks.rs:1355`). On Postgres it calls
  `signal_workflow` (`mcp_tasks.rs:1402-1426`). On SQLite it calls
  `signal_routed` (`mcp_tasks.rs:2022-2030`).
- The Vantage form `POST /ui/workflows/{id}/signal` calls
  `send_signal_with_codecs` itself (`ui/router.rs:86`,
  `ui/workflow_actions.rs:296-409`). It skips `signal_workflow`. It is the
  only signal form of Vantage (`ui/workflow_detail_render.rs:414-419`).
  Vantage has no approval view.
- The CLI command `harvest workflow signal <exec> <signal_name>` posts to
  the generic route
  (`crates/autumn-harvest-cli/src/workflow_commands.rs:438-456`,
  `crates/autumn-harvest-cli/src/workflow_requests.rs:509-535`). It
  percent-encodes the name (`crates/autumn-harvest-cli/src/paths.rs:154`).
  An operator can answer an approval with it today.
- `POST /batch-operations` with the `Signal` action reads `signal_name` from
  the body (`api/batch_ops.rs:35`, `:198`). It is admin-gated
  (`api/router.rs:839-842`).
- The SQLite API has its own signal, by-id signal and signal-with-start
  handlers (`sqlite/api.rs:226`, `:238-241`, `:261-264`, `:1199`, `:1324`,
  `:1359`).

These paths do not take a name from the caller:

- A connector or webhook binding names its signal in embedder code, as a
  `&'static str` (`connector/binding.rs:124`, `:277`). The webhook receiver
  passes that name to `signal_with_start_workflow`
  (`webhook_receiver.rs:571`).
- Two CLI commands fix the signal name. `harvest agents profile approve`
  posts `refine_approval:{run}` to the generic route
  (`crates/autumn-harvest-cli/src/agent_profile.rs:232`, `:862`).
  `harvest agents pause` posts `harvest.entity.op` to the by-id route
  (`crates/autumn-harvest-cli/src/agents.rs:402`).
- The workspace has no gRPC ingress.
- Embedder code sends a signal through `signal::send_signal` and its
  variants (`crates/autumn-harvest/src/signal.rs:36`). The agent crate
  ships a relay API on them. `postgres::decide` and `postgres::authorize`
  send an approval and an authorization answer
  (`crates/autumn-harvest-agent/src/postgres.rs:313-346`). The SQLite
  `decide` and `authorize` do the same
  (`crates/autumn-harvest-agent/src/sqlite.rs:581-607`), and so does the
  plugin's `sqlite::agent::decide`
  (`crates/autumn-harvest-plugin/src/sqlite/agent.rs:206-224`). Workflow code sends
  one through `ctx.signal_external_workflow*`. The one agent call of that
  API sends `ENTITY_OP_SIGNAL` only
  (`crates/autumn-harvest-agent/src/workflow.rs:3394-3401`).

Authorization is per route, never per signal name:

- Each signal route is `RouteClass::Mutating`
  (`crates/autumn-harvest/src/audit.rs:693-696`, `:705-708`, `:869-872`).
- A role allows a route by its scope or by a route that it names
  (`roles.rs:241-249`). The `mutate` scope reaches each route outside
  `ADMIN_SCOPE_ROUTES` (`crates/autumn-harvest/src/audit.rs:1012`).
- `signal_workflow` checks the idempotency key and the promise settlement
  rules. It checks no role for the signal name
  (`api/signal_query.rs:66-83`).
- Under a declared auth boundary with no role layer, the admin check admits
  each caller that the embedder admits (`api/auth.rs:620-628`).
- No plugin route is dedicated to an approval or an authorization answer.
  No plugin file calls `approval_signal` or `authorization_signal`.
- A precedent exists. A caller may not send an idempotency key under the
  reserved prefix `conn:`
  (`crates/autumn-harvest/src/start_idempotency.rs:127-134`).
  `signal_workflow` refuses it with `400` (`api/signal_query.rs:66-72`,
  `api/start_support.rs:214-228`).
- Signal dedupe is scoped by the execution and the idempotency key. It
  ignores the signal name (`api/signal_query.rs:62-64`; the unique index
  `uq_harvest_signals_idem` in
  `crates/autumn-harvest/migrations/20260518000000_harvest_signal_idempotency/up.sql:15-17`).
- The generic start routes are `Mutating` and outside `ADMIN_SCOPE_ROUTES`
  (`crates/autumn-harvest/src/audit.rs:689-708`, `:1012`). Signal-with-start
  checks the payload schema of a registered signal handler. It checks no
  caller right for the workflow type (`api/signal_with_start.rs:240-258`).
  A fork takes a new input and a new workflow id
  (`crates/autumn-harvest/src/fork.rs:58-81`).
- An API token has the scope `Read`, `Mutate` or `Admin`, and no role
  (`api_token.rs:97-108`). `ADMIN_SCOPE_ROUTES` holds token management,
  because a token that mints tokens can copy itself
  (`crates/autumn-harvest/src/audit.rs:1003-1012`).

**The shipped gap.** Two answer namespaces that ship today have this
exposure. Any caller that may send an ordinary signal can answer a wait in
them:

- `tool_approval:` (`crates/autumn-harvest-agent/src/approval.rs:47`,
  `:55-57`). The doc of `Approval::Edit` says that the policy does not check
  the edited arguments again (`approval.rs:33-34`). So a forged `Edit` runs a
  gated call with arguments that the caller chooses.
- `tool_authorization:`
  (`crates/autumn-harvest-agent/src/authorization.rs:43`, `:218-220`). A
  forged `Connected` costs one more ask, because the tool reads the
  credential again (`authorization.rs:17-19`). A forged `Declined` refuses
  the call.

[Section 1.6](#16-reserved-signal-namespaces) closes the gap. The gap does
not depend on this design, so it gets its own fix. That fix has landed.

### 0.3 Corrections to the report

| # | The report says | The code shows | This design |
|---|---|---|---|
| K1 | `attempt() > 1` marks a re-run. | SQLite crash recovery keeps `attempt`. A redrive makes a new row at attempt 1. | `ActivityContext::earlier_starts()` (the unknown outcome section of the [phase 2 record][p2]). |
| K2 | A `start_to_close` timeout re-runs the call. | It fails the run through `?`. Only a redrive re-runs it. | The in-activity budget fires first. A residual timeout still fails the run. |
| K3 | Derive `kind` from `is_error` for an outcome with no kind. | Old histories have no kind. | Derive it only under a recorded mode other than `Off`, by the rule of #2995. Under `Shadow` it moves counters only, and no kind is written. |
| K4 | Split the save-side workspace error types in `call_tool`. | The activity knows whether the tool is confined. | The activity decides. `call_tool` does not change. |
| K5 | A Stripe hold is `Clean`, fenced by an idempotency key. | A key dedupe cannot pre-empt a delayed first request. | A key dedupe is no fence. The hold is `Residue`. |
| K6 | The harness derives a stable idempotency key. | `EditKey::for_call` and the swarm `call_key` join the ids with `:` (`memory.rs:497-505`, `swarm/tools.rs:113-116`). Joined ids can collide. | A length-prefixed, purpose-tagged key for each tool that opts in to phase 3 (the keys section of the [phase 3 record][p3]). The memory store and the swarm board keep the legacy key in v1. |
| K7 | Retention pins keep workspace before-images. | Pins need a new key form and TLA work. | No pins in v1. A workspace window ends at its op `retain`. |
| K8 | `(External, Irreversible)` is "Deny unless waived". Attended shifts any cell one step. | A modifier that lowers Deny breaks the gate order. | The cell is Ask. An operator can set an absolute Deny. Attended lowers Ask to Allow in two rows only. |
| K9 | Pivot state lives in `Progress`. | `Progress` is per child run. | Unit state lives in `Tree`. |
| K10 | The speculative rule enforces from phase 1 in every mode. | Operators may have set `draw_effects` to write. | Enforced under `Enforce`, recorded under `Shadow`. |
| K11 | Reconcile runs across later turns with a timer. | An activity with `schedule_to_close` gives the same bound. | One inline reconcile activity per unknown call. |
| K12 | `proven` is `proven_at` with `canary_id`. | No phase produces either field, and no event records them. The engine canaries check the pipeline and replay, not a tool class. | Dropped (#3069). The export carries the kind of the recorded basis. `Probed { evidence }` is the proof slot. |

The report still states K5 and K6 as written. The ADR cites the report for
prior art only, and this table overrides those rows.

Each row binds the records below. The phase records cite the rows here by
link.

- K1, K2, K3, K4 and K11: the [phase 2 record][p2].
- K5, K6 and K7: the [phase 3 record][p3].
- K8: the [policy table](#14-policy-table) of this record.
- K9: [section 1.5](#15-units-and-the-pivot-rule) of this record and the
  [phase 1 record][p1].
- K10: the speculative runs of the [phase 1 record][p1].
- K12: the [phase 5 record][p5].

### 0.4 Conflicts resolved against the code

Each row names two positions that the planning weighed against each other.

| # | Conflict | Resolution | Reason |
|---|---|---|---|
| M1 | One position refuses a pending-gated call at once in an unattended run. The other parks every Ask, attended or not. | One Ask rule. A pending gate parks like any Ask. A probe refuses at once. | `gated_call` sends a notice to every run except a probe (`workflow.rs:2183-2193`). So an operator can answer an unattended Ask. `can_wait` encodes ADR 0022: an end user cannot connect for an unattended run. The pending gate waits for an operator, as an approval does. Under `Enforce` a probe never makes a pending entry (the speculative runs of the [phase 1 record][p1]). |
| M2 | One position reads `retriable()` as "a repeat under the same key changes nothing". The other adds "and a repeat fails only for a transient cause". | Two declarations. `idempotent()` gates re-execution and the default reconcile. `retriable()` implies `idempotent()`. It gates the R role only on a trusted basis ([section 1.5](#15-units-and-the-pivot-rule)). | `swarm_submit` is keyed but the gate can refuse it for good (`swarm/tools.rs:309-324`). Its re-execution is safe. Forward recovery after a pivot is not. |
| M3 | Two signatures for `reconcile`, with defaults `Unknowable` and `Unknown`. | One signature from phase 2 on: `reconcile<'a>(&'a self, input: Value, capture: Option<&'a Classified>, ctx: &'a ToolContext) -> BoxFuture<'a, Result<Reconciled, AgentError>>`. The result is `Landed`, `NotLanded` or `Unknowable`. `Landed.undo` is `Option<Box<UndoToken>>`. Phase 2 ships `Classified` and `UndoToken` opaque and `#[non_exhaustive]`. Phase 3 fills them (#3011). | The context gives the effect key. The capture exists only from phase 3. An opaque type gains fields with no break. No app tool can build a token before phase 3 can check one. |
| M4 | One position allows `NotLanded` when "the target dedupes the key". The other says that a dedupe without pre-emption is no fence. | `NotLanded` needs a strongly consistent lookup by key and a fence that the reconcile itself applied. | A delayed forward request can be the first one that the target sees. A dedupe then accepts it (K5). The harness half of the contract does not stop a zombie on another worker after a lease giveback (`claimed_task.rs:374-384`). |
| M5 | One position reads the mode from the harness alone. The other needs a task opt-in, because a marker in every run changes every history. | Effective mode = the smaller of the task opt-in and the harness ceiling. Each phase that adds workflow commands has its own patch id. | A run with no opt-in records no marker. A run that started under an older phase never schedules the commands of a later phase on replay. |
| M6 | One position accepts the drain precondition for a dropped `ToolCallRequest.rev`. The other calls the drain precondition insufficient and adds the activity name `agent_tool_effect`. | Both, each where it fits. A dropped `rev` fails safe enough under drain. A request with a precondition or an undo intent goes to `agent_tool_effect`. | Without `rev` the workflow gate still decided, and strict clamps still bind draws (`sampling/draws.rs:279-295`). Without a precondition, a write runs unguarded. A capability miss fails such a run past its redelivery budget (`worker/config.rs:181-186`). So drain is still the liveness precondition. |
| M7 | One position uses `OutcomeKind::Other`. The other makes workflow-read enums strict. | Every workflow-read enum has a catch-all value. Workflow code meets it through the contained-panic path. | A strict decode error fails the run (`workflow.rs:2480-2481`). A contained panic re-dispatches the task, bounded by `workflow_panic_max_attempts` (`worker/strikes.rs:169-199`). The vocab clamp and the drain precondition keep this off the normal path. `OutcomeKind` names its catch-all `Other`, because `Unknown` is a real outcome kind. `UnitSeed.phase` maps its catch-all to `Breached`, because `AgentState` crosses runs and a panic would stop a durable agent at each follow-up op. The vocab keeps the map the same in every binary (#2983). |
| M8 | One position says no migration and no Ledger profile change. The other adds a SQLite column. | No Postgres migration in phases 0 to 4. One additive SQLite column. The SQLite Ledger profiles of the claim and the two reclaims change. | The first position covered the unit state only. Phase 5 needs its own Postgres migration and new SQLite tables (the storage section of the [phase 5 record][p5]). |
| M9 | Always-on activity changes and byte-identical histories for runs with no opt-in. | The activity sets `kind` only when the request carries `rev`, and on the outcomes that the fault paths P1 to P3 make. The workflow sets `ToolCallRequest.approval`, `AgentTask.attended` and `AgentTask.waivers` only when the effective mode is not `Off`. | A run with no opt-in and no fault then records the same bytes. A strict replay compares activity inputs (`crates/autumn-harvest/src/context/workflow/new.rs:210-226`). The matcher compares the input of a child workflow (`replay/tests.rs:1506-1524`). A fault path changes the content anyway. |

### 0.5 Options and decisions

| # | Option | Verdict |
|---|---|---|
| O1 | A new rung on `ToolEffect`. | Rejected. Three constructors list variants by name and let a new one through (`policy.rs:111-139`, `flow.rs:178-189`). |
| O2 | A second axis, `Reversibility`, per call, bounded per tool. | **Chosen.** It touches no recorded `ToolEffect` string. |
| O3 | A fourth "windowed" class. | Rejected. The token carries `valid_until`, and `rev_at(t)` is non-decreasing. |
| O28 | Each generic signal ingress refuses a reserved name. Dedicated routes deliver it, under the answer grant. | **Chosen** ([section 1.6](#16-reserved-signal-namespaces)). The route layers already decide per route. The grant check then lives in one place. |
| O29 | Each generic ingress admits a reserved name for a caller that holds the grant of an answer route. | Rejected. A role allows a route, not a signal name (`roles.rs:241-249`). Each of the generic handlers would repeat the grant check, and the Vantage form and MCP Tasks would each need their own copy. |
| O30 | The engine refuses a reserved name in `signal::send_signal` and its variants. | Rejected. The shipped relay API sends approvals and authorization answers through them. It holds `postgres::decide` and `postgres::authorize` (`crates/autumn-harvest-agent/src/postgres.rs:313-346`), the SQLite `decide` and `authorize` (`crates/autumn-harvest-agent/src/sqlite.rs:581-607`), and the plugin's `sqlite::agent::decide` (`crates/autumn-harvest-plugin/src/sqlite/agent.rs:206-224`). A test also approves through `send_signal` (`crates/autumn-harvest/tests/integration/resident_hit_rate_db_tests.rs:305`). The engine cannot tell an app relay from a forgery. |
| O31 | One answer route pair per answer kind: approval, authorization, reconcile, undo and, from #2996, demotion. | **Chosen** ([section 1.6](#16-reserved-signal-namespaces)). A role names whole route templates (`roles.rs:241-249`). With one route for all kinds, a connect relay could also send an approval `Edit`. |
| O32 | A new API token scope for answers. | Rejected for the fix. `TokenScope` is an ordered ladder, `Read` < `Mutate` < `Admin` (`api_token.rs:97`). An answer scope fits no rung. [Question 29](#7-open-questions) keeps a narrow token open. |
| O33 | A relay that authenticates with an API token holds an `admin` token. | **Chosen** for the fix, with R37. A relay that needs a narrow grant authenticates through the role layer instead. |

The other option rows keep their numbers and live in the phase records:

- O4 to O9, the unknown outcome: the [phase 2 record][p2].
- O10 to O18 and O27, compensation: the [phase 3 record][p3].
- O19 to O24, the unit: the [phase 1 record][p1].
- O25 and O26, MCP: the [phase 4 record][p4].

### 0.6 Reverse brainstorm: how can this design fail?

Each phase record owns its rows and keeps the source numbers.

| Rows | Record |
|---|---|
| R1 to R10 | [phase 2][p2] |
| R11, R13 to R22 | [phase 1][p1] |
| R12, R23 to R27 | [phase 3][p3] |
| R28 | [phase 4][p4] |
| R29 | [phase 5][p5] |
| R30 to R38 | this record, below |

The `Phase` column of a row can also name a later phase. R7 names phases 2
and 3, and R19 names phases 1 and 3.

This record owns R30 to R38. They cover the reserved signal namespaces of
[section 1.6](#16-reserved-signal-namespaces). In their `Phase` column,
`fix` names the independent fix of that section.

| # | Failure | Answer | Phase |
|---|---|---|---|
| R30 | A caller with the `mutate` scope posts a forged `tool_approval` `Edit` to the generic signal route. | Each generic ingress refuses a reserved name with `403`. Only the answer route of its kind delivers it, under the answer grant. | fix |
| R31 | A forged keyed retry meets the keyed replay probe and reads `202`. | The reserved-name check runs before that probe (`crates/autumn-harvest-plugin/src/api/signal_query.rs:169`). | fix |
| R32 | A new ingress, such as a second form, skips the check. | A route walk test lists each route that carries a signal name, answers a wait, or can start a run of a named workflow type. It fails on a route with no check. `cargo xtask audit signal-send-sites` lists each plugin call of an engine signal-send function. It fails on a call that no allow list classifies. | fix |
| R33 | An MCP Tasks client answers a parked approval as an elicitation. | MCP Tasks never offers a wait in a reserved namespace. `tasks/update` refuses an answer to one. | fix |
| R34 | A forged `tool_reconcile` `Landed` lifts a pending entry, or a forged `tool_undo` starts a compensation. | The fix reserves both names before phases 2 and 3 use them. R36 covers a forged post-terminal undo. | 2, 3 |
| R35 | An app already sends a signal of its own under a reserved prefix. | The match includes the colon, so `tool_approvals` stays free. The changelog fragment of the fix names the change. Embedder calls through the engine keep working. | fix |
| R36 | A `mutate` caller starts or attaches `agent_compensation:<root>` through a generic start route, with refs and a requester that it chooses. Or it sends the post-terminal request signal to that run. | `agent_compensation` is a reserved workflow type. Each generic start ingress refuses it with `403`. The request signal is under the reserved prefix `undo_request:`. Only the post-terminal route starts the type or sends that signal. | 3 |
| R37 | A relay that authenticates with an API token needs an `admin` token. That token can also mint tokens and reach every route ([O33](#05-options-and-decisions)). | The fix documents the risk in the upgrade guide. A relay that needs a narrow grant uses the role layer, with a role that names only its kind. A `HarvestAuthorizer` can narrow by path. [Question 29](#7-open-questions) asks for a narrow token. | fix |
| R38 | A forger claims the idempotency key of a legitimate answer first, with an ordinary signal. Dedupe ignores the signal name, so the real answer reads the `202` replay and never lands. The gated call then times out. | The answer routes store each key under the reserved key prefix `agent_answer:`, with the signal name inside. Each generic ingress refuses a key under that prefix with `400`, as it refuses `conn:`. | fix |

### 0.7 Six thinking hats

| Hat | Notes |
|---|---|
| White | `ToolEffect` is a strict ladder. Four paths repeat or lose a write. History already holds the pre-call head, the principal and each decision. Verus proves the authorization kernel. |
| Red | An operator wants one approval at the point of no return, not one per call. A model that reads "may have taken effect" stops retrying. |
| Black | `Enforce` gives up fan-out parallelism. A networked sandbox call is a pivot. Every app tool is `Irreversible` until it declares otherwise. A tool can claim a fence that it does not enforce. |
| Yellow | No new event, and no Postgres migration before phase 5. The safety fixes of phase 2 remove duplicate writes even for runs with no opt-in. |
| Green | Later: a lenient sub-saga mode, sealed child units for fan-out, a unit in the mandate for durable peers, a fetch-only egress capability, a hold window. |
| Blue | Types and proofs first. Shadow data next. Then the unknown outcome, then compensation, then MCP, then export. Each phase lands behind its gate. |

The Blue hat order is the order of the [phase index](#62-phase-index).

### 0.8 Out of scope

- A lenient mode in which a compensable call after a pivot opens a sub-saga.
- Concurrent fan-out under `Enforce`.
- A unit that crosses to a durable peer.
- Compensation under an operator grant.
- A hold window (send later with cancel).
- A model-visible `undo` tool. Open question 23 in the
  [phase 3 record][p3] keeps it open.
- Cross-op workspace undo for durable agents.
- Workspace retention pins ([K7](#03-corrections-to-the-report), and O13 in
  the [phase 3 record][p3]).

---

## 1. Shared model

Every phase depends on this model. Phase 0 ships its types.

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
    pub retriable: bool,        // effective R eligibility, set by the harness
    pub confined: bool,
    pub declared: Option<Reversibility>, // None: equals class. Only the counters read it.
}
```

- **`Clean`** needs a before-image or a discard that the harness holds, a
  capture recorded before the call, and a guarded restore. A non-workspace
  target also needs a remote fence (the remote fence of the
  [phase 3 record][p3]).
- **`Residue`** is compensable, with typed residue.
- **`Irreversible`** is the default.
- A declared class below `Irreversible` counts only when the harness holds
  the undo, or when `compensates()` is true. Otherwise the harness clamps it
  to `Irreversible`, and the startup lint lists the tool.
- Tokens and `compensate` first ship in phase 3. Until then, the harness
  clamps each class with a basis other than `HarnessVerified` to
  `Irreversible`. The clamp covers the swarm `Residue` rows of the built-in
  declarations in the [phase 0 record][p0]. The clamp binds phases 0 to 2.
  The [phase 3 record][p3] lifts it.
- Status (#3052): the clamp has lifted. The lift applies in a run that
  passed the `agent_reversibility_compensation` patch, on a worker whose
  undo window is above zero. Any other run keeps the clamp, so its bytes
  stay as before. A kept class below `Irreversible` is a C step and
  records no R eligibility. Only a precondition that the target enforced
  lowers the class of a captured call (V23). A shared call that declared a
  class below `Irreversible` that the lift did not keep, and ran with no
  token, is a violation (R19). A read and a trusted R call claim no undo.
- `HarnessVerified` needs `confinement().is_some()`, or a harness built-in
  on the fixed list of the built-in declarations in the
  [phase 0 record][p0]. An app tool never gets it.
- The fixed list holds the `ReadOnly` built-ins `load_skill` and
  `swarm_board`. So the clamp never raises them. A trusted `ReadOnly` call
  is one whose `CallClass` records scope `ReadOnly` and basis
  `HarnessVerified`. An app `ReadOnly` tool gets no such basis (#2980).
- `CallClass.retriable` records the effective R eligibility. The harness
  sets it only for a `Builtin` entry on the trusted R list whose
  `retriable()` and `idempotent()` hold. An app tool records `false`. An
  old payload decodes it as `false`, which reads as P (#2980).
- The model-turn activity sets `declared` to the class that the tool
  declared, before the clamp and any demotion. A dropped value counts at
  the bound. The gate and the kernel never read `declared` (#2982).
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

Phases 0, 2 and 3 add the methods. The Tool API section of each record holds
its rows, defaults and notes:

- [phase 0][p0]: `reversibility`, `idempotent`, `retriable`,
  `confinement` and `builtin`;
- [phase 2][p2]: `reconciles` and `reconcile`, `Reconciled`, the opaque
  `Classified` and `UndoToken`, `ErrorKind::Refused`, and
  `ToolContext.attempt` and `ToolContext.approval`;
- [phase 3][p3]: `compensates`, `captures`, `classify`, `execute_effect`,
  `compensate`, `key_placement`, `fence`, `fence_case`,
  `discards_before_image` and `discard_before_image`, and the `ToolContext`
  precondition, keys (`fence_key` included) and undo deadline.

### 1.3 Wire shapes

Every new field on an existing type is `serde(default, skip_serializing_if)`.
A new type that exists only under opt-in (`RevTurn`, `RevCall`) has required
fields and `deny_unknown_fields`. Any other new type may also require its
inner keys, because no old JSON holds it. A new semantic is a new variant
name, never a new field on an old variant, because serde drops an unknown
field without error. Every enum with data is internally tagged with a
catch-all unit variant. An externally tagged enum fails on an unknown data
variant.

| Type | New field | Read by | Phase |
|---|---|---|---|
| `ModelTurnRequest` | `rev: Option<RevTurn { mode, vocab, attended, waivers, speculative }>`; `RevTurn.waivers` holds only the entries whose `sources` hold the segment source | model-turn activity | 1 |
| `ModelTurn` | `classes: Vec<CallClass>`, parallel to `decisions` | workflow | 1 |
| `ModelTurn` | `waived: Vec<u32>`, the indexes of `decisions` whose cell a live waiver lowered | export, counters | 1 |
| `ToolCallRequest` | `rev: Option<RevCall { bound: Reversibility, scope, retriable, speculative, mode, vocab }>` | tool-call activity | 1 |
| `ToolCallRequest` | `approval: Option<String>` | tool-call activity | 2 |
| `ToolCallRequest` | `precondition: Option<Precondition>`, `undo_intent` | `agent_tool_effect` only | 3 |
| `ToolCallRequest` | `entry_digest` (#3061) | `agent_tool_effect`, `agent_tool_reconcile` and `agent_tool_compensate` | 4 |
| `ToolOutcome` | `kind: Option<OutcomeKind>`, `unknown: Option<UnknownOutcome>` | workflow | 2 |
| `ToolOutcome` | `class: Option<CallClass>`, `residue: Vec<Residue>`, `irreversible: Vec<IrreversibleEffect>` | workflow | 1 |
| `ToolOutcome` | `undo: Option<Box<UndoToken>>`; `Reconciled::Landed.undo` has the same type | workflow | 3 |
| `ToolOutcome` | `violations: Vec<Violation>`, set only by `agent_tool_effect` (#3037) | workflow | 3 |
| `ModelTurn` | `captures: Vec<u32>` (#3036), `compensates: Vec<u32>` (#3037) | workflow | 3 |
| `ModelTurn` | `entry_digests: BTreeMap<u32, String>`, keyed by the index of an imported call (#3061) | workflow | 4 |
| `ReconcileRequest` | `call`, `unknown` (phase 2); `capture: Option<Classified>` (phase 3) | `agent_tool_reconcile` | 2, 3 |
| `AgentTask` | `attended: bool`, `reversibility: Option<RevMode>`, `waivers: Box<[Waiver]>` | workflow | 1 |
| `AgentProfile` | `reversibility: Option<RevMode>`, `waivers: Vec<Waiver>` | profile read | 1 |
| `AgentState` | `followup_unit: Option<UnitSeed>`, `demoted: BTreeMap<String, Demotion>`, `violations: u32`, `unresolved` (phase 2), `reversibility: Option<Box<RevCounters>>` | durable agent | 1, 2 |
| `AgentReport` | `reversibility: Option<Box<RevCounters>>`, over the whole run tree, fan-out children included; `None` when the effective mode is `Off` | app | 1 |

`AgentState.reversibility` holds the cumulative counters of the current
incarnation. It never holds the mode.

```rust
#[serde(rename_all = "snake_case")]
pub enum OutcomeKind { NoEffect, Effect, Unknown, AwaitingAuthorization,
                       #[serde(other)] Other }

pub struct UnknownOutcome { pub cause: UnknownCause, pub reconcilable: bool,
                            pub attempt: u32 }
pub enum UnknownCause { Timeout, ToolError, Rerun, Interrupted, #[serde(other)] Other }
```

Phase 0 ships these types. Each phase record summarizes its rows and links
here. The [phase 1 record][p1] holds the `AgentTask` notes and the
`child_task` rule. The [phase 2 record][p2] first produces `OutcomeKind` and
`UnknownOutcome`.

**Mode, turn, call and seed (#2983).**

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RevMode { Off, Shadow, Enforce, #[serde(other)] Unknown }
impl RevMode {
    pub const fn rank(self) -> u8 {
        match self { Self::Off => 0, Self::Shadow => 1, Self::Enforce => 2, Self::Unknown => 3 }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RevTurn { pub mode: RevMode, pub vocab: u32, pub attended: bool,
                     pub waivers: Box<[Waiver]>, pub speculative: bool }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RevCall { pub bound: Reversibility, pub scope: ToolEffect,
                     pub retriable: bool, pub speculative: bool,
                     pub mode: RevMode, pub vocab: u32 }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SeedPhase { Open, Committed, Breached, #[serde(other)] Unknown }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitSeed {
    #[serde(default)] pub seq: u32,
    #[serde(default = "SeedPhase::unknown")] pub phase: SeedPhase,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum IrreversibleEffect { Delivered { code: String }, #[serde(other)] Unknown }

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Demotion { pub violations: u32, pub cleared: u32 }  // every later field takes a default

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DemotionClear {                    // the tool_demotion:clear payload (#2996)
    pub target: ClearTarget,
    #[serde(default, skip_serializing_if = "Option::is_none")] pub cleared_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")] pub reason: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ClearTarget {
    Native { tool: String, violations: u32 },
    Mcp { server: String, tool: String, entry_digest: String, violations: u32 },
    #[serde(other)] Unknown,
}
```

The fields on existing types take these attributes:

```rust
// ToolOutcome
#[serde(default, skip_serializing_if = "Option::is_none")] pub class: Option<CallClass>,
#[serde(default, skip_serializing_if = "Vec::is_empty")]   pub residue: Vec<Residue>,
#[serde(default, skip_serializing_if = "Vec::is_empty")]   pub irreversible: Vec<IrreversibleEffect>,
// AgentTask (the hand-written Deserialize keeps the sampling refusal first)
#[serde(default, skip_serializing_if = "Option::is_none")] pub reversibility: Option<RevMode>,
#[serde(default, skip_serializing_if = "is_false")]        pub attended: bool,
// AgentProfile
#[serde(default, skip_serializing_if = "Option::is_none")] pub reversibility: Option<RevMode>,
// AgentState (container #[serde(default)])
#[serde(skip_serializing_if = "Option::is_none")]   pub followup_unit: Option<UnitSeed>,
#[serde(skip_serializing_if = "BTreeMap::is_empty")] pub demoted: BTreeMap<String, Demotion>,
#[serde(skip_serializing_if = "is_zero_u32")]       pub violations: u32,
#[serde(skip_serializing_if = "Option::is_none")]   pub reversibility: Option<Box<RevCounters>>,
// kernel, no serde
pub fn emit(c: Reversibility, vocab: u32) -> Reversibility;
// wire module
impl SeedPhase { pub fn to_phase(self, vocab: u32) -> Phase; }
```

- The class on the wire is `Reversibility`, a bare string. `RevCall.bound`
  uses it. No separate class enum exists. The bound is `CallClass.class` at
  decision time, so one concept has one encoding and one vocab table.
- `RevTurn` and `RevCall` exist only under opt-in. Each field is required
  and always written. A later field takes `serde(default)`. An old activity
  then fails the decode and does not run the call, which fails closed.
- `scope` stays the strict `ToolEffect`. A default of `External` would make
  the scope re-check pass every call.
- `speculative`, `attended` and `retriable` are required. A default of
  `false` for `speculative` would be the lax reading.
- An activity that decodes `RevTurn.mode` or `RevCall.mode` as `Unknown`
  acts as the strictest mode that its binary implements. A phase 1 binary
  reads it as `Shadow`. From phase 2 a binary reads it as `Enforce`
  (#3031).
- Each value has a vocab index. Every phase 0 value has index 1. `Unknown`
  and `Other` are inside no vocab. One index covers `Reversibility`,
  `Basis`, `Residue`, `IrreversibleEffect`, `OutcomeKind`, `UnknownCause`
  and `SeedPhase`.
- `vocab` is 1 plus the leading run of `agent_reversibility_value_<name>`
  patches that pass. The workflow asks them in the order that the values
  were added.
- `emit(c, vocab)` returns `c` when `c` is known and inside the vocab.
  Otherwise it returns the least known value above `c` inside the vocab.
- `Irreversible` is inside every vocab, vocab 0 included. `emit` maps
  `Unknown` to `Irreversible`. So an activity never emits `Unknown` and
  never lowers a class.
- The model-turn activity clamps `ModelTurn.classes` with `RevTurn.vocab`.
  The tool-call activity clamps `ToolOutcome.class` with `RevCall.vocab`.
- The tool-call activity sets `ToolOutcome.class` on each outcome of a
  request that carries `rev` once it resolves the tool, a refusal and an
  error included (#2995).
- Until the `agent_reversibility_unknown` patch passes, the workflow never
  reads `ToolOutcome.kind`. A run that started under phase 1 keeps the
  phase 1 mapping, even when a phase 2 activity serves it.
- Children and draws ask no value patch. They use vocab 1, which every
  phase 1 reader decodes.

The tool-call activity treats the bound as this table says. It never reads
an unreadable bound as top, because a top bound never refuses. It never
reads one as bottom, because that blames the tool falsely.

| Bound | `Enforce` | `Shadow` |
|---|---|---|
| `clean`, `residue`, `irreversible` | Re-check the live class against the bound. | Run, and record the excess. |
| `unknown`, or outside `RevCall.vocab` | Refuse before `execute` with a `NoEffect` refusal and the text "call the tool again". | Skip the re-check, run as today, record `ToolOutcome.class` and count the call as unclassified. |

- Workflow code that reads a value outside the run's vocab takes the
  contained-panic path of [M7](#04-conflicts-resolved-against-the-code).
  The pure kernel still gates `Unknown` as top.
- `SeedPhase::to_phase` maps a known value inside the reading op's vocab to
  its own phase. It maps `Unknown`, or a value outside that vocab, to
  `Breached`. A seed with no `phase` is malformed, so it also reads as
  `Breached`.
- A missing seed still starts `Committed`. The op reads the seed after
  step 5 of [section 2.1](#21-mode) asks the value patches.
- The writer of a seed uses an exact `From<Phase> for SeedPhase`, which
  never writes `Unknown`. The kernel `Phase` and its Verus copy stay free of
  serde.
- An `irreversible` element and a `residue` element hold a fixed code, never
  remote text. The workflow never branches on them. An activity emits an
  element kind outside the vocab as `Delivered`, and keeps its code.
- A `demoted` key is the tool key of a waiver. A native tool carries its
  `native:` origin. An imported tool is keyed `(server, tool, entry_digest)`.
  So a new digest of an imported tool is a new key.
- As built in phase 4, the run demotion of the workflow keys an imported
  tool by its model name, with the `native:` origin. The request records the
  entry digest, but not the server or the tool on the server. So a new pin
  does not lift a run demotion, and only a clear with `--tool` matches it.
  The [phase 4 known limits](DESIGN-2972-4-mcp.md#10-gate-and-what-it-ships)
  hold this gap, and issue #3119 tracks the fix. The `mcp:` key above applies to waivers and to the
  demotions of the import client.
- The key text of a native tool is `native:` and the tool name. The key
  text of an imported tool is `mcp:` and the JSON array
  `[server, tool, entry_digest]`. A server name can hold `:`, so a plain
  join would let two tools share a key. `reversibility::native_key` and
  `reversibility::mcp_key` build each key, and `Waiver::tool_key` uses
  them. The demotion writer and the waiver matcher use the same functions.
- A demotion clears only by the operator clear of the
  [phase 1 record][p1], one exact key at a time (#2996). A native tool has
  no definition digest. An older reader that drops a later `Demotion` field
  keeps the demotion.
- `DemotionClear` is one strict type on the route and in the workflow. Its
  `target` is required. `ClearTarget` names one exact key and the
  `violations` count that the clear expects, with no wildcard. The route
  refuses `Unknown` or an undecodable payload with `400 undecodable_answer`.
  The workflow then clears nothing and sets `last_error`.
- `violations` saturates. It is the V6 cumulative count.
- The value name `unknown` is reserved in `Reversibility`, `RevMode` and
  `SeedPhase`.
- No wire enum derives `Default` or `Ord`. The function `rank` gives the
  order of `RevMode`. `WaiverSource` derives `Ord` only for its set.
- Each type that `ToolOutcome` or `AgentProfile` holds derives `Eq`. No
  field is an `f64`.

**Waivers (#2981).**

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[non_exhaustive]
pub enum Waiver {
    Native {
        tool: String,
        scope: ToolEffect,
        class: Reversibility,
        sources: BTreeSet<WaiverSource>,
        #[serde(deserialize_with = "Option::deserialize")]
        expires_at: Option<Timestamp>, // autumn_harvest::time::Timestamp
    },
    Mcp {
        server: String,
        tool: String,
        entry_digest: String, // sha256:<hex>
        scope: ToolEffect,
        class: Reversibility,
        sources: BTreeSet<WaiverSource>,
        #[serde(deserialize_with = "Option::deserialize")]
        expires_at: Option<Timestamp>,
    },
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum WaiverSource { Run, Heartbeat, Followup, Peer, #[serde(other)] Unknown }

// Carriers
// AgentTask:    #[serde(default, skip_serializing_if = "<[_]>::is_empty")] pub waivers: Box<[Waiver]>,
// AgentProfile: #[serde(default, skip_serializing_if = "Vec::is_empty")]   pub waivers: Vec<Waiver>,
// ModelTurn:    #[serde(default, skip_serializing_if = "Vec::is_empty")]   pub waived: Vec<u32>,
// RevTurn:      pub waivers: Box<[Waiver]>, required like every RevTurn field
```

| Field | Type | Serde | Catch-all | Reason |
|---|---|---|---|---|
| `kind` | tag | required | Another value gives `Unknown`, which matches nothing. | A later shape is a new variant, and an old reader reads it as inert. A missing tag fails, so nothing reads as `native` by default. |
| `tool` | `String` | required | None. An unregistered name matches nothing. | An exact byte match against the registry. |
| `server`, `entry_digest` (`mcp`) | `String` | required | None. | The #3058 key. A live digest that differs voids the waiver. |
| `scope` | `ToolEffect` | required, strict | None. An unknown value fails the decode. | ADR 0023 keeps the recorded effect strings fixed. One name can have two scopes (`sandbox.rs:217-228`). |
| `class` | `Reversibility` | required | `Unknown`, which matches no row. | A future class never lowers a cell. |
| `sources` | `BTreeSet<WaiverSource>` | required; an empty set is inert. `AgentHarness::waiver` refuses it. Profile registration cannot fail yet, so a profile waiver with an empty set stays inert. | An `Unknown` element matches no segment. | An operator limits a grant to segments. A new source inherits nothing. |
| `expires_at` | `Option<Timestamp>`, RFC 3339 | key required, `null` means never, always written | None. A malformed value fails. | The `Ceilings` rule: a missing key must not mean no limit. The activity clock reads it. |
| container | — | `deny_unknown_fields` on each known variant | — | The `ProbeWire` rule (`types.rs:97-103`). A typo must not become a permanent grant. |
| outer lists | `Box` or `Vec` | `default`, skipped when empty | — | One encoding of none keeps M9 byte identity. |

- One waiver covers one exact cell. A carrier holds a flat list. Each entry
  has its own sources and its own expiry.
- A later qualifier is a new variant, never a field on `native` or `mcp`.
- Each new `Waiver` variant and each new `WaiverSource` value takes its own
  `agent_reversibility_value_<name>` patch. Below that patch the workflow
  reads it as `Unknown`. So a drop or a filter in workflow code gives the
  same answer on replay.
- The known names of `WaiverSource` equal the names of `ReportSource`. A
  unit test pins that, so a fifth `ReportSource` forces a waiver decision.
- No switch seeds a waiver. `allow_actions` and `unattended_memory_writes`
  lift a Deny layer. A waiver lowers an Ask.
- `ModelTurn.waived` is evidence. An old reader that drops it loses a
  record, but no grant widens.
- A pure helper `waiver_live(&Waiver, now)` decides liveness. The kernel
  input stays the `unwaived` bool, so V2 does not change.

**Counters (#2982).**

```rust
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)] #[non_exhaustive]
pub struct RevCounters {
    // Each field: #[serde(default, skip_serializing_if = "<zero check>")]
    pub calls: BasisCells,          // per (scope, declared class, basis)
    pub attended_calls: BasisCells, // subset of calls made under `attended`
    pub would_ask: CellCounts,      // term 1 Ask, app term Allow; gate cell
    pub would_deny: CellCounts,     // term 1 Deny, app term below Deny; gate cell
    pub pivot_asks: u64,            // term 4 Ask, terms 1 to 3 and app Allow
    pub speculative_refusals: u64,
    pub receiver_refusals: u64,     // receiver rule refused; terms 1 and 3 did not
    pub violations: u64,            // observational; the gate never reads it
    pub unclassified_turns: u64,
    pub unclassified_outcomes: u64,
    pub opaque_steps: u64,
    pub units: u64,                 // units opened, the first included
    pub shadow_starts: u64,
    pub enforce_starts: u64,
    pub demotions_cleared: u64,     // filled by #3005
    pub pending_gates: u64,         // filled by #3028
    pub unknown: UnknownCounts,     // filled by #3028
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)] #[non_exhaustive]
pub struct BasisCells { pub harness_verified: CellCounts, pub capability_derived: CellCounts,
                        pub probed: CellCounts, pub declared: CellCounts }
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)] #[non_exhaustive]
pub struct CellCounts { pub read_only_clean: u64, pub internal_clean: u64,
    pub write_clean: u64, pub external_clean: u64, pub internal_residue: u64,
    pub write_residue: u64, pub external_residue: u64, pub internal_irreversible: u64,
    pub write_irreversible: u64, pub external_irreversible: u64 }
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)] #[non_exhaustive]
pub struct UnknownCounts { pub timeout: u64, pub tool_error: u64, pub rerun: u64,
                           pub interrupted: u64, pub other: u64 }
```

- **Counts.** Each field is an integer count, added with `saturating_add`.
  Each field is skipped when it is zero, so `Some(RevCounters::default())`
  encodes as `{}`. The counts mean the same in every mode.
- **Added load.** A gated call adds to at most one of `would_deny`,
  `speculative_refusals`, `receiver_refusals`, `would_ask`, `pivot_asks`
  and `pending_gates`.
  It counts only when the reversibility terms 1, 3 and 4 of
  [section 1.4](#14-policy-table) are stricter than the app term 2. The
  strictest added term wins, and on a tie the table cell wins:
  - `would_deny`: term 1 is Deny, and term 2 is below Deny;
  - `speculative_refusals`: term 3 refused, and term 1 did not deny;
  - `receiver_refusals`: the receiver rule refused, and term 1 and the
    speculative rule did not (#2994);
  - `would_ask`: term 1 is Ask, and term 2 is Allow;
  - `pivot_asks`: term 4 is Ask, and terms 1 to 3 and term 2 are Allow;
  - `pending_gates`: the phase 2 pending gate gave Ask, under the
    condition of `pivot_asks`. A pivot-rule Ask on the same call counts in
    `pending_gates`, not in `pivot_asks` (#3028).
- **Load sum.** The sum of the added-load counts is exactly the approval
  and refusal load that the reversibility terms add over the app layers.
- **Cells.** `calls` and `attended_calls` key on the declared class
  (`CallClass.declared`). `would_ask` and `would_deny` key on the gate cell:
  the bound class, with the scope after the `ReadOnly` fold. The two n/a
  cells gate as `Internal`, so `CellCounts` has ten fields.
- **Unknown values.** They fold as the gate folds them.
  `Reversibility::Unknown` goes to `irreversible`. `Basis::Unknown` goes to
  `declared`. `ReadOnly` above `Clean` goes to the `internal` row. An
  unknown tool goes to `external_irreversible` under `declared`.
- **Per-call bound.** The counters keep no per-call list and put no enum on
  the wire. The type has a fixed size, under 8 KiB of JSON with every field
  at `u64::MAX`. Per-call facts stay in `ModelTurn.classes` and
  `ToolOutcome.class`.
- **Recompute.** `calls` minus `attended_calls` is the exact unattended
  count. A later phase recomputes the table load with no waivers, which
  gives an upper bound, because a waiver only lowers.
- **Other counts.** `units` counts every unit opened, the first one
  included. A `FollowupDue` op opens none. `opaque_steps` counts `Shadow`
  fan-out siblings, durable-peer Asks and sweep draws.
- `unclassified_outcomes` counts each ran outcome with no class, such as
  an opted-in outcome from a worker that dropped `rev` (#2995).
- `demotions_cleared` counts each operator clear that applied
  (#2996). It is observational, not added load.
- `shadow_starts` and `enforce_starts` count the run starts and durable op
  starts by effective mode. Phase 1 fills only `shadow_starts`.
- **`AgentReport.reversibility`.** It is `Tree.rev` plus the fan-out child
  reports, which merge through `merge_child` into `Progress.delegated_rev`.
  A sibling also counts as one opaque step in the parent, which is a
  different field.
- **`AgentState.reversibility`.** It holds the cumulative counters of one
  incarnation, across ops and continue-as-new. It is `None` until the first
  op whose effective mode is not `Off`.
- `fold_segment` adds each op's total, a failed op included. A delete
  starts a new incarnation and resets it. A memory reset or an erasure
  keeps it, because it holds no payload.
- It never holds the mode, unit state, a seed, the demoted map or a
  pending map. `AgentState.violations` stays the V6 count of the trees of
  the agent's own ops. `AgentState.reversibility.violations` also counts
  the violations of fan-out children, which keep their own demotions in
  their own runs. So a test asserts that the two violation counts are
  equal for ops with no fan-out.
- **Gate separation.** No gate, kernel function or mode read takes a
  `RevCounters`.
- **Extension rule.** A new count is a new zero-skipped field or a new
  `kind` label value. No field is renamed or redefined. This is an
  exception to the variant rule above, because a dropped count never
  widens a grant.

Metrics are engine counters, never under `harvest.user.*`. `UserMetrics`
forces that prefix and refuses `harvest.` (`user_metrics.rs:16`, `:109`).

| Metric | Labels | Note |
|---|---|---|
| `harvest.agent.reversibility.calls` | `mode`, `scope`, `class`, `basis` | `class` is the declared class. |
| `harvest.agent.reversibility.would_ask` | `mode`, `scope`, `class` | `class` is the bound class of the gate cell. |
| `harvest.agent.reversibility.would_deny` | `mode`, `scope`, `class` | `class` is the bound class of the gate cell. |
| `harvest.agent.reversibility.events` | `mode`, `kind` | `kind` is `start`, `unit_opened`, `pivot_ask`, `speculative_refusal`, `violation`, `unclassified_turn`, `unclassified_outcome`, `opaque_step`, `receiver_refusal` or `demotion_cleared`. #3028 adds `pending_gate`. |
| `harvest.agent.reversibility.unknown_outcomes` | `mode`, `reason` | The name is reserved now. #3028 emits it. |

- `scope`, `class`, `kind` and `reason` reuse the label constants of
  `labels.rs`. Only `mode` (`shadow` or `enforce`) and `basis` are new.
- No label holds a tool name, an agent kind, a tenant, a workflow id or a
  run id (ADR-0001 section 7). Label values come from closed enums or
  `&'static str`, so about 120 series exist at most.
- `attended_calls` stays in reports only.
- Workflow code emits once at the end of each segment tree. For
  `agent_loop` that is at the `drive()` exits. For a durable op it is
  before `fold_segment`.
- It emits from `Tree.rev` only, which starts empty for each run and each
  op. So each emit is a delta, and a child workflow emits its own counts.
- It emits only non-zero values, and nothing when the mode is `Off`.
- `durable_replay_suppresses` (`history.rs:494-505`) gates the emit. The
  raw predicate of `ctx.metrics()` counts a waiting op signal as replay,
  so it would drop the op-end emit of a busy durable agent.
- One projection function destructures `RevCounters` with no `..`. So a new
  field does not compile until it maps to a metric.
- Metrics are at least once, the same contract as `ctx.metrics()`. The
  reports hold the exact numbers.

### 1.4 Policy table

Cells order as `Allow < Ask < Deny`. Rows are reversibility. Columns are
scope.

| | ReadOnly | Internal | Write | External |
|---|---|---|---|---|
| **Clean** | Allow | Allow | Allow | Ask |
| **Residue** | n/a | Allow | Ask | Ask |
| **Irreversible** | n/a | Ask | Ask | Ask |

Modifiers apply to the cell first:

- a live waiver lowers its own exact gated cell from Ask to Allow, and
  nothing else. The gated cell is the cell after the `ReadOnly` fold of
  [section 1.1](#11-two-axes-and-the-call-class) and the basis clamp;
- a waiver is live when its `sources` hold the segment source, and
  `expires_at` is null or after the model-turn activity's clock. The
  workflow never reads a clock for a waiver;
- a `native` waiver matches a compiled-in tool only. It is the `native:`
  origin. An `mcp` waiver is keyed `(server, tool, entry_digest)`. A live
  digest that differs voids it, so a waiver on the top cell does not
  survive a `tools/list_changed` demotion. Phase 0 ships both. Phase 4 adds
  matching only;
- an `Unknown` waiver, class or source matches nothing. A call whose class
  is `Unknown`, or whose tool is not registered, matches no waiver;
- waivers apply the same under `Shadow` and `Enforce`. The pivot rule and
  the pending gate ignore them;
- no switch seeds a waiver. `allow_actions` and `unattended_memory_writes`
  lift a Deny layer. A waiver lowers an Ask;
- `AgentTask.attended` lowers Ask to Allow in the `Clean` and `Residue`
  rows only;
- an operator profile may set any cell to Deny, and that Deny is absolute;
- no modifier lowers Deny.

The final rule is the maximum of four terms:

1. the cell after modifiers;
2. the app policy with the effect, read-only and flow layers, combined by
   `Strictest` (`policy.rs:198-231`, `harness.rs:1349-1364`);
3. the run rules: the speculative rule and the receiver rule (the
   [phase 1 record][p1]);
4. the pivot rule ([section 1.5](#15-units-and-the-pivot-rule)) and the
   pending gate (the pending gate of the [phase 2 record][p2]).

The table runs in `decide_calls` as its own `Strictest` layer, so an app
`by_name` Allow cannot lower it. `decide_calls` sees no workflow state, so
the pivot rule and the pending gate run in `decide()` and `gated_call`
(`workflow.rs:2145-2224`).

The table runs in the model-turn activity, so the activity clock decides
waiver expiry once per turn, and the decision is recorded. Replay never
reads the clock again. The tool-call re-check does not evaluate waivers,
because `RevCall` carries none (#2981).

The sources of `attended` and of waivers are in the [phase 1 record][p1].

### 1.5 Units and the pivot rule

Phase 0 proves this model (V5 and V6 in the [phase 0 record][p0]). Phase 1
enforces it. Phases 2 and 3 move roles on outcomes and tokens.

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

Unit state in `Tree`, the fan-out bound and the follow-up seed are in the
[phase 1 record][p1].

**Roles.**

| Role | Condition |
|---|---|
| Local | One of three cases. Scope `ReadOnly` from a trusted source. Scope `Internal` with a `Confined` value or a `HarnessVerified` basis. A built-in on the fixed Local list of the built-in declarations in the [phase 0 record][p0]. Local is outside the pivot rule, and still gated per cell. |
| C | Any other call with class `Clean` or `Residue`. |
| R | Class `Irreversible` and `retriable()` on a trusted basis. |
| P | Any other call. |

- Only two sources give a trusted basis for R. One is a harness built-in on
  the fixed list of the built-in declarations in the [phase 0 record][p0],
  such as `swarm_release`. The other is an operator-pinned manifest entry.
- An app `Tool` that declares `retriable()` on an `Irreversible` call
  counts as P. Each such call is a new irreversible effect, not the retry
  of a pivot. So an app email tool cannot escape the one-pivot rule.
- `swarm_post` is P for the same reason. Each call with a new call id adds
  a post that other members read. Its key covers only a re-run of one call
  (#2980).
- The workflow reads trust from `ModelTurn.classes`, never from a tool
  name. R needs `CallClass.retriable`. A trusted `ReadOnly` needs basis
  `HarnessVerified`. Question 30 asks how a Local-by-name entry gets a
  recorded fact. Until it closes, such an entry takes the role of its class.
- The memory tool is `Internal` but writes a store that persists across
  runs. So it is not Local. It takes a role by its class.

- The gate uses the bound role from `ModelTurn.classes[i]`. The bound is
  never below the actual class, so the gate fails closed.
- The phase moves on the merged outcome, after any reconcile:
  - `NoEffect` and `AwaitingAuthorization` change nothing;
  - `Effect` takes the role of the execution class. C needs a token or a
    `HarnessVerified` basis;
  - `Unknown`, an interrupted shared call, or an error with no kind is P.
    So is an outcome with no kind and no class. A `HarnessVerified` C keeps
    its role, because the harness captured its undo before dispatch.
    [Section 1.1](#11-two-axes-and-the-call-class) limits `HarnessVerified`
    to confined tools and fixed built-ins, so a remote part never keeps C
    this way. Until `OutcomeKind` exists, the [phase 1 record][p1] derives
    the landing from the path of the call, from `is_error` and from
    `class` (#2995).
- A **violation** is one of these:
  - an actual role above the bound role;
  - a class above the bound;
  - a class below `Irreversible` with no token, on a basis other than
    `HarnessVerified`;
  - a call that ran without a needed approval.
- A violation increments `violations` and the cumulative count in `Tree`.
  It also adds one to the observational `Tree.rev.violations`, which no
  gate reads (#2982). It adds the tool to `Tree.demoted`. Only an operator
  clear ends the demotion (the [phase 1 record][p1], section 5.3). It moves
  `Open` to `Committed`, or `Committed` to `Breached`. It adds no
  `AgentStop` variant.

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
  because a step that cannot be compensated cannot be rolled back. The
  gate reads the bound role and the phase moves on the outcome role, so
  the shape reads each step at its outcome role until the unit commits,
  and at its bound role after. V5 in the [phase 0 record][p0] states it.
- The approved call is the first step of unit `seq + 1`. Its phase is
  `Open` for C and `Committed` for P or R. The old registry freezes.
- The boundary text goes in the `RequireApproval` reason that `gated_call`
  already carries into `ParkedCall`. For example: "point of no return:
  approving ends unit 3, and its 4 earlier steps can no longer be undone".
- Any approval, `Edit` included, is the boundary when the edited call still
  needs one.

The roles of a durable-peer Ask are in the [phase 1 record][p1].

### 1.6 Reserved signal namespaces

A person answers an agent wait with a signal. Under `Enforce`, an approval
is the unit boundary of [section 1.5](#15-units-and-the-pivot-rule). A
`tool_reconcile` answer lifts a pending entry, and a `tool_undo` request
starts a compensation. So only a caller with the answer grant may send one
over the management API. Today any caller that may send an ordinary signal
can send one ([the shipped gap](#02-facts-found-before-the-plan-shared-by-several-phases)).

**Scope.** The fix stops the forgery of an answer. It does not narrow the
other powers of the `mutate` scope:

- A `mutate` caller can still reset, fork or terminate an agent run
  (`crates/autumn-harvest/src/audit.rs:697-704`). A reset or a `Live` fork
  re-runs a write under new keys.
- It can still send a `harvest.entity.op` control op to a durable agent on
  the generic route.
- These stay operator powers, as today. The [phase 2 record][p2] requires
  that no control op clears a pending entry. No control op clears a
  demotion either (#2996).

**The namespaces.**

| Prefix | Payload | Answer kind | Defined in |
|---|---|---|---|
| `tool_approval:` | `Approval` | approval | `crates/autumn-harvest-agent/src/approval.rs:47` |
| `tool_authorization:` | `AuthorizationAnswer` | authorization | `crates/autumn-harvest-agent/src/authorization.rs:43` |
| `tool_reconcile:` | `ReconcileAnswer` | reconcile | the [phase 2 record][p2] |
| `tool_undo:` | the undo request | undo | the [phase 3 record][p3] |
| `undo_authorization:` | `AuthorizationAnswer` | authorization | the [phase 3 record][p3] |
| `undo_request:` | the post-terminal undo request | none | the [phase 3 record][p3] |
| `tool_demotion:` | `DemotionClear` | demotion | the [phase 1 record][p1] |

- The fix reserves the first six prefixes at once. A reservation before use
  costs nothing, and no app can adopt the name in the meantime. Phase 1
  adds the seventh, `tool_demotion:` (#2996).
- No answer route accepts `undo_request:`. Only the post-terminal route of
  the [phase 3 record][p3] sends it, through an engine call.
- The match is case-sensitive and includes the colon. A name such as
  `tool_approvals` is not reserved.
- The check does not trim the name or fold its case. A name that differs
  in case or by a lookalike character is not reserved. No agent wait
  matches it, because the engine compares signal names byte for byte.
- The `conn:` key prefix is a precedent for a reserved name, not a model of
  the match. It trims the key before it matches
  (`crates/autumn-harvest/src/start_idempotency.rs:133`).
- The check runs on the decoded name that the axum `Path`, `Form` or `Json`
  extractor yields. It never runs on the raw URI, in a middleware or in an
  authorizer. So a percent-encoded name such as `tool_approval%3A0%3A0%3Ac1`
  is refused too. The CLI percent-encodes each path segment
  (`crates/autumn-harvest-cli/src/paths.rs:154`).
- One constant, `autumn_harvest_agent::RESERVED_SIGNAL_PREFIXES`, holds the
  list beside the name builders. The plugin already depends on the agent
  crate (`crates/autumn-harvest-plugin/Cargo.toml:108`).

**The reserved workflow type.** Phase 3 adds `agent_compensation`, which
compensates a terminal run. Its input names refs and a requester. So a
generic start of it would forge an undo.

- A second constant, `autumn_harvest_agent::RESERVED_WORKFLOW_TYPES`, holds
  the reserved types. The fix ships it with `agent_compensation` in it.
- **Deviation, deliberate.** The first plan put `agent_compensation` in the
  list in phase 3. The fix reserves it now, for the reason that reserves the
  first six prefixes at once. A reservation before use costs nothing, and
  no app can adopt the name in the meantime. The reservation also makes each
  refusal of a start ingress testable before phase 3.
- Each generic ingress that can start a run of a named type refuses a
  reserved type with `403` and the error code `reserved_workflow_type`.
- On Postgres that is start, signal-with-start, update-with-start,
  `batch_start`, a schedule create or update, rerun and fork. On SQLite it is
  start and signal-with-start.
- The fix also refuses a reserved type on the Postgres DAG trigger and
  completion trigger routes, and on the SQLite schedule create and DAG
  trigger routes. [As built](#as-built) lists each one.
- `agent_compensation` has no `#[workflow(mcp)]`, so no MCP tool starts it.
  The MCP tool list also leaves out each reserved type.
- A reset stays open. It keeps the workflow id and replays the recorded
  input, which the post-terminal route stamped.
- Only the post-terminal route starts the type, through an engine call.

**Reserved idempotency keys.** Signal dedupe ignores the signal name
([the facts](#02-facts-found-before-the-plan-shared-by-several-phases)). So
a forger could claim the key of a legitimate answer first (R38).

- The answer routes store each caller key as
  `agent_answer:{len}:{signal_name}:{key}`. `len` is the byte length of the
  signal name. Two answers with one caller key then never collide.
- Each generic ingress that takes a key refuses a key under `agent_answer:`
  with `400`, on both backends. It refuses `conn:` the same way
  (`api/signal_query.rs:66-72`).

**Where the plugin enforces it.** Each generic ingress refuses a reserved
name. It checks before any delivery, dedupe probe, business id resolution
or start:

| Ingress | Check point |
|---|---|
| `signal_workflow` | It splits in two. The public handler runs the check first, before the keyed replay probe (`api/signal_query.rs:169`). An inner `deliver_signal` holds the delivery path. The Postgres MCP tool and the Postgres MCP Tasks answer call the public handler. |
| `signal_workflow_by_id` | First, before the business id resolves (`api/by_id.rs:329-343`). A forge against an unknown id then gets `403`, not `404`. |
| `signal_with_start_workflow` | Before the replay probe and before any start. It covers the webhook receiver. |
| `signal_workflow_ui` | Before `send_signal_with_codecs` (`ui/workflow_actions.rs:329`). The form shows the refusal and names the answer route. |
| `submit_batch_operation` | At submit. A reserved name targets one call of one run, so a batch never needs it. |
| SQLite `signal` and `signal_with_start` | Before the backend call. The SQLite MCP tool calls `signal`. |
| SQLite `signal_by_id` | First, before the business id resolves. |
| MCP Tasks | A wait in a reserved namespace is never an elicitation. The task shows it as text. `tasks/update` refuses an answer to it, on both backends. |

The paths above are relative to `crates/autumn-harvest-plugin/src/`.

- A connector or webhook binding that names a reserved prefix fails the
  plugin build. The name is embedder config, so the build is the first
  point that can see it.
- The refusal is `403` with the error code `reserved_signal_namespace`. The
  message names the answer route of the kind.
- The refusal writes one audit row under the operation and source of its
  own ingress. A signal route writes `OP_WORKFLOW_SIGNAL`. Signal-with-start
  writes `OP_WORKFLOW_SIGNAL_WITH_START`. A batch writes `OP_BATCH_SUBMIT`.
- The Vantage form writes the source `SOURCE_UI`. Each row has
  `STATUS_FAILED`, the `error_summary` `reserved_signal_namespace` and the
  actor. So an operator can find each forge attempt.

**The call sites of the engine send functions.** The Vantage form and the
SQLite MCP Tasks answer already skip `signal_workflow`. So a route walk
alone cannot see a new ingress.

- `cargo xtask audit signal-send-sites` lists each plugin call of an engine
  signal-send function. These are `send_signal_with_codecs`,
  `signal_routed`, `signal_by_workflow_id`, `signal_with_start_reply` and
  their variants.
- Each call must sit in an allow list, marked `reserved-checked` or
  `embedder-api`. The `embedder-api` mark fits `sqlite::agent::decide`.
- At planning time the list started with `ui/workflow_actions.rs:329`,
  `mcp_tasks.rs:2030`, `sqlite/api.rs:1339`, `sqlite/triggers.rs:57`,
  `sqlite/agent.rs:45`, `:136` and `:215`, and `sqlite/driver.rs:1093` and
  `:1113`. The shipped audit keys each entry by file, enclosing function
  and callee, not by line. [As built](#as-built) gives the list.
- A new call site fails the `lint` job until someone classifies it.

**The answer routes.** One route pair serves each answer kind. So a custom
role can name only the kind that it relays ([O31](#05-options-and-decisions)).

| Kind | Prefixes it accepts | Payload | Ships in |
|---|---|---|---|
| `approval` | `tool_approval:` | `Approval` | fix |
| `authorization` | `tool_authorization:`, `undo_authorization:` | `AuthorizationAnswer` | fix |
| `reconcile` | `tool_reconcile:` | `ReconcileAnswer` | phase 2 |
| `undo` | `tool_undo:` | the undo request | phase 3 |
| `demotion` | `tool_demotion:` | `DemotionClear` | phase 1 (#2996) |

- Each kind has two routes:
  `POST /workflows/{id}/agent-answers/{kind}/{signal_name}` and
  `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/{kind}/{signal_name}`.
- `{kind}` is a literal segment, not a path parameter. So each kind is its
  own route template, and a role names it
  (`crates/autumn-harvest-plugin/src/roles.rs:241-249`).
- The by-id form serves a durable agent, whose execution id changes at
  continue-as-new.
- A connect relay then holds the `authorization` routes only. It cannot
  send an approval `Edit`, a reconcile `ClearAll` or an undo.
- Each route joins `CLASSIFIED_ROUTES` as `Mutating` and joins
  `ADMIN_SCOPE_ROUTES`. Each takes `require_admin` as a route layer.
- The doc of `ADMIN_SCOPE_ROUTES` names token management as its only reason
  (`crates/autumn-harvest/src/audit.rs:1003-1012`). The fix adds the answer
  grant as a second reason.
- The answer grant is the `admin` scope, or a custom role that names the
  route of the kind. The `harvest-operator` role does not reach it.
- A deployment adds one role per relay, such as `agent-approver` for the
  `approval` routes and `agent-connect-relay` for the `authorization`
  routes.
- Here "role" means a management API role. It is not a step role of
  [section 1.5](#15-units-and-the-pivot-rule).
- An API token has no role, only a scope
  (`crates/autumn-harvest-plugin/src/api_token.rs:97-108`). So a relay
  that authenticates with a token needs an `admin` token, which can also
  mint tokens ([O33](#05-options-and-decisions), R37).
- A relay that needs a narrow grant authenticates through the role layer
  instead, for example with a session. The upgrade guide states this.
- Under a declared auth boundary with no role layer, the embedder admits
  the caller. A `HarvestAuthorizer` sees the route class, the method and the
  path, so the embedder can narrow the grant
  (`crates/autumn-harvest-plugin/src/authz.rs:130-158`).
- A route takes a name under a prefix of its own kind only. Any other name
  gets `400`, also a reserved name of another kind.
- It decodes the payload as the type of its kind. An undecodable payload
  gets `400`, and no signal goes in.
- The `reconcile` route writes `answered_by` from the audit actor into the
  payload. The `undo` route writes `requested_by`. Each overwrites a value
  that the caller sent.
- It stores the caller key under `agent_answer:`, as stated above.
- It calls the inner `deliver_signal` of `signal_workflow`, never the public
  handler. So the public handler has no bypass flag. `deliver_signal` holds
  live-attempt routing, the idempotency key and the payload cap.
- The by-id form resolves the business id, then calls `deliver_signal`.
- It writes one audit row per request under a new operation,
  `workflow.agent_answer`, with the actor and the signal name.
- `workflow.agent_answer` joins `AUDITED_OPERATIONS`
  (`crates/autumn-harvest/src/audit.rs:1021`). Each answer route joins
  `ALL_MUTATION_ROUTES` with it (`audit.rs:1306`). The guard
  `audit_coverage_all_mutation_routes_declared` then covers each route.

**The SQLite answer routes.** The SQLite API has its own router
(`crates/autumn-harvest-plugin/src/sqlite/api.rs:197-266`). Without these
routes, a SQLite app could answer a wait only from in-process Rust.

- The same answer routes join the SQLite `routes()`. Each takes
  `crate::api::require_harvest_admin` as a route layer, as the SQLite admin
  reads do (`sqlite/api.rs:282-313`).
- They decode the prefix, stamp the actor, store the key and audit, as on
  Postgres.
- The id form delivers through `signal_routed`
  (`crates/autumn-harvest-plugin/src/sqlite/handle.rs:433`). The by-id form
  delivers through `signal_by_workflow_id` (`sqlite/handle.rs:458`).

**Clients of the answer routes.**

- The CLI gets `harvest agents answer <exec> <kind> <signal_name>`, with
  `--payload-json`, `--payload-file` and `--idempotency-key`. A `--by-id
  <workflow_name> <workflow_id>` form posts to the by-id route.
- `harvest workflow signal` keeps the generic route. For a reserved name it
  prints the `403` and names `harvest agents answer`.
- Vantage gets an answer form on the workflow detail page. It posts to
  `POST /ui/workflows/{id}/agent-answers/{kind}`, under the
  `require_harvest_admin` route layer, as the terminate form is
  (`ui/router.rs:80-83`). So only an admin session answers there.
- A custom role that names only the API answer routes uses the API or the
  CLI, not Vantage.
- MCP Tasks offers no answer to a reserved wait. An MCP Tasks client that
  answered an approval as an elicitation moves to the answer route.

**What stays open.**

- Engine calls (`signal::send_signal*`) and workflow calls
  (`ctx.signal_external_workflow*`) stay open. They are embedder code, so
  the embedder owns their trust ([O30](#05-options-and-decisions)).
- A parent or peer workflow may still send any name. No in-tree agent sends
  a reserved name. No agent tool sends a signal under a name that the model
  chooses.
- `harvest.entity.op` stays on the generic route. It is the op channel of a
  durable agent (`crates/autumn-harvest-cli/src/agents.rs:402`). The
  receiver narrows a peer mandate by its own local mandate
  (`crates/autumn-harvest-agent/src/agent/mod.rs:2324`).
- `refine_approval:` stays on the generic route for now. Open question 28
  asks whether to reserve it.

**Phase.** The fix of the shipped gap does not depend on this design. It
gets its own issue, and it should land before phase 1.

**Status: landed.** The commits of the fix cite #2972. The changes from this
plan are in [As built](#as-built).

- It ships both constants, the refusal at each generic ingress, the build
  check of bindings and the `agent_answer:` key prefix.
- It ships the `approval` and `authorization` answer routes on both
  backends, the CLI command, the Vantage answer form and the call-site
  audit.
- It changes behaviour. A client that answers an approval or an
  authorization on a generic ingress gets `403`. It moves to the answer
  route of its kind.
- The affected clients are `harvest workflow signal`, the Vantage signal
  form, an MCP Tasks client and the MCP tool `signal_{wf}`. So is an app
  relay that posts to the generic route.
- The changelog fragment and the upgrade guide say so. The fix also
  updates the pages that name the wait names: `docs/agent-adapter.md`
  section 5, `docs/agent-mesh.md` section 8 and ADR 0022.
- Phase 1 does not depend on it. `Shadow` changes no decision.
- Phase 2 depends on it, because phase 2 first allows `Enforce`. The
  phase 2 gate includes the tests below. If the fix has not landed, phase 2
  ships it.
- Phase 2 adds the `reconcile` answer routes. Phase 3 adds the `undo`
  answer routes, the post-terminal route and the `agent_compensation`
  workflow. The fix already put `agent_compensation` in
  `RESERVED_WORKFLOW_TYPES`, so phase 3 does not add it again.

**Tests.**

| File | Case | Phase |
|---|---|---|
| `crates/autumn-harvest-plugin/tests/reserved_signal_namespaces.rs` (new) | For each reserved prefix, `POST /workflows/{id}/signal/{signal_name}` gets `403` `reserved_signal_namespace`. This holds for a `mutate` token, an `admin` token and an admin session. No signal row lands, and one failed audit row names the actor. | fix |
| same | The same cases on `POST /workflows/by-id/{workflow_name}/{workflow_id}/signal/{signal_name}`. | fix |
| same | A reserved forge on the by-id signal route with an unknown business id gets `403`, not `404`. | fix |
| same | A percent-encoded reserved name, such as `tool_approval%3A0%3A0%3Ac1`, on the generic signal route gets `403`. | fix |
| same | A keyed delivery through the answer route, then a keyed forge with the same key on each generic route: `403`, never the `202` replay. | fix |
| same | An ordinary signal with a key under `agent_answer:` gets `400`. An answer with the key that the forger tried first then lands. | fix |
| same | `signal-with-start` with a reserved `signal_name` gets `403`, against a live run and against a new id. No run starts. One failed audit row has `OP_WORKFLOW_SIGNAL_WITH_START`. | fix |
| same | `POST /batch-operations` with a `Signal` action and a reserved name gets `403` at submit. | fix |
| same | The MCP tool `signal_{wf}` with a reserved name gets `403`. | fix |
| same | MCP Tasks shows a parked approval as text, not as an elicitation. `tasks/update` with an answer to it is refused, and the call stays parked. | fix |
| same | The `approval` route refuses an unreserved name with `400`, a `tool_authorization:` name with `400` and an undecodable `Approval` with `400`. A valid `Approve` releases the parked call. | fix |
| same | The `approval` route refuses a `mutate` token with `403` and admits an `admin` token. One `workflow.agent_answer` audit row names the actor and the signal name. | fix |
| same | A route walk covers `CLASSIFIED_ROUTES`, the MCP routes, the Vantage routes and the SQLite routes. Each route that carries a signal name or answers a wait refuses a reserved name. Each route that can start a run of a named type refuses a reserved type. | fix |
| `crates/autumn-harvest/tests/integration/audit_tests.rs` | `audit_coverage_all_mutation_routes_declared` covers each answer route under `workflow.agent_answer`. | fix |
| `crates/autumn-harvest-plugin/tests/ui_integration.rs` | The Vantage signal form with a reserved name shows the refusal and sends nothing. The audit row has `SOURCE_UI`. The answer form answers an approval for an admin session. | fix |
| `crates/autumn-harvest-plugin/tests/sqlite_plugin.rs` | The SQLite signal, by-id signal, signal-with-start, MCP tool and MCP Tasks answer each refuse a reserved name. | fix |
| same | The SQLite `approval` route answers an approval and refuses an unreserved name with `400`. The by-id form reaches a durable agent. | fix |
| `crates/autumn-harvest-plugin/tests/custom_roles.rs` | A role that names only the `approval` routes answers an approval and gets `403` on the `authorization` routes. `harvest-operator` gets `403` on each answer route. A role that names the generic signal route still gets `403` for a reserved name. | fix |
| `crates/autumn-harvest-plugin/tests/connector_integration.rs` | A connector binding and a webhook binding that name a reserved prefix each fail the plugin build. | fix |
| `crates/autumn-harvest-cli` tests | `harvest agents answer` posts to the answer route of its kind, with the name percent-encoded. | fix |
| `xtask` tests | `audit signal-send-sites` fails on an unclassified call of `send_signal_with_codecs` in a fixture. | fix |
| `crates/autumn-harvest-agent/src/approval.rs` unit tests | `approval_signal` and `authorization_signal` each return a name under a prefix of `RESERVED_SIGNAL_PREFIXES`. Phases 2 and 3 add their name builders to this test. | fix |

The phase 2 and phase 3 records add the rows that use the answers.

#### As built

The fix landed as planned above, with the changes below. Each one is
recorded here so that the plan and the code agree.

**Where the constants live.**

- `crates/autumn-harvest-agent/src/reserved.rs` holds
  `RESERVED_SIGNAL_PREFIXES`, one constant per prefix,
  `RESERVED_WORKFLOW_TYPES`, the lookups `reserved_signal_prefix`,
  `is_reserved_signal_name` and `is_reserved_workflow_type`, and
  `AnswerKind`. The agent crate root re-exports each one.
- `AnswerKind` maps a kind to its route segment and its accepted prefixes.
  It is not `#[non_exhaustive]`. So the `reconcile` and `undo` kinds of
  phases 2 and 3 break each `match` until the code handles them.
- The engine crate cannot depend on the agent crate. It holds the four
  route templates in `autumn_harvest::audit::AGENT_ANSWER_ROUTES`. A plugin
  test and a CLI test compare their own copies with that list.

**The reserved type.** `RESERVED_WORKFLOW_TYPES` holds `agent_compensation`
now, as stated above. The refusal reaches more ingresses than the plan
lists:

- Postgres: start, signal-with-start, update-with-start, `batch_start`,
  schedule create, schedule update, rerun, fork, the DAG trigger route and
  the completion trigger create route.
- The completion trigger route has no audit operation. So its refusal
  writes no audit row.
- A `batch_start` with one reserved item refuses the whole batch.
- Schedule trigger-now, schedule backfill and DLQ replay stay open. Each
  one runs a stored schedule or re-queues a run that exists. No API path
  can now store a schedule of a reserved type.
- MCP: the tool list leaves out each reserved type, with a warning log. So
  no `start_{wf}` or `start_{dag}` tool and no MCP Tasks tool starts one.
- SQLite: start, signal-with-start, schedule create, schedule update and
  the DAG trigger. A SQLite schedule update refuses a stored code schedule
  of a reserved type, as the Postgres update does. The webhook and
  connector trigger of the SQLite backend refuses the type too, with no
  audit row, because it has no request context.
- Reset and `batch_reset` stay open. Each one continues a run that exists,
  from its own history and input.

**The refusal of a reserved name.**

- The body of a `403` is `{error, error_code, reserved_prefix,
  answer_kind, answer_route}`. `answer_route` is `null` for
  `tool_reconcile:`, `tool_undo:` and `undo_request:`, which no route
  accepts yet. The route has the form of the refusing ingress, by id or by
  business id.
- A batch `Signal` action is refused at submit. A dry run is not, because
  a dry run checks no signal and writes nothing.
- The Vantage signal form shows the refusal on the page with status `200`,
  as it shows its other errors.
- MCP Tasks: `tasks/update` refuses an answer to a reserved wait with the
  JSON-RPC error `-32602`, not HTTP `403`. The error data is the `403` body
  above. The refusal writes one failed `workflow.signal` row with the route
  `MCP tasks/update`. A reserved wait reads as `working`, with the status
  text `waiting for an agent answer: <name> (answer it on <route>)`.
- The MCP tool `signal_{wf}` checks first, before the ownership check. Its
  refusal row has the route `MCP tool: signal_{wf}`.
- A refusal on a SQLite tenant route names the tenant in its audit route.

**The answer routes.**

- A name of another kind, or an unreserved name, gets `400` with the error
  code `answer_kind_mismatch`. A payload that does not decode gets `400`
  with `undecodable_answer`. Each `400` body also holds `answer_kind` and
  `accepted_prefixes`.
- The route delivers the decoded payload, encoded again. So an unknown
  field is dropped and a default is filled in. The agent reads exactly
  what the route checked.
- `NewAuditRecord` has no field for the signal name. So the audit row of
  an answer holds the decoded name in its route, in place of
  `{signal_name}`.
- Neither `Approval` nor `AuthorizationAnswer` has an actor field. So the
  fix stamps no actor. The `reconcile` and `undo` routes of phases 2 and 3
  do.
- On Postgres, a body that is not JSON fails in the `Json` extractor. It
  gets a `4xx` with no audit row. On SQLite and in Vantage it gets `400`
  `undecodable_answer` with a row.
- The SQLite by-id route delivers through `HarvestSqlite::signal_by_key`,
  the command under `signal_by_workflow_id`. It returns the resolved
  execution id, which the by-id answer carries.
- The Vantage answer form writes its row under the API answer route, with
  the source `ui`. Only an admin session sees the form. The auth layers see
  Vantage under `/ui`, so `requires_admin_scope` also matches
  `POST /ui/workflows/{id}/agent-answers/{kind}`. A `mutate` token and
  `harvest-operator` get `403` there. The handler checks the grant again,
  because `require_harvest_admin` admits each token or role principal. A
  custom role that names the API answer routes does not pass.
- On Postgres, each delivery exit of `deliver_signal` writes one failed
  row, the payload cap and the schema gate included. So each request that
  reaches an answer handler writes one row, as on SQLite. The scope and
  role layers refuse a caller without the grant first, with no row.
- Each answer row records the caller key, not the stored
  `agent_answer:` key, on both backends.

**The call-site audit.** `cargo xtask audit signal-send-sites` parses the
plugin source with `syn`. Its allow list `SITES` holds 21 calls when the fix
lands. Each entry names a file, an enclosing function, a callee and a call
count. A second call of a listed callee in one function fails too.

| Mark | Sites |
|---|---|
| `reserved-checked` | `api/signal_query.rs` `deliver_signal`, `api/signal_with_start.rs` `signal_with_start_workflow`, `ui/workflow_actions.rs` `signal_workflow_ui`, `mcp_tasks.rs` `sqlite_tasks::answer`, four in `sqlite/api.rs` and one in `sqlite/triggers.rs` |
| `embedder-api` | Four in `sqlite/agent.rs`, three handle methods in `sqlite/handle.rs` and the driver wrappers in `sqlite/driver.rs` |

**The build check.** A connector binding or a webhook trigger that names a
reserved signal panics at `HarvestPlugin::build`, as every other binding
check does. A binding that names a reserved workflow type is not refused
at build. The start route refuses it at run time with `403`.

**Where the tests live.** The table above names one file for most rows. The
code puts some of them elsewhere:

- The answer route rows and the route walk are in submodules of
  `crates/autumn-harvest-plugin/tests/reserved_signal_namespaces.rs`. A
  Vantage walk reads the forms of the admin detail page, because Vantage has
  no route list.
- The start half of the walk is `support/start_walk.rs`. It derives each
  mutating route that names a workflow or a DAG, holds a start word, or
  takes a type field. Each one is a start that the walk sends, or an entry
  with the reason that it starts no run of a named type. The Postgres and
  SQLite walks share it.
- The MCP rows are in
  `crates/autumn-harvest-plugin/tests/mcp_tools_integration.rs` and
  `crates/autumn-harvest-plugin/tests/mcp_tasks_integration.rs`.
- The SQLite rows are in the `reserved_parity`, `auth_parity` and
  `trigger_parity` modules of
  `crates/autumn-harvest-plugin/tests/sqlite_plugin.rs`.
- The test of each failed audit row of a refusal is
  `a_reserved_signal_refusal_writes_one_failed_audit_row` in
  `crates/autumn-harvest-plugin/tests/authz_integration.rs`.

---

## 2. Replay and upgrade

### 2.1 Mode

At `drive()` start and at each durable op start, a task that opts in runs
five steps:

1. `ctx.try_wait_for_signal(REVERSIBILITY_PROBE)`, the probe of
   `notice_gate` (`workflow.rs:2229-2234`);
2. the `agent_reversibility` patch;
3. `ctx.side_effect("agent.reversibility.mode", ...)` records the
   effective `RevMode`. The closure reads the ceiling through
   `ctx.state::<AgentHarness>()` and takes the lower rank of the opt-in and
   the ceiling;
4. the effective mode is the recorded mode. A recorded `Unknown` takes the
   contained-panic path ([M7](#04-conflicts-resolved-against-the-code));
5. the later phase patches of [section 2.2](#22-patch-ids), only when the
   effective mode is not `Off`.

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
- Phase 2 allows `Enforce`. #3031 lifted the refusal when the phase 2 gate
  closed. The builder still refuses `Unknown`, and the clamp of a class
  that is not `HarnessVerified` stays until phase 3.

The mode rules of #2983:

- The rank is `Off < Shadow < Enforce < Unknown`. `RevMode::rank` gives it
  with an exhaustive match.
- An unknown opt-in is an opt-in. It records the marker. Its effective mode
  is the ceiling, so it never reads as `Off`.
- Replay never recomputes the mode from a decoded opt-in. So an old worker
  and a new worker cannot diverge, and a later mode may take any rank.
- The builder refuses an `Unknown` ceiling. Profile registration cannot
  fail yet, so it keeps an `Unknown` opt-in. That opt-in takes the
  ceiling, which is never `Unknown`. So a live recording is never
  `Unknown`.
- `None` and `Some(Off)` ask nothing. An `agent_loop` run reads the task
  opt-in. A durable agent op reads the profile opt-in. `agent_sample` and
  `agent_sweep` read the opt-in of their input through the ceiling.
  `agent_draws` reads no opt-in in phase 1, so its draws run `Off`.
- An activity reads an unknown mode as the strictest mode that it
  implements.
- Children and draws ask no value patch. They use vocab 1.

| Mode | Behaviour |
|---|---|
| `Off` | Today's behaviour. Every old history replays as `Off`. |
| `Shadow` | Computes classes, cells, pivot state and the pending set. Records would-be Ask and Deny counts, violations and unclassified outcomes. Treats a would-be Ask as approved. Under the phase 3 patch it records the patch marker only: no capture, no guarded write, no token, no registry and no compensation, and its classes keep the clamp ([phase 3 record][p3], "Decision (Shadow mode)"). Changes no other decision. |
| `Enforce` | Adds the table layer, the pivot rule, the pending gate, the reconcile, the fan-out bound of 1 and the speculative rule. Denies a turn with no `classes` with "call the tool again". |
| `Unknown` | A mode of a newer release. It is never a ceiling. A recorded `Unknown` fails the workflow task through M7. An activity reads it as its strictest mode. |

### 2.2 Patch ids

| Patch id | Gates | Phase |
|---|---|---|
| `agent_reversibility` | the mode side effect, the gate, unit state and the fan-out bound | 1 |
| `agent_reversibility_value_<name>` | one new enum value each; `vocab` is 1 plus the number that pass | 1 on |
| `agent_reversibility_unknown` | the reconcile activity, the pending gate and the outcome mapping | 2 |
| `agent_reversibility_compensation` | `agent_tool_capture`, `agent_tool_effect`, the registry and `tool_undo` | 3 |

The workflow asks each patch at the point that [section 2.1](#21-mode)
fixes. A run that started under an earlier phase keeps its commands on
replay.

### 2.3 Drain precondition and old workers

- The operator raises the ceiling above `Off` only after old workers
  drain. An app sets the opt-in only after the same drain. This is the
  liveness precondition for every phase.
- `rev` dropped by an old tool-call worker: the call runs with no re-check.
  The outcome has no class, so it lands `Unknown`: P for a shared call.
  R11 in the [phase 1 record][p1] covers this case.
- `precondition` and undo intents travel only to `agent_tool_effect`. An old
  worker releases the task by capability miss, so it never runs the write
  unguarded. R12 in the [phase 3 record][p3] covers this case.
- `ModelTurnRequest.rev` dropped by an old model-turn worker: the turn has
  no `classes`. `Enforce` denies each non-workflow call. `Shadow` counts the
  turn as unclassified.
- Under `Shadow` and `Enforce`, an outcome with no kind maps to `Unknown`,
  not reconcilable, when `is_error`. Otherwise it maps to `Effect`, and to
  `Unknown` when it holds no class. Phase 1 uses the same rule (#2995). The
  outcome is recorded, so the mapping is deterministic.
- A dropped `attended` or waiver list makes a run stricter. A dropped
  follow-up seed starts the follow-up `Committed`. R16 in the
  [phase 1 record][p1] covers the seed.
- A catch-all value in workflow code fails the workflow task through the
  contained-panic path ([M7](#04-conflicts-resolved-against-the-code)). The
  activity clamps any value outside `vocab` up to the next known value, so
  `Irreversible` stays reachable.
  - A waiver is the exception. The workflow drops an `Unknown` waiver,
    because a dropped waiver only raises a cell (#2981).
  - The seed phase is the exception too. A reader maps a seed value that is
    unknown or outside the op's vocab to `Breached` (#2983).
- A phase 2 workflow drops a phase 3 `ToolOutcome.undo`, so that call is
  not compensable. A phase 2 worker refuses a `ReconcileRequest` with a
  capture. The call stays gated (#3011).

The always-on activity fixes P1 to P3 are in the [phase 2 record][p2].

### 2.4 No new event rewriter

Nothing writes `harvest_events`. The two sanctioned rewriters, erasure and
codec rotation, stay the only ones. No exception joins the list in
`CLAUDE.md`.

---

## 3. Invariant notes

| Invariant | Effect of this design |
|---|---|
| New `WorkflowEvent` variant | None. Reconcile, capture and compensation are activities. Unit state folds from recorded outcomes, signals and side effects. |
| Postgres migration | None in phases 0 to 4. Phase 5 adds one (#3068). It creates the three ledger tables and alters no hot table. It follows the naming and lock rules of the storage section of the [phase 5 record][p5]. |
| SQLite schema | One additive column, `harvest_tasks.reclaims`, through `schema::migrate`. The [phase 2 record][p2] adds it. Phase 5 adds three tables and their guards through `schema.rs` (#3068). |
| Diesel table width | Phases 0 to 4: no `table!` changes. Phase 5 adds three `table!` declarations: `harvest_write_ledger`, `harvest_write_ledger_keys` and `harvest_write_ledger_cursor` (#3068). Each has 32 columns or fewer. No existing table gets wider. |
| Ledger profiles | `docs/ledger/autumn-harvest-sqlite/queue.toml` changes for the claim `SELECT` and the two reclaim statements. No Postgres query text changes before phase 5. The [phase 2 record][p2] changes the SQLite profiles. The [phase 5 record][p5] adds the profiles of both backends. |
| `harvest_events` append-only | No new writer ([section 2.4](#24-no-new-event-rewriter)). |
| Decision owner fence | No new lock. The new activities take no owner row. |
| Agent overlays and refine policy | The keys `waivers`, `attended` and `reversibility` form `GATE_KEYS` beside `POLICY_KEYS`. `policy_key` refuses both lists. No overlay or policy row changes. |
| Erasure | Tokens and inline before-images sit in erased payload fields. The compensation run holds refs and codes only. A remote before-image expires, and a fixed hook discards it. The export holds keyed digests. Postgres erasure and the SQLite key-destroy API delete the key. Retention deletes it with the run. No ledger row changes (#3068). |
| Search attributes | `agent_unknown_outcome` and `agent_compensation_of`. |
| Management API routes | The fix of [section 1.6](#16-reserved-signal-namespaces) adds a pair of answer routes per kind to `CLASSIFIED_ROUTES` and `ADMIN_SCOPE_ROUTES`, and one audit operation. Phase 1 adds the demotion kind. Phases 2 and 3 add their kinds, and phase 3 adds the post-terminal route. Each generic signal ingress refuses a reserved name. Each generic start ingress refuses a reserved workflow type. |
| Recorded bytes | A run with no opt-in and no fault records the same bytes. |

---

## 4. Verus proof targets

The proofs go in `formal/verus/src/agent_reversibility.rs`, beside
`agent_authorization.rs`, with copies that equal their specs. The kernel
lives in `crates/autumn-harvest-agent/src/reversibility/kernel.rs`.
Regenerate `formal/verus/contracts.txt` with `UPDATE_VERUS_CONTRACTS=1`.

Each phase record holds its rows and keeps the source numbers.

| Targets | Record |
|---|---|
| V1 to V6 | [phase 0][p0] |
| V7 to V10 | [phase 1][p1] |
| V11 to V16, and the note on `earlier_starts` soundness | [phase 2][p2] |
| V17 to V24, and the TLA action of `AgentWorkspaceRetention.tla` | [phase 3][p3] |

Phases 4 and 5 have no Verus target.

---

## 5. Acceptance criteria

The issue copies this list verbatim.

Each phase record holds the criteria of that phase: [phase 1][p1],
[phase 2][p2], [phase 3][p3] and [phase 4][p4]. Phases 0 and 5 have no
criterion of their own. This record holds the two criteria that span every
phase. A question in [section 7](#7-open-questions) asks how the tracking
issue copies the split list.

- A run with no opt-in and no fault records the same bytes as before. A
  history from before each patch replays unchanged under
  `for_replay_strict`.
- No new `WorkflowEvent` variant and no new writer of `harvest_events`
  land. No Postgres migration lands in phases 0 to 4. The sanctioned
  writer list in `CLAUDE.md` does not change.
- No generic signal ingress of the management API delivers a name under a
  reserved prefix of [section 1.6](#16-reserved-signal-namespaces), for any
  caller, on either backend. Of the management API routes, only the answer
  route of its kind delivers one, under the answer grant. This holds before
  phase 2 allows `Enforce`.

Tests: each phase record holds its test rows. A phase 1 row that names
`Enforce` lands in phase 2, when the ceiling first allows `Enforce`
([section 2.1](#21-mode)).

---

## 6. Phased plan

### 6.1 Audits every phase passes

Each phase lands behind its gate. A phase also passes these audits:
`cargo xtask audit comment-hygiene --base origin/trunk-dev`,
`audit ledger-profiles`, `audit diesel-table-width`, `audit root-files` and
`audit corpus-link-check`. Once the reserved-namespace fix lands, a phase
also passes `audit signal-send-sites`.

### 6.2 Phase index

Each record holds the full Ships, Gate and Risk bullets of its phase.

| Phase | Record | Scope | Gate | Ships, in brief | Status |
|---|---|---|---|---|---|
| 0 | [Agree the types][p0] | The types, the built-in declarations and the pure kernel | V1 to V6, the wire and kernel unit tests, the declaration table test and `reversibility_docs.rs` | ADR 0023, these records, a changelog fragment, the guide section, the phase 0 Tool API rows, the startup lint | landed |
| 1 | [Shadow first][p1] | Classes, the table layer, the mode, units, waivers, `attended`, the fan-out bound and the speculative rule | V7 to V10 and the `Shadow` test rows of phase 1 | `ModelTurn.classes`, the activity re-check, the patch and vocab, unit state, the shadow counters and a guide section; `Shadow` only | landed |
| 2 | [The unknown outcome][p2] | The four paths, `earlier_starts`, the reconcile and the pending gate | V11 to V16, the phase 2 test rows, the phase 1 rows that name `Enforce`, the conformance scenario and the tests of [section 1.6](#16-reserved-signal-namespaces) | `ErrorKind::Refused`, `OutcomeKind`, P1 to P4, the SQLite column, `agent_tool_reconcile`; allows `Enforce` | landed |
| 3 | [Compensation][p3] | Keys, capture, fences, tokens and undo | V17 to V24, a TLC run of `AgentWorkspaceRetention.tla` and the phase 3 test rows | `agent_tool_capture`, `agent_tool_effect`, the registry, `tool_undo`, `agent_compensation`; lifts the class clamp | landed |
| 4 | [MCP][p4] | The import adapter, the manifest and the export hints | The phase 4 test rows | The adapter, the manifest and the `reversibility` argument of `#[workflow(mcp)]` | landed |
| 5 | [Write ledger export][p5] | The opt-in export, on both backends | The phase 5 test rows | The export, its Postgres migration, its SQLite tables and its Ledger profiles | built, gate open |

`Enforce` stays opt-in per task or profile. An operator turns it on only from
shadow data.

**Phase 5 status (#3076).** The code of phase 5 is built on both backends,
and its end-to-end case passes on each. The gate stays open. The
[gate walk][p5gate] of the phase 5 record lists the open rows: the
codes-only row of a terminal timeout or cancel, the conformance scenario,
and the `SQLite` audit-row check (issues #3142 and #3143). The status
becomes landed when no row is open.

**The reserved-namespace fix.** It is not a phase of this design. It closes
a gap in code that ships today, so it gets its own issue and should land
before phase 1. Phase 2 depends on it, and ships it if it has not landed.
[Section 1.6](#16-reserved-signal-namespaces) holds its scope and tests.
Status: landed. [As built](#as-built) records how the code differs from the
plan, such as `agent_compensation`, which the fix already reserves.

---

## 7. Open questions

This record keeps the cross-cutting questions. The other questions keep
their numbers and live in the phase records:

- 1 to 7: the [phase 2 record][p2];
- 9 to 15, 23 and 24: the [phase 3 record][p3]. #3033 closed 10, and
  #3034 closed 12;
- 17, 18, 20 and 21: the [phase 1 record][p1]. #2981 closed 20, and
  #2982 closed 21 in [section 1.3](#13-wire-shapes). #2994 narrowed 18;
- 19 and 22: the [phase 0 record][p0]. #2980 closed 22;
- 26: the [phase 5 record][p5]. #3068 closed 26;
- 27: the [phase 4 record][p4]. #3053 closed 27.

This record keeps questions 8, 16, 25, 28, 29 and 30.

The phase 1 decisions #2994, #2995 and #2996 had no number. The
[phase 1 record][p1] holds them in its sections 5.3 and 5.4. They leave
question 30 open, so `swarm_renew` stays P.

The phase 2 decision #3011 had no number either. It fixes the `reconcile`
signature from phase 2 on. [M3](#04-conflicts-resolved-against-the-code)
and section 5.1 of the [phase 2 record][p2] hold it.

**8.** A catch-all in workflow code relies on the contained-panic path, which
ends after `workflow_panic_max_attempts`. Does the engine need a call that
re-queues a workflow task for a newer worker with no strike?

**16.** Lenient sub-saga mode and dependency-scoped freezing wait for shadow
data.

**25.** A hold window that races a durable timer against a cancel signal.

**28.** Should `refine_approval:` join the reserved namespaces? It has the
same exposure. A forged `Edit` puts a new overlay version within the
ceilings, then activates it
(`crates/autumn-harvest-agent/src/refine/gate.rs:95-101`). The overlay
routes have no put (`crates/autumn-harvest-plugin/src/agent_profile_api.rs:45-48`).
So a forged `Edit` does more than the `mutate` scope can do on those
routes. But `harvest agents profile approve` posts to the generic route
(`crates/autumn-harvest-cli/src/agent_profile.rs:232`, `:862`). A
reservation needs a CLI change and a choice of grant for refine decisions.

**29.** Should an API token carry a narrow answer grant? Today a token has
the scope `Read`, `Mutate` or `Admin` only
(`crates/autumn-harvest-plugin/src/api_token.rs:97-108`). So a token relay
needs an `admin` token (R37). A token that carries a role, or a list of
routes, would let a chat approval bot hold the `approval` routes only. O32
rejects a new rung on the scope ladder.

**30.** How does the workflow read the fixed Local list from a recorded
fact? `swarm_renew` records the same `CallClass` as an app tool of that
name. Until this closes, it takes the role of its class (#2980).

### Questions that the split raises

- This record owns every K and M row, also where one phase uses a row. K1,
  K2 and K11 bind phase 2. K5, K6 and K7 bind phase 3. K10 binds phase 1.
  K12 binds phase 5.
  Should a phase-specific K row move to its phase record?
- The acceptance criteria now span five records (the hub and phases 1 to
  4). Does the one tracking
  issue copy the hub list plus each phase list, or does each phase get its
  own issue?
- The phase 0 guard `reversibility_docs.rs` checks the hub and each phase
  record. From phase 4 on, it also checks that the gate walk of the phase 4
  record names a test for each case of its section 9.

[p0]: DESIGN-2972-0-types.md
[p1]: DESIGN-2972-1-shadow.md
[p2]: DESIGN-2972-2-unknown-outcome.md
[p3]: DESIGN-2972-3-compensation.md
[p4]: DESIGN-2972-4-mcp.md
[p5]: DESIGN-2972-5-ledger-export.md
[p5gate]: DESIGN-2972-5-ledger-export.md#10-gate-and-what-it-ships
