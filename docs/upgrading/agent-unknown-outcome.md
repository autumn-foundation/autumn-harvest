# Upgrading: agent tool calls with an unknown outcome

Phase 2 of issue #2972 lets the harness tell a tool call that changed
nothing from one whose outcome is unknown.
[`DESIGN-2972-2-unknown-outcome.md`](../design/DESIGN-2972-2-unknown-outcome.md)
holds the design. Each change of the phase that an app can see has its own
numbered section here. Read the two sections below before you deploy the
phase, and before you roll a worker back.

## Drain before the opt-in or a ceiling above `Off`

A run that passed the phase 2 patch records what a worker of the previous
release does not know. The
[hub drain precondition](../design/DESIGN-2972.md#23-drain-precondition-and-old-workers)
is the rule for every phase of issue #2972. In phase 2 it reads:

1. Deploy this release to every worker of the agent workflows, on Postgres
   and on SQLite. Keep each ceiling at `Off`, and set no new opt-in.
2. Register `agent_tool_reconcile` on each of these workers (section 9).
   `activities()` and `sqlite::register` already hold it.
3. Wait until no worker of the previous release runs.
4. Set the opt-in on a task or a profile, and raise the ceiling to `Shadow`.
   Raise it to `Enforce` only from the `Shadow` counters of that agent kind
   (section 14).

The order matters because an opted-in run whose mode is `Shadow` or
`Enforce` asks the patch `agent_reversibility_unknown` (section 6). A
worker of the previous release does not ask it. It also sends no approval
name and schedules no reconcile, so it cannot replay such a history. Under
a ceiling of `Off` the run asks no phase 2 patch.

The fault paths of sections 4, 5 and 7 need no drain. They act inside the
tool-call activity in every mode, and the
[phase 2 record](../design/DESIGN-2972-2-unknown-outcome.md#61-always-on-activity-fixes)
says why they carry no replay risk. The SQLite column of section 3 needs
none either, because an older build still opens the file.

## No rollback below phase 2 while `agent_unknown_outcome` is set

A rollback of a worker below this release is unsupported while any run
carries the search attribute `agent_unknown_outcome` (section 11).
[Section 5.5 of the phase 2 record](../design/DESIGN-2972-2-unknown-outcome.md#55-unknown-outcome-and-reconcile)
gives the reason:

- An older worker drops `AgentState.unresolved` at the next checkpoint,
  because `AgentState` does not refuse an unknown field.
- Workflow code cannot read its own search attributes, so the run cannot
  detect the loss.
- The pending gate of each tool then lifts with no answer. The model can
  call a tool in doubt again, and no person approves the call.

List the runs that carry the attribute:

- Postgres: `list_running_with_search_attrs` with
  `{"agent_unknown_outcome": true}`, once for `agent_loop` and once for
  `agent`.
- SQLite: `list_executions` with
  `ExecutionFilter::new().state("RUNNING").search_attribute("agent_unknown_outcome", json!(true))`.
- The management API: `GET /workflows?state=RUNNING&filter=attrs.agent_unknown_outcome = true`.

Then clear each run before the rollback:

1. Keep the ceiling at `Enforce`. Only a run or a durable op under
   `Enforce` that passed the patch drains an answer or writes
   `AgentState.unresolved`. A durable agent under a lower ceiling keeps
   each entry as it is.
2. Answer each entry on its `tool_reconcile:` signal with the `reconcile`
   answer route (section 13), or send `clear_all`.
3. The workflow drains an answer when it decides the next call of the tool.
   After `not_landed` or `clear_all`, the next call still asks once, and
   the attribute stays until that approval.
4. Lower each ceiling to `Off`. Then roll back only when no running
   execution holds the marker of the patch. An `agent_loop` run must end.
   The current execution of a durable agent must start after its last op
   under `Shadow` or `Enforce`.

A run that does not call the tool again keeps the attribute until it ends.
When `AgentState.unresolved` holds only `ask_once` for a tool, each entry
has an answer. The rollback then loses only the extra ask of the next call.

---

## 1. `ErrorKind::Refused` — API ADDITION

**What changed.** `ErrorKind` has a new value, `Refused` (`refused` in
serde). It means that the tool checked its input before it acted, and
changed nothing. It is not retryable. `AgentError::refused(message)` builds
one (issue #3012).

The built-in tools return it for an argument error:

| Tool | Refused errors |
|---|---|
| `memory` | An input that does not decode, an empty entry, an unknown block, an `old` text with no unique match, and an edit that does not fit. |
| The swarm tools | A call with no session or no workspace, and a missing input field. `SwarmError::Invalid`, `NoMain` and `NoItem` convert to it. |
| `run_code` | An input that does not decode. After 0.12.0, also a request that the sandbox policy denies. |
| `load_skill` and the workflow-run tools | A call of `execute`, which the harness never makes. |

`memory::apply_op` and `memory::apply_labelled_op` return it too, so an app
memory store that calls them returns it as well.

These stay `ErrorKind::Tool`:

- a workspace over its cap after the tool ran, which the model reads;
- a `SandboxError::Denied` of a run, such as a command that does not start
  (in 0.12.0, each policy denial too);
- `SwarmError::Contended`, `Workspace` and `Backend`;
- a memory store that cannot keep flow labels.

**Who is affected.** Code that matches `ErrorKind::Tool` on an error of a
built-in tool, of `apply_op` or of a swarm call. Match `Refused` as well.
`ErrorKind` is `#[non_exhaustive]`, so a `match` on it already has a
wildcard arm and still compiles.

**Stored errors.** A memory store keeps the error of a failed edit with its
key, so a retry fails the same way. A store row now holds the kind
`refused`. A build before this change reads a kind that it does not know
as `tool`. So during a rolling deploy an older worker reads a refused edit
as a `Tool` error. The message is the same.

**What the model reads.** The text of each error is the same. The model
reads the message, not the kind, so no recorded byte of a tool result
changes.

**What to do.** In your own tools, return `AgentError::refused` for an
input that the tool refuses before it acts. Return `ErrorKind::Tool` from a
call that may have acted. The harness reads a `Refused` error of a
compiled-in tool as a call that changed nothing, with the kind `no_effect`
(issue #3017).

---

## 2. `Tool::reconcile` and two `ToolContext` fields — API ADDITION, STRUCT LITERAL BREAK

**What changed.** `Tool` has two new provided methods (issue #3014):

- `reconciles()` says whether `reconcile` can find out whether a call
  landed. The default is `idempotent()`.
- `reconcile(input, capture, ctx)` returns a `Reconciled`: `Landed`,
  `NotLanded` or `Unknowable`. The default runs an idempotent call again
  under the same key and maps its output to `Landed`. An error passes
  through. Any other tool gets `Unknowable`. The default never returns
  `NotLanded`.

`Reconciled` is `#[non_exhaustive]`, and so is each variant. Build a result
with `Reconciled::landed`, `Reconciled::not_landed` or
`Reconciled::unknowable`. A `match` on it needs a wildcard arm. Read that
arm as `Unknowable`.

`reversibility::Classified` and `reversibility::UndoToken` are new opaque
types. They keep the signature of `reconcile` fixed until phase 3 fills
them. No code outside the crate can build one, so `capture` is always
`None` and `Landed.undo` is always `None` in phase 2.

`ToolContext` has two new public fields:

| Field | Type | `ToolContext::new` sets |
|---|---|---|
| `attempt` | `u32` | `1` |
| `approval` | `Option<String>` | `None` |

**Who is affected.** Code that builds a `ToolContext` with a full struct
literal that names every field. That literal no longer compiles. A literal
that ends in `..ToolContext::new(run_id, call_id)` keeps working, as the
`ToolContext` doc asks. `ToolContext` is not `#[non_exhaustive]`, so that
form stays open. An app `Tool` impl needs no change, because each new
method has a default.

**What to do.**

- Build a `ToolContext` with `ToolContext::new` and set other fields after,
  or end a literal with `..ToolContext::new(..)`.
- Override `reconcile` only when the tool can look up a call by its key.
  Override `reconciles` together with it.
- Return `Reconciled::not_landed()` only when a strongly consistent lookup
  by the key found nothing, and the reconcile itself applied a fence. A
  search, or a dedupe of the target, is no fence. Return
  `Reconciled::unknowable` for those.

## 3. SQLite `harvest_tasks.reclaims` — SCHEMA ADDITION

**What changed.** The SQLite task table has a new column, `reclaims
INTEGER NOT NULL DEFAULT 0` (issue #3016). The open of a runtime puts back
each task that it finds `RUNNING`, and so does the start of a drive. Each
of these reclaims now adds 1 to the column. The worker reports
`ActivityContext::earlier_starts()` as the consumed attempts plus the
reclaims. A body that runs again after a crash or a dropped drive
therefore reads at least `1`. Its `attempt` stays the same, as before.

**Who is affected.** An app that reads `earlier_starts()` on SQLite. Before
this change, a crash re-run read `0` there. No public API changed.

**What to do.** Nothing. `SqliteRuntime::open` adds the column to an older
file, and an existing row reads `0`. The change only adds a column, so an
older build still opens the file. An older build does not count a
reclaim.

## 4. The tool timeout is an unknown outcome — BEHAVIOUR CHANGE

**What changed.** A tool call now ends inside the `start_to_close` of its
activity (issue #3018). Before, the open of the workspace, the execute and
the save each had the full tool time budget. Together they could pass the
10-minute bound, and an overrun failed the run.

- The open and the execute end at the deadline of the attempt less
  `harness::SAVE_RESERVE`, one minute. The save ends five seconds before
  the deadline.
- At the end of its budget the call gets its own cancellation on
  `ToolContext::cancel`. It gets a grace of at most 10 seconds to stop.
  Then the harness drops it.
- `ToolContext::deadline` is now the end of the execute budget, not the
  end of the attempt. On SQLite the call has a deadline too. It is the
  `start_to_close` of `agent_tool_call`, counted from the start of the
  body.
- A timed-out call of a tool that is neither confined nor a trusted read
  is an unknown outcome. Its content is
  `{"error":"outcome_unknown","detail":"<tool> may have taken effect. Do not call it again for this."}`.
  Its `ToolOutcome.kind` is `unknown`, with the cause `timeout`. A
  confined tool or a trusted read keeps the old text, with the kind
  `no_effect`.

This applies in every mode, also to a run that does not opt in. A run that
meets no timeout records the same bytes as before.

**Who is affected.**

- An app that reads the text "the tool did not finish within" from a tool
  result. An app `ReadOnly` tool is not a trusted read, so it reads
  `outcome_unknown` now.
- A tool that plans its work from `ToolContext::time_left`. It now sees the
  time to the cut, which is one minute less on Postgres. On SQLite it sees a
  deadline where it saw none.
- A tool that ignores its cancellation. It is dropped 10 seconds after the
  cut, and its result is not used.

**What to do.** Stop a long tool on `ToolContext::cancel`, and keep its
work inside `ToolContext::time_left`. Match `outcome_unknown` where an app
reads the timeout text. A model prompt can tell the model not to repeat a
call whose result reads `outcome_unknown`.

## 5. A failed workspace save no longer runs the tool again — BEHAVIOUR CHANGE

**What changed.** Before, a workspace save that failed after a tool
succeeded failed the activity with a retryable error. The workflow then ran
the tool again from the same head, up to three times (issue #3019).

- A confined tool keeps that re-run. Only a microVM sandbox with no network
  is confined today. Its only effect was the dropped change.
- Any other tool runs once. The call returns the tool output, led by
  `harness::NOT_SAVED_NOTE` and a line break. The note reads "[workspace]
  The file changes of this call were not saved; the workspace is as before
  the call." The result is not an error.
- The head does not move, so the next call reads the workspace as before
  the call. `ToolOutcome.kind` is `effect`.
- A failed open keeps its retryable error and its re-run, because the tool
  never ran. A store error that is not retryable still fails the activity.

The failure is a retryable store error, or a save that does not answer
before five seconds ahead of the deadline. This applies in every mode,
also to a run that does not opt in. A run whose saves succeed records the
same bytes as before.

**Who is affected.**

- An app tool that uses the workspace and relied on the re-run to land its
  file changes. Its changes of that call are lost, and the model reads the
  note.
- An app that reads a run failure after three failed saves. The run now
  goes on, and the model reads the note.

**What to do.** Nothing, for most apps. A tool whose only effect is the
workspace and that must not lose a change can ask the model to call it
again, for example in its description. The model reads the note and can
repeat the call.

## 6. The `agent_reversibility_unknown` patch and the approval name — HISTORY ADDITION

**What changed.** An opted-in run whose effective mode is not `Off` now
asks a second patch, `agent_reversibility_unknown`, right after its mode
(issue #3021). The patch gates the phase 2 commands of the run.

- An `agent_loop` run asks it once at its start. A durable agent asks it
  at each op start. A fan-out child and a draw ask it too.
- An opted-in run under a ceiling of `Off` records the
  `agent_reversibility` marker only, as before.
- A run that passed the patch sends the name of the approval signal of each
  approved call to the tool. The tool reads it in `ToolContext.approval`,
  after an `Approve` or an `Edit`. The tool-call request records it in
  `approval`.
- A run with no opt-in, or with the mode `Off`, records the same bytes as
  before. Its tool reads `approval` as `None`.
- A run that read its mode before this change meets no marker where the
  patch asks. It keeps the phase 1 behaviour to its end, and its history
  replays strictly.

**Who is affected.** An app that sets the reversibility opt-in and a
ceiling of `Shadow`. Its new runs record one more marker. A worker of an
earlier release meets an unknown marker when it replays such a run, and
the run diverges there.

**What to do.** Follow the
[drain order](#drain-before-the-opt-in-or-a-ceiling-above-off) above. A
tool that wants to name the approval behind its effect can read
`ToolContext.approval`.

`AgentHarness::enforce_ceiling_for_tests` was a hidden test hook, not an
API. Issue #3031 removed it when the harness began to allow an `Enforce`
ceiling. [Section 14](#14-the-enforce-ceiling--api-change-behaviour-change)
says what replaces it.

## 7. A tool call does not run again after a re-dispatch — BEHAVIOUR CHANGE

**What changed.** A crash, an orphan reclaim, a lease giveback or a DLQ
redrive can start a tool call again (issue #3020). Before, the call then
ran its tool again, because activity execution is at-least-once. A send or
a payment could land twice.

- `agent_tool_call` passes `ActivityContext::earlier_starts()` to the
  harness, through the new `AgentHarness::tool_call_with_starts`. That
  count includes the starts before a redrive on Postgres, and the reclaims
  after a crash on SQLite.
- A call with an earlier start runs only when a repeat is safe: its tool is
  confined, a trusted read, or `idempotent()`. An app `ReadOnly` tool is
  not a trusted read.
- Any other call does not run. Its content is the `outcome_unknown` text
  of section 4. Its `ToolOutcome.kind` is `unknown`, with the cause
  `rerun`.
- A harness check that refuses a call with an earlier start gives the same
  outcome, unless the tool is confined or a trusted read. The check can be
  the mandate, an unknown tool name, the labels or the effect set, for
  example after a deploy renamed the tool. The earlier start may have
  acted, so the refusal is not `no_effect`.
- `ToolContext.attempt` is now `earlier_starts() + 1`, so a re-run reads 2
  or more. A run after a connect wait is a new activity, so it reads 1.
- On SQLite, `sqlite::register` registers the tool call with
  `SqliteRuntime::register_activity_with_context`. The body reads its
  context and holds the harness itself. So the guard holds also when the
  app holds the shared state map, or replaces it after `register`.

This applies in every mode, also to a run that does not opt in. A call that
starts once records the same bytes as before.

**Who is affected.**

- An app whose tools relied on the re-run after a crash or a redrive, for
  example a read declared `ReadOnly` or a write that is safe to repeat but
  not declared `idempotent()`.

**What to do.** Declare `idempotent()` on a tool whose repeat under the
same key changes nothing. That tool runs again and reads its attempt. An
app that needs the old at-least-once runs for every tool sets
`AgentHarness::rerun_in_doubt(true)`. The guard then stays off, and a
write can run twice. On SQLite, still call `set_shared_state` before
`sqlite::register`, so the workflow reads the reversibility ceiling.

## 8. The workflow reads the outcome kind — BEHAVIOUR CHANGE

**What changed.** A run that passed the `agent_reversibility_unknown`
patch of section 6 now folds each tool call by its recorded
`ToolOutcome.kind` (issue #3022). Before, the workflow read every error as
an unknown outcome.

- `no_effect` and `awaiting_authorization` change nothing in the unit of
  the pivot rule. So a refusal, a refused input and a failure of a
  confined tool no longer commit a unit, and the activity refusal of a
  class above its bound is no violation.
- `effect` takes the role of its live class. An `effect` with no class
  reads as `unknown`.
- `unknown` is P for a shared call. A Local call stays Local.
- An outcome with no kind, from an older worker or a result cap that
  dropped it, reads as `unknown` when it is an error, and as `effect`
  otherwise.
- A kind or an unknown-outcome cause that the binary does not know fails
  the workflow task. The engine dispatches the task again, up to
  `workflow_panic_max_attempts`, so a newer worker can run it.

A run with no opt-in, a run under the mode `Off` and a run that read its
mode before section 6 keep the rule of phase 1. Their histories replay
strictly.

**Who is affected.** An app that sets the reversibility opt-in under a
`Shadow` ceiling. Its `AgentReport.reversibility` counters and its
`harvest.agent.reversibility.*` metrics can show fewer units, pivot asks
and violations, because a call that changed nothing no longer counts.

**What to do.** Nothing for a fleet on one release. Drain the workers of
an older release before you raise the ceiling, as section 6 says. A worker
that sends an unknown kind then always meets a worker that knows it.

## 9. The `agent_tool_reconcile` activity — API ADDITION, HISTORY ADDITION

**What changed.** `activities()` returns one more activity,
`agent_tool_reconcile` (issue #3023). Under `Enforce`, a run that passed
the `agent_reversibility_unknown` patch of section 6 runs it inline after
a tool call whose outcome is a reconcilable `unknown`. It asks
`Tool::reconcile` whether the call landed. The model then reads the output
of a call that landed, a readback text for a call that did not land, or a
text that a person must confirm the call.

- The input is `ReconcileRequest { call, unknown }`. It refuses an unknown
  field, so a worker of this release refuses a later field such as the
  phase 3 `capture`. The call then stays unresolved.
- The activity has `start_to_close` 2 minutes, `schedule_to_close` 10
  minutes and an exponential retry. A failed or timed-out reconcile never
  fails the run.
- The run records the `agent.reversibility.reconcile_fits` side effect
  before each reconcile, and the activity events of the reconcile.
- `sqlite::register` registers the activity too. An app that registers the
  agent activities one by one adds `agent_tool_reconcile_info()`.

No other run schedules the activity. A run under `Off` or `Shadow`, a run
with no opt-in and a run that read its mode before section 6 record the
same bytes as before.

**Who is affected.** An app that registers the agent activities by hand,
and a test that compares the list of `activities()`. Only an
`Enforce` run schedules the activity, and the harness allows `Enforce`
from issue #3031 on.

**What to do.** Register `agent_tool_reconcile` on each worker that runs
the agent workflows, before you raise a ceiling to `Enforce`. A worker
without it cannot run the reconcile. The call then stays unresolved when
`schedule_to_close` ends.

## 10. `AgentState.unresolved` — STATE ADDITION

**What changed.** `AgentState` has a new public field, `unresolved`
(issue #3025). It holds the pending state of each tool whose call had an
unknown outcome, by tool name. The pending gate of the agent adapter guide
reads it.

- An op under `Enforce` that passed the patch of section 6 reads it at its
  start and writes it back at its end. Any other op keeps it as it was.
- It crosses ops and continue-as-new. No control op clears it:
  `ClearTranscript`, `ResetMemory` and `ResetWorkspace` keep each entry and
  the overflow flag.
- An empty map writes no key, so a state with no entry records the same
  bytes as before.
- `reversibility::Unresolved`, `Pending` and `Unresolveds` are now public.
  `Unresolved` is `#[non_exhaustive]`.

**Who is affected.** Code that reads the state of a durable agent, and a
test that compares a whole `AgentState`. Only an agent under `Enforce`
holds an entry, and the harness allows `Enforce` from issue #3031 on.

**What to do.** Nothing to build. Build an `AgentState` with
`AgentState::default()` and set fields after it, because the struct is
`#[non_exhaustive]`. A worker of an older release drops the field at the
next checkpoint, so the entries are lost.
[The rollback limit](#no-rollback-below-phase-2-while-agent_unknown_outcome-is-set)
above says what to do before a rollback.

## 11. The search attribute `agent_unknown_outcome` — API ADDITION

**What changed.** A run whose pending map holds a tool carries the search
attribute `agent_unknown_outcome`, with the value `true` (issue #3026).
The constant is `UNKNOWN_OUTCOME_ATTR`, beside `AUTHORIZATION_ATTR`.

- The workflow sets it when the map gains its first tool. It removes the
  key when the map becomes empty.
- An overflow flag keeps a tool in the map, so it keeps the attribute until
  a `clear_all` answer. A `not_landed` or `clear_all` answer leaves an
  ask-once state. The attribute then stays until the approval of the next
  call of the tool.
- A durable agent sets it again from its state at the start and the end of
  each op. So each run after a continue-as-new carries it while an entry
  stays.
- The upsert appends no event, and replay sends none. A run that never
  holds an entry writes no attribute.

**Who is affected.** An operator who answers pending entries, and an
operator who plans a rollback. Only a run under `Enforce` carries the
attribute, and the harness allows `Enforce` from issue #3031 on.

**What to do.** Use the attribute to find each run that waits for an
answer. Before a rollback below this release, follow
[the rollback limit](#no-rollback-below-phase-2-while-agent_unknown_outcome-is-set)
above. It lists the queries on each backend.

## 12. The workflow sets the kind of its own outcomes — BEHAVIOUR CHANGE

**What changed.** In a run that passed the `agent_reversibility_unknown`
patch of section 6, the workflow gives a kind to each outcome that it makes
itself (issue #3027). Before, such an outcome had no kind, so the fold of
section 8 read an error as `unknown`.

- A policy Deny, a rejection, an approval timeout, an unreadable decision,
  a probe refusal, an interrupted approval wait, a refused authorization and
  an interrupted connect wait are `no_effect`.
- A follow-up, notes or state memory call that the workflow refuses is
  `no_effect`, so it no longer commits a unit. A refused delegation, sweep
  or peer send is `no_effect` too.
- An inline delegation whose child does not complete, and a sweep whose
  child fails, are `unknown`. They stay P for a shared call.
- An interrupted `interruptible` call is `unknown` with the cause
  `interrupted` (P4). A call that the turn recorded as confined or as a
  trusted read is `no_effect`, so it lands nothing. Under `Enforce` the
  interrupted call adds a pending entry (section 10), so the next call of
  the tool asks.

No history records these outcomes, and a run without the patch keeps the
rule of phase 1. So every existing history replays strictly.

**Who is affected.** An app that sets the reversibility opt-in under a
`Shadow` ceiling. Its counters can show fewer units and pivot asks, because
a workflow tool that refused no longer counts as P. The same kinds act
under `Enforce`, which the harness allows from issue #3031 on.

**What to do.** Nothing. An app tool that opts in to interrupts with
`Tool::interruptible` should still make each run safe to cut short.

## 13. The reconcile answer routes — API ADDITION

**What changed.** The management API has two routes for the `reconcile`
answer kind (issue #3029), on Postgres and on SQLite:

- `POST /workflows/{id}/agent-answers/reconcile/{signal_name}`;
- `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/reconcile/{signal_name}`.

They accept a `tool_reconcile:` name only, and a `ReconcileAnswer` body
with the verdict `landed`, `not_landed` or `clear_all`.

- They need the answer grant, as the other answer routes do. A `mutate`
  token and the `harvest-operator` role get `403`.
- The route sets `answered_by` to the audit actor. It overwrites any value
  that the client sent.
- Any other verdict gets `400` `undecodable_answer`, and no signal goes in.
- Each request writes one `workflow.agent_answer` audit row.
- `harvest agents answer` takes the kind `reconcile`. The workflow detail
  page of Vantage has an "Answer reconcile" button.

**Who is affected.** An operator who answers a pending entry, and a custom
role that must answer one. Only an `Enforce` run makes a pending entry,
and the harness allows `Enforce` from issue #3031 on.

**What to do.** Send each answer to the new route. A custom role that
answers a pending entry names the two routes, as the upgrade note of the
[answer routes](agent-answer-routes.md#3-the-answer-grant) shows.

```sh
harvest agents answer "$EXEC" reconcile tool_reconcile:3:0:call_1 \
  --payload-json '{"verdict":"landed"}'
```

## 14. The `Enforce` ceiling — API CHANGE, BEHAVIOUR CHANGE

**What changed.** `AgentHarness::reversibility_ceiling(RevMode::Enforce)`
now returns `Ok` (issue #3031). Phase 1 refused it with
`CeilingRefused::EnforceNotYet`, because outcome kinds first exist in
phase 2. The phase 2 gate is now closed, so that variant is gone.
`CeilingRefused` keeps `Unknown` only, and stays `#[non_exhaustive]`.

- The ceiling still defaults to `Off`. Nothing changes until an app raises
  it.
- The clamp stays until phase 3. A class whose basis is not
  `HarnessVerified` reads as `Irreversible` under `Enforce` too. So an app
  tool that declares `Clean` still asks under the table.
- A model-turn or tool-call activity that decodes a request mode that it
  does not know now acts as `Enforce`, the strictest mode that it
  implements. A phase 1 activity acted as `Shadow`. Only a request from a
  worker of a newer release can carry such a mode.
- The hidden hook `AgentHarness::enforce_ceiling_for_tests` is removed.

**Who is affected.**

- Code that names `CeilingRefused::EnforceNotYet` no longer compiles.
  The variant never shipped in a release.
- A test that called the hidden hook no longer compiles.
- An app that raises the ceiling to `Enforce` changes the decisions of
  each opted-in run: the table, the pivot rule, the pending gate, the
  reconcile, the fan-out bound of 1 and the speculative rule act.

**What to do.**

- Replace `enforce_ceiling_for_tests()` with
  `reversibility_ceiling(RevMode::Enforce)?`.
- Drop a match arm on `CeilingRefused::EnforceNotYet`. Keep a wildcard
  arm, because the enum is `#[non_exhaustive]`.
- Follow the [drain order](#drain-before-the-opt-in-or-a-ceiling-above-off)
  before you raise a ceiling. Turn `Enforce` on per task or per profile,
  and only from the `Shadow` counters of that agent kind.

```rust
use std::error::Error;
use std::sync::Arc;

use autumn_harvest_agent::{AgentHarness, AgentModel, RevMode};

fn worker(model: Arc<dyn AgentModel>) -> Result<AgentHarness, Box<dyn Error>> {
    Ok(AgentHarness::new(model).reversibility_ceiling(RevMode::Enforce)?)
}
```
