# ADR 0023: A tool call carries a reversibility class, and a unit of work allows one pivot

## Status

Proposed. The tracking issue is #2972. Phase 0 has landed. It ships the
types, the built-in declarations, the startup lint and the pure kernel, and it
changes no runtime behaviour.

## Context

- `ToolEffect` is the ladder `ReadOnly < Internal < Write < External`
  (`crates/autumn-harvest-agent/src/tool.rs:17-55`). It measures who can see
  a change. It does not say whether the harness can take the change back.
- So the policy cannot tell a workspace edit that the harness can restore
  from an email that nobody can recall. `Internal` does not mean confined
  either. The memory tool is `Internal` and writes a store
  (`crates/autumn-harvest-agent/src/memory.rs:1049-1051`).
- Three constructors list `ToolEffect` variants by name, and a new variant
  falls through to `Allow`
  (`crates/autumn-harvest-agent/src/policy.rs:111-139`,
  `crates/autumn-harvest-agent/src/flow.rs:178-189`). A new rung on the
  ladder is therefore unsafe.
- Three paths run a write again today. The tool timeout returns an ordinary
  error (`crates/autumn-harvest-agent/src/harness.rs:1711-1714`). The model
  then calls the tool again under a new call id.
- A save failure after a successful `execute` returns a retryable error
  (`crates/autumn-harvest-agent/src/harness.rs:1776-1798`). `call_tool` runs
  the tool again, up to three runs in total
  (`crates/autumn-harvest-agent/src/workflow.rs:2673-2706`). A networked
  `git push` can land three times.
- A crash, an orphan reclaim, a lease giveback or a redrive runs the call
  again. A lease giveback keeps `attempt`, because a handler can have run
  (`crates/autumn-harvest/src/queue/claimed_task.rs:374-384`).
- `attempt() > 1` does not mark every re-run. SQLite crash recovery keeps
  `attempt` (`crates/autumn-harvest-sqlite/src/queue.rs:196-201`). A redrive
  makes a new row at attempt 1 (`crates/autumn-harvest/src/dlq.rs:599-614`).
- A fourth path loses the outcome without a re-run. An interrupt cancels an
  `interruptible` call that can be half done
  (`crates/autumn-harvest-agent/src/workflow.rs:2472-2486`).
- `ErrorKind` has no value that means "nothing changed"
  (`crates/autumn-harvest-agent/src/error.rs:15-42`). So a validation error
  and a failure after a send look the same to the workflow.
- The saga literature allows compensable steps, then at most one pivot, then
  retriable steps only. No production engine in the
  [research report](<../../reports/Agent write reversibility classes.md>)
  lets a step declare itself a pivot.
- Harvest records each decision before it runs, refuses mutation of its
  history, and proves small kernels in Verus. So it can enforce that rule,
  not only document it.

## Decision

1. **Reversibility is a second axis, decided per call.** A call has a class
   `Clean < Residue < Irreversible`, beside its `ToolEffect` scope. The two
   form a product lattice with top `(External, Irreversible)`. The default
   class is `Irreversible`. A tool declares a static bound, and a call can
   lower it only on recorded evidence. No recorded `ToolEffect` string
   changes.
2. **`Clean` means that the harness holds a guarded undo.** The harness holds
   a before-image or a discard, records the capture before the call, and
   restores under a guard. A target outside the workspace also needs a
   remote fence that the target enforces atomically. A key dedupe is no
   fence, because a delayed first request still lands. A declared class
   below `Irreversible` counts only when the harness holds the undo or the
   tool compensates. Only a confined tool or a fixed harness built-in gets
   the `HarnessVerified` basis. An imported MCP tool is never `Clean`.
3. **A fixed table gates each call.** A 4 by 3 table maps scope and class to
   Allow, Ask or Deny. It runs as its own `Strictest` layer, so an app
   `by_name` Allow cannot lower it. A waiver lowers only its own exact cell
   from Ask to Allow. An attended run lowers Ask to Allow in the `Clean` and
   `Residue` rows only. An operator Deny is absolute. Only an operator grants
   a waiver, and the refine loop cannot write one. A waiver on an imported
   tool names its server and its definition digest, so drift voids it.
4. **A unit of work allows one pivot.** The shared steps of a unit match
   `C* P? R*`: compensable steps, at most one pivot, then retriable steps. A
   unit is one op lineage of the run tree. Its state lives in the `Tree`
   that inline children share. A follow-up inherits the state of the op that
   booked it, so it cannot reset the pivot budget. A person's approval of a
   pivot-rule Ask closes the unit and opens the next one. Only a fixed
   harness built-in or an operator-pinned entry can be a retriable step. An
   app tool that declares an irreversible call retriable counts as a pivot.
   An `Internal` call that is not confined counts toward the rule.
5. **An unknown outcome is an outcome, and Harvest never repeats it
   blindly.** A tool outcome has a kind: `NoEffect`, `Effect`, `Unknown` or
   `AwaitingAuthorization`. A re-run of a call that is not confined, not a
   trusted read and not idempotent does not execute. The engine counts
   earlier starts from `attempt`, from recorded `ActivityStarted` events and
   from a SQLite reclaim counter. A reconcile resolves an unknown outcome
   where the tool can. `NotLanded` needs a lookup by key and a fence that the
   reconcile applied. Under `Enforce`, the next call of that tool needs
   approval until a person or a reconcile resolves the outcome. Under `Off`
   and `Shadow`, the model can still call the tool again under a new call
   id.
6. **The harness owns the undo.** A native tool carries both directions: a
   forward call that returns an undo token, and a compensation that consumes
   it. The model never sees a raw inverse tool. Each key is length-prefixed
   and purpose-tagged, so a forward key never equals an undo key. The
   workflow folds its compensation registry from recorded history.
   Compensation runs newest-first, never after a pivot, and never on
   cancellation alone. It runs under the forward call's principal.
7. **An imported MCP tool enters at the top.** An operator manifest, pinned
   to a digest of both tool definitions, is the only way to lower its class.
   A server hint can only raise a class. An inverse takes its target from
   the forward arguments, the effect key or a key-confirmed result, never
   from model text.
8. **A speculative run dispatches only what it discards.** A draw or a probe
   runs a trusted `ReadOnly` call, or a `HarnessVerified` `Clean` call whose
   change the harness discards. `draw_effects` and `probe_effects` cannot
   widen that rule under `Enforce`.
9. **Enforcement is opt-in and follows shadow data.** The mode is `Off`,
   `Shadow` or `Enforce`. The effective mode is the smaller of the task or
   profile opt-in and a harness ceiling. An operator raises the ceiling only
   after old workers drain. Each phase that adds workflow commands has its
   own patch id. Phase 1 allows `Shadow` only. The fixes that stop Harvest
   from repeating a write ship always-on, with no opt-in and no shadow
   release, because they change only recorded activity results.
10. **Nothing new writes `harvest_events`.** The change adds no
    `WorkflowEvent` variant and no sanctioned event writer. Phases 0 to 4
    add no Postgres migration. Reconcile, capture and compensation are
    activities. The SQLite backend gets one additive column,
    `harvest_tasks.reclaims`. The optional write ledger export of phase 5
    needs its own Postgres migration and new SQLite tables. It ships on
    both backends. A run with no opt-in and no fault records the same bytes
    as before.

The kernel of the gate, the phase machine, the outcome merge and the keys is
pure code. `formal/verus/src/agent_reversibility.rs` proves it, beside the
authorization proofs of [ADR 0022](0022-end-user-authorization.md).

## Consequences

- Every app tool is `Irreversible` until it declares a class. A startup lint
  lists each tool that still uses the default.
- Under `Enforce`, an unattended run asks more often. `Shadow` measures that
  approval load first, so an operator turns on `Enforce` from data.
- An Ask parks the call for an operator, attended or not. `gated_call` sends
  a notice to every run except a probe. A probe refuses at once.
- Under `Enforce`, fan-out runs each delegation inline with a bound of 1.
  This gives up the parallelism of
  [ADR 0013](0013-concurrent-agent-children.md) for units that enforce.
- A networked sandbox call is a pivot. An ordinary coding loop with an
  install and a push can therefore need an approval at the push.
- A tool can claim a fence that it does not enforce. A conformance case per
  compiled-in tool catches this. An echo of the precondition catches only
  wiring drift.
- A residual `start_to_close` timeout still fails the run. A live fork and a
  reset run effects again under new keys. Both stay explicit operator
  choices.
- An app that relied on at-least-once tool runs turns the re-run guard off
  with `AgentHarness::rerun_in_doubt(true)`.
- `ModelTurnRequest`, `ModelTurn`, `ToolCallRequest`, `ToolOutcome`,
  `AgentTask`, `AgentProfile` and `AgentReport` gain public fields. A struct
  literal of one of them must add the fields.
- `AgentState` gains fields too. It is `#[non_exhaustive]`, so no struct
  literal of it exists outside the crate.
- `ToolContext` gains fields too, and `ToolContext::new` sets them. Its doc
  already warns that a full struct literal breaks.
- The memory store and the swarm board keep their colon-joined keys in v1,
  because their dedupe depends on them. Those keys can collide.
- A rollback below phase 2 is unsupported while any run has a pending
  unknown outcome. An older binary drops the pending set at a checkpoint.
- A token or an inline before-image lives in an erased payload field. A
  remote before-image lives in the target, and Harvest erasure does not reach
  it. So it expires no later than its token, and a fixed hook discards it.
- Compensation under an operator grant, when the user's grant cannot reach
  the inverse, needs an amendment to ADR 0022.
- The plan is in [the design hub](../design/DESIGN-2972.md)
  and its phase records:
  [phase 0](../design/DESIGN-2972-0-types.md),
  [phase 1](../design/DESIGN-2972-1-shadow.md),
  [phase 2](../design/DESIGN-2972-2-unknown-outcome.md),
  [phase 3](../design/DESIGN-2972-3-compensation.md),
  [phase 4](../design/DESIGN-2972-4-mcp.md) and
  [phase 5](../design/DESIGN-2972-5-ledger-export.md). The
  hub holds the shared model and the phase index. Each phase record holds
  the proof targets and the tests of its phase.
- [Section 29 of the agent guide](../agent-adapter.md#29-reversibility-of-agent-writes-issue-2972)
  shows an app author what to declare.
