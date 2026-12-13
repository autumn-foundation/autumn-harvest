# Upgrading: compensation of agent writes

Phase 3 of issue #2972 lets the harness take back a tool call that it can
undo. A tool captures the state before a write, returns an undo token, and
compensates the call later.
[`DESIGN-2972-3-compensation.md`](../design/DESIGN-2972-3-compensation.md)
holds the design. Each change of the phase that an app can see has its own
section here. Read the first section before you deploy the phase.

## Drain before the opt-in or a ceiling above `Off`

A run that passed the phase 3 patch records what a worker of the previous
release does not know. The
[hub drain precondition](../design/DESIGN-2972.md#23-drain-precondition-and-old-workers)
is the rule for every phase of issue #2972. In phase 3 it reads:

1. Deploy this release to every worker of the agent workflows, on Postgres
   and on SQLite. Keep each ceiling at `Off`, and set no new opt-in.
2. Register the phase 3 activities and the `agent_compensation` workflow on
   each of these workers (next section).
3. Wait until no worker of the previous release runs.
4. Set the opt-in on a task or a profile, and raise the ceiling to `Shadow`.
   Raise it to `Enforce` only from the `Shadow` counters of that agent kind.

The order matters because an opted-in run whose mode is `Shadow` or
`Enforce` asks the patch `agent_reversibility_compensation`. A worker of
the previous release does not ask it, so it cannot replay such a history.
Under a ceiling of `Off` the run asks no phase 3 patch, and it records the
same bytes as before.

`Shadow` under the phase 3 patch only records. It asks the patch, but it
schedules no capture and sends no guarded write, so each call takes the
plain path of phase 2 and mints no token. It keeps no registry, so it runs
no end compensation and no readback, and a live `tool_undo` never acts.
Its classes keep the clamp, so its counters equal those of phase 2. Only
`Enforce` captures, guards, compensates and lifts the clamp.

A request with a precondition or an undo intent travels only to
`agent_tool_effect`. A worker that does not register that activity
releases the task by capability miss, so it never runs the write without
its guard. Past its redelivery budget, such a run fails. So the drain is
the liveness precondition.

## Register the phase 3 activities and the workflow

`activities()` and `workflows()` hold each new name. `postgres::register`
and `sqlite::register` register them. An app that lists its own names must
add these:

- the activities `agent_tool_capture`, `agent_tool_effect`,
  `agent_tool_compensate`, `agent_compensation_admit` and
  `agent_compensation_close`;
- the workflow `agent_compensation`, which serializes the post-terminal
  undo of one run tree.

`agent_compensation` is a reserved workflow type. Each generic start
ingress refuses it. Only the post-terminal route
`POST /workflows/{id}/agent-compensation` starts it, under the answer
grant.

## Install the undo source and the erasure hook

Each compensation reads the recorded forward call of its token through
the undo source of the worker.

- Install it with `AgentHarness::undo_source`. Pass
  `postgres::Sources::new(pg)` on Postgres, or `sqlite::Sources::open(path)`
  on SQLite. Without one, each compensation gives
  `Refused { code: "undo_source_missing" }`, and the token stays open.
- Give the Postgres reader the codecs of the workers. With other codecs,
  each read fails closed with `source_unreadable`.
- On Postgres, register `postgres::Discards` in each process that serves
  the erase route. An erasure then deletes each `Remote` before-image of
  the run. Keep its handle with `ErasureHookHandle::keep`.

The management plugin installs no undo source of its own. Install it on
the harness that the plugin worker runs.

## The undo window and retention

`AgentHarness::undo_window` sets how long a token stays valid after its
call. The default is 24 hours, and the cap is 30 days. A token past its
bound gives `Expired`. Keep the retention of agent histories at least as
long as the window, or a source that retention deleted gives `Expired`
before the window ends. A window of zero mints no token outside the
workspace, and it keeps the class clamp below.

## The class clamp lifts

Until phase 3 the harness read each class below `Irreversible` as
`Irreversible`, unless its basis was `HarnessVerified`. Phase 3 lifts that
clamp in an `Enforce` run that passed the patch, on a worker whose undo
window is above zero (issue #3052). A `Shadow` run keeps the clamp.

- A class below `Irreversible` counts when the harness holds the undo, or
  when the tool returns `true` from `compensates()`. Any other class still
  reads as `Irreversible`. So a tool that declares `Residue` and does not
  compensate keeps the role P, and the startup lint still reports it as
  `clamped`.
- Such a declaration claims an undo that the tool cannot give. So a call of
  it that runs with no token is a violation (R19), and the tool is demoted.
  A read and a trusted R call claim no undo. `FnTool` has no `compensates`
  setter, so declare `Irreversible` on an `FnTool` that writes, or write a
  `Tool` that compensates.
- A kept class is a C step. A C step that returns no token is a violation:
  the unit commits or breaches, and the tool is demoted.
- Only a precondition that the target enforced lowers the class of a
  captured call below its declaration. A missing echo keeps the declared
  class and counts a violation.
- The memory store tool on a store that compensates, and `swarm_claim`,
  now read as `Residue` and C. A live undo of either now compensates, where
  it got `unit_committed` before. On a store whose
  `MemoryStore::compensates` is false the memory tool keeps the role R.
- The `undo` answer routes and the post-terminal route reach each C step
  of an open unit.

A run that started before the patch keeps the clamp on replay.

## Struct literals that break

Each new field takes a serde default, so an old payload decodes and keeps
its bytes. A struct literal of these types outside the crate must add the
new fields, or end with `..`:

- `ToolCallRequest`: `precondition` and `undo_intent`;
- `ToolOutcome`: `undo` and `violations`;
- `AgentReport`: `open_undos`;
- `MemoryBlock`: `writers`. Use `MemoryBlock::new`.

`Finding` gains the variant `NoFenceCase`, so an exhaustive match of it
must add an arm. `Tool` and `MemoryStore` gain methods with safe
defaults, so no app tool or store breaks.
