## Agent: the reversibility class of each workflow-run tool (issue #2991)

Part of epic #2972, phase 0 ("agree the types"). This change adds a static
table only. No runtime path reads it yet, and no recorded byte changes.

The workflow runs five tool names itself, each only under its task
setting. The harness sees each one through a generic `Internal` stand-in,
so the class of these tools comes from a static table in
`autumn_harvest_agent::reversibility`. It follows section 5.4 of
`docs/design/DESIGN-2972-0-types.md`:

- **`schedule_followup`**, **`save_progress`**, state **`memory`** and an
  inline **`delegate`**: `(Internal, Clean)`, `HarnessVerified`, Local in
  every case. Only `schedule_followup` is idempotent and retriable. The
  other three do not read the call key, so a repeat lands again.
- **Durable `delegate`**: `(Internal, Irreversible)`. It is
  `HarnessVerified` and Local only under `Enforce` with a read-only
  outbound mandate. Any other case is `Declared` and P.
- **`sweep`**: `(Internal, Clean)`, `HarnessVerified` and Local under
  `Enforce`, and under `Shadow` when each draw is read-only. Any other case
  is `(Internal, Irreversible)`, `Declared` and P.

New public items: `WORKFLOW_TOOLS` (each name with its `TaskSetting`),
`TaskSetting::holds`, `WorkflowRun` with `class` and `role`, `Case` (the
mode, the outbound mandate and the draw effects) and `workflow_run`, which
looks a call up. A name without its setting is not a workflow-run tool, so
it gets no trust.

`HARNESS_VERIFIED` now holds typed `Entry` values: a native built-in by the
name its sealed marker binds, or a `WorkflowRun`. So the state memory entry
gives the memory store tool no trust, although both are named `memory`.

Tests: `tests/agent_reversibility.rs` adds `workflow_builtin_declarations`,
which checks each tool in each mode, for each mandate and draw-effect set,
and `a_workflow_tool_name_without_its_setting_is_not_harness_verified`.
