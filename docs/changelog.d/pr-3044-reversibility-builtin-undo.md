## Agent: undo each Clean built-in through harness history (issue #3044)

Part of epic #2972, phase 3 ("compensation"). Record section 5.4 of
`docs/design/DESIGN-2972-3-compensation.md` and section 5.4 of
`docs/design/DESIGN-2972-0-types.md`.

**Harness-held undo.** In a run that passed the
`agent_reversibility_compensation` patch, `schedule_followup`,
`save_progress`, state memory and an inline `delegate` join the
compensation registry. The workflow keeps the state that the call changes,
as it was before the call. A live `tool_undo` puts it back in workflow
code. The fence is `Fence::HarnessHistory`. No activity runs, and no new
value is recorded, so a run with no undo replays byte-identically.

**Inline delegation.** The entry of a delegation comes before the entries
of its child. An undo of the delegation runs over each child call, newest
first, and each child call reads `AlreadyRestored`. A child reads only its
own entries, so it never restores the state of its parent.

**A second undo.** An entry with no token that settled with a success
reads back `AlreadyRestored`. That covers the held undos and the workspace
links of #3043.

**Windows.** A follow-up that started settles its open booking entries
with `Expired`. The end of a durable op adds the names of its open held
undos to `AgentState::expired_undos`, so the next op answers them with
`Expired`. The no-network microVM sandbox keeps its workspace link undo.

No `WorkflowEvent` variant, no migration and no SQL are new.
