## Agent: undo a suffix of workspace calls with one guarded head move (issue #3043)

Part of epic #2972, phase 3 ("compensation"). Record sections 5.4 and 7
of `docs/design/DESIGN-2972-3-compensation.md`.

**Workspace links.** In a run that passed the
`agent_reversibility_compensation` patch, a call that moves the workspace
head joins the compensation registry. Its link holds the head before the
call and the head after it, both from history. The call gets no token and
no capture, and no new value is recorded.

**One head move.** A live `tool_undo` walks the links of its suffix newest
first. The newest link must end at the head, and each older link must end
where the next one starts. The head then moves once, to the head before the
oldest link of the suffix. That can be the head at the op start, of an
older generation. No activity runs. A link that does not chain gives
`Refused { code: "not_tail" }` (`reversibility::NOT_TAIL`), and the head
stays. An undo of a call that is not the newest never restores that call
alone.

**The window ends at `retain`.** A workspace token takes no clock. The
`retain` at the end of a durable op ends each open workspace token of the
op. A later undo of one gets `Expired`. The new field
`AgentState::expired_undos` keeps the names, up to 256. It is skipped when
empty, so a run that does not opt in records the same bytes.

**Model.** `formal/tla/AgentWorkspaceRetention.tla` gets the actions
`Begin`, `Write`, `Undo` and `End` and the invariant `BeforeImagesPresent`.
No `retain` or `reset` attempt, a stale one included, deletes the
before-image of a live token. Two configs join `formal/tla/models.txt`:
`AgentWorkspaceRetentionTokenOutlivesRetain.cfg` shows that a token that
outlives its `retain` loses its before-image, and
`AgentWorkspaceRetentionRestoreReach.cfg` shows that an undo reaches the
op-start head.

No `WorkflowEvent` variant, no migration and no SQL are new.
