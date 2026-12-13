## Agent: run queued readbacks at the end of a durable op (issue #3105)

Part of epic #2972, phase 3 ("compensation"). Record section 5.4 of
`docs/design/DESIGN-2972-3-compensation.md`, "As built (durable op
readback)".

**The defect.** A live undo in a durable op can give `NotLanded` for a
token with no remote fence. The registry then queues a readback, and the
compensate keeps the remote copies for it. Only `drive_tree` ran the queue.
A durable op folded its tree in `fold_segment`, so the queue was dropped.
A late forward could then land after the undo and stay.

**The fix.** `run_segment_as` calls `end_readbacks` before `fold_segment`.
The run end of `drive_tree` calls the same function. It acts only under
`Enforce` with the phase 3 patch (`RevRun::acts`). The op waits one
durable timer of `READBACK_SECS`, then compensates each queued entry
again. The harness gives `Expired` after the bound of a token. A failed op
runs no readback, as a failed run does.

**Durable timer.** The timer waits inside the op. An op that arrives
during the wait stays in the inbox and runs after it. The checkpoint comes
after the op. An interrupt during the wait stops no readback, and the next
op drops it.

**Invariants.** No new `WorkflowEvent` variant and no migration. Phase 3
is not in a release, so the timer needs no versioning patch.

**Tests.** `reversibility::op_readback_tests`, on SQLite:
`a_durable_op_reads_back_an_unfenced_not_landed_before_it_ends` (failed
before the fix: one undo, no readback; it also replays the history
strictly), `a_durable_op_reads_nothing_back_for_a_fenced_not_landed`,
`under_shadow_a_durable_op_reads_nothing_back` and
`an_op_sent_during_a_readback_runs_after_it`.
