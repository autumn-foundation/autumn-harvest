## Agent: run queued readbacks at the end of a durable op (issue #3105)

Part of epic #2972, phase 3 ("compensation"). Record section 5.4 of
`docs/design/DESIGN-2972-3-compensation.md`, "As built (durable op
readback, #3105)".

**The defect.** A live undo in a durable op can give `NotLanded` for a
token with no remote fence. The registry then queues a readback, and the
compensate keeps the remote copies for it. Only `drive_tree` ran the queue.
A durable op folded its tree in `fold_segment`, so the queue was dropped.
A late forward could then land after the undo and stay.

**The fix.** `run_segment_as` takes the queue with `DueReadbacks::take`
before `fold_segment`. `AgentRun::handle` runs it after the op, so the peer
reply and the delivery do not wait. The op waits one durable timer of
`READBACK_SECS`, then compensates each queued entry again. The snapshot of
the state comes after the readback. It acts only under `Enforce` with the
phase 3 patch (`RevRun::acts`). The harness gives `Expired` after the
bound of a token. A failed op runs its readbacks too, because the agent
lives on. The run end of `drive_tree` uses the same code.

**Durable timer.** The timer waits inside the op. An op that arrives
during the wait stays in the inbox and runs after it. The checkpoint comes
after the readback. An interrupt during the wait stops no readback. The
next op drops the interrupt.

**Invariants.** No new `WorkflowEvent` variant and no migration. Phase 3
is not in a release, so the timer needs no versioning patch.

**Tests.** The tests are in `reversibility::op_readback_tests`, on SQLite.
`a_durable_op_reads_back_an_unfenced_not_landed_before_it_ends` failed
before the fix with one undo and no readback. It also checks that the
delivery comes before the wait, and it replays the history strictly.
`a_failed_op_still_reads_back` covers a failed op. The other tests cover a
fenced token, `Shadow`, an op that arrives during the wait, two ops in one
run, a readback that does not settle and two readbacks under one timer.
