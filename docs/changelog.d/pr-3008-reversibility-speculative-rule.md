## Agent: limit draws, probes and sweeps to calls that they can discard (issue #3008)

Part of epic #2972, phase 1 ("Shadow"). A draw kept `Write` and
`External` when its policy allowed them, so a best-of-N op could run N
irreversible writes and keep one answer (R20). A run that opts in now
applies the speculative rule to each draw and probe, and counts a sweep
or a draw batch that may write. A run with no opt-in records the same
bytes as before.

- **The rule.** The kernel function `speculative_refuses` admits a call of
  a draw or a probe only with a `HarnessVerified` basis, the class `Clean`
  and a scope at or below `Internal`. So it refuses each app tool, an app
  read and an app workspace tool that declares `Clean` included. Phase 1
  has no basis for a read that an operator pins.
- **Where it binds.** The model-turn activity adds the rule after the
  policy table, and the tool-call activity checks it first in its
  re-check. Both deny with "a draw or a probe may only run a call that it
  can discard", under `Enforce` only. The workflow reads the rule for its
  own tools and for an `Edit` of a workflow-run call. `draw_task` takes
  the mode of the caller, and under `Enforce` a draw keeps only the
  `ReadOnly` effect, so an old worker still refuses each write.
- **Shadow.** Each call runs. The workflow counts each call that the rule
  refuses in `speculative_refusals`, once. A table Deny wins, then the
  speculative rule, then the receiver rule of #3007, then a table Ask.
- **Sweeps and draw batches.** A `sweep` call whose draws may do more
  than read is one opaque P step under `Shadow`, as #2991 decided. The
  sweep reads its draw effects from `task.allowed_effects`, and a task
  with no bound fails closed to P. Only a sweep that starts its child
  counts. A strategy op of a durable agent counts one opaque step for a
  draw batch that may write. `SweepInput` and `SampleInput` carry the
  opt-in of the caller as `reversibility`, which is absent for an `Off`
  run. `agent_sample` reads its effective mode with the harness ceiling,
  under the patch, before its draws. So a raw `enforce` from a client
  never clamps a draw below the ceiling.
- `Enforce` stays refused by the harness until #3031. #3030 owns record
  row 15 and acceptance criterion 8.3. #3009 owns the metrics.

No new `WorkflowEvent` variant, no new writer of `harvest_events`, no
migration and no SQL. The new input fields sit behind the
`agent_reversibility` opt-in.

Verus proves V10 in `formal/verus/src/agent_reversibility.rs`: a
speculative run admits only a `HarnessVerified` `Clean` call at or below
`Internal`, each admitted call is Local, a run that is not speculative
refuses nothing, and the rule is monotone.

Tests: `draws` runs the `Shadow` analog of record row 15. A draw runs
each app call and counts three speculative refusals, and its turn and
tool-call inputs carry `speculative`. A draw with no opt-in counts
nothing. `sweep_tool` shows that a `Shadow` sweep with write effects
counts one opaque P step and passes the mode to its children, a
read-only sweep counts none, and a refused sweep is no step.
`agent_strategies` shows the same for a draw batch of a strategy op.
Each run replays strictly. Unit tests cover the rule over its full input
space and the `Enforce` denial of each activity.
