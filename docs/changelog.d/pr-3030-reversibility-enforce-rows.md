## Agent: run the phase 1 reversibility rows under Enforce (issue #3030)

Part of epic #2972, phase 2 ("the unknown outcome"). Phase 1 allowed only
`Shadow`, so its test rows that name `Enforce` could not run. They now run
under the `Enforce` test hook of #3021, and each run replays strictly.

- Record row 1: each reachable cell of an app turn parks. An app `by_name`
  Allow does not lower a table Ask, and an app Deny stays a Deny.
- Record row 3 and phase 1 criterion 8.1: a second pivot in one unit
  parks with the boundary text, and its approval opens the next unit.
  Rows 4 and 6 run under `Enforce` too.
- Record row 8: a turn with no classes denies each call with "call the
  tool again", and the tool does not run.
- Record row 11: an unwaived heartbeat tick parks with a notice. A
  `[heartbeat]` waiver lets each tick pass.
- `fan_out.rs`: two delegations run inline, one after the other, with no
  serial reason, and the second pivot asks.
- `durable_peers.rs`: an Ask to a durable peer commits its unit at the
  send. A post-pivot Ask parks before the send. A read-only receiver
  denies an app `Internal` tool and runs a confined sandbox.
- `draws.rs` and phase 1 criterion 8.3: a draw or a probe never
  dispatches a call that it cannot discard. A trusted read still runs, and
  a probe sandbox moves no workspace head.

Fix: the reason of a table Ask or Deny now reads "an internal call" and
"an external call", where it read "a internal call". Only an `Enforce`
turn records this text, and no released ceiling allows `Enforce`, so no
stored history changes. There is no new `WorkflowEvent` variant, no
migration, no SQL and no new patch id.
