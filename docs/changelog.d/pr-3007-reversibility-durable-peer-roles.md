## Agent: give a durable-peer Ask its unit role and add the receiver rule (issue #3007)

Part of epic #2972, phase 1 ("Shadow"). A durable peer runs its own op in
its own workflow. It can pivot there and never reply, and no `PeerReply`
field can carry that (R18). A run that opts in now counts the Ask at its
send, and a receiver with a read-only mandate applies the receiver rule
that issue #2994 decided. A run with no opt-in records the same bytes as
before.

- **The role.** A durable-peer Ask is P in every mode, also with a
  read-only outbound mandate. The caller cannot see the mode of the
  receiver. This changes the durable `delegate` row of #2991: its
  `WorkflowRun::class` is `Irreversible` and not Local in every case, and
  `HARNESS_VERIFIED` drops its entry, from 8 entries to 7.
  `Case.read_only_mandate` stays for question 18 of the phase 1 record.
- **The send.** The Ask folds once, when its message goes out, as one
  opaque P step. It counts `opaque_steps` and commits an `Open` unit. A
  reply, a timeout or an interrupted wait folds as not run. A delegation
  that the caller refuses before any child runs or any message goes out
  lands nothing, so it keeps the phase.
- **An `Edit`.** An approval that edits a `delegate` call reads its bound
  again, so an `Edit` from an inline peer to a durable peer becomes P. Any
  such approval is the boundary when the edited call still needs one.
- **The receiver rule.** The kernel function `receiver_refuses` refuses
  each `Internal` call that is not Local in a run whose task mandate is
  read-only. The signal is `task.mandate.read_only`, not `task.read_only`,
  so a heartbeat tick and a read-only draw still run the memory tool.
  Under `Enforce` the workflow denies such a call with "this run may only
  read data" before it acts on the recorded decision. Under `Shadow` it
  counts the call in `receiver_refusals`, once, and only when no table
  Deny and no app Deny already refused it. A read-only receiver under its
  own `Enforce` cannot forward a durable Ask, because that Ask is P.
- `Enforce` stays refused by the harness until #3031. #3030 owns the
  `Enforce` half of the `durable_peers.rs` record row.

No new `WorkflowEvent` variant, no new writer of `harvest_events`, no
`PeerEnvelope`, `PeerReply` or `Mandate` field, no migration and no SQL.

Verus proves V9 in `formal/verus/src/agent_reversibility.rs`: a
durable-peer Ask commits its unit, an unverified `Internal` call is never
Local, and `receiver_refuses` holds exactly for a shared `Internal` call
under a read-only mandate.

Tests: `durable_peers` runs the `Shadow` analog of the record row. An Ask,
read-only or not, commits the unit at its send, also when the reply times
out. A refused send commits nothing. A read-only receiver runs an app
`Internal` tool and counts one refusal, a writable receiver counts none,
and a receiver with no opt-in records no counters. Each run replays
strictly. `agent_reversibility` pins that each `HarnessVerified` built-in
declares `Clean`.
