## Agent: compensate an unknown outcome only on proof of presence by key (issue #3042)

Part of epic #2972, phase 3 ("compensation"). Record sections 5.4 and 7
of `docs/design/DESIGN-2972-3-compensation.md`. A zombie forward can land
after a readback (R7), so a reconcile now proves presence or absence by
key before its answer counts.

**Placement.** `Tool::key_placement` declares a `KeyPlacement`:
`ClientAssignedName`, `RemoteKeyLookup` or `Metadata {
strongly_consistent }`. The default is `None`. An unknown kind decodes to
the catch-all `Unknown`, which reads as no placement.

**The capture reaches the reconcile.** `ReconcileRequest.capture` carries
the recorded capture of the call, and `Tool::reconcile` now receives it.
`ToolContext::fence_key` gives the `ah1x-` key for the fencing write of a
reconcile.

**The `IfPresent` rule (V19).** It binds a call with a capture or an undo
intent. Each other call keeps the phase 2 contract.

- `NotLanded` stays only under a strong lookup at the pre-call state.
  Name that state with `Reconciled::with_absence(Absence::at_version(v0))`
  or `Absence::name_absent(name)`. An eventually consistent placement, no
  placement and another state give `Unknowable`.
- A token of a `Landed` compensates only with a proof by key:
  `Reconciled::with_presence(Presence::key_name(name))`, or
  `Presence::key_stamp(key, version)` at the post-call version. The token
  must name the forward key. Else the output stays, the token goes, and
  the call is P.
- The recorded reconcile result holds the kept token, so the registry
  adds an entry for the call.

**Readback.** A compensation that gives `NotLanded` for a token with no
remote fence queues one readback. The run waits one durable timer of
`2 × tool_timeout + slack` (1260 s) before it ends, then compensates the
call again. A late landing is restored. Any other status logs a warning
for a person.

**Kernel and proofs.** The kernel adds `Lookup`, `Provenance`,
`strong_lookup`, `key_proved`, `kept_verdict`, `if_present` and
`readback_due`. Verus proves V19 in
`formal/verus/src/agent_reversibility.rs`.

**Compatibility.**

- `Reconciled::Landed` gains `presence` and `Reconciled::NotLanded` gains
  `absence`. Both variants are `#[non_exhaustive]`, so code outside the
  crate that matches them with `..` keeps working.
- A phase 2 worker refuses a reconcile request with a capture, so that
  call stays unresolved. Drain the old workers first.
- A run that does not opt in records the same bytes. No `WorkflowEvent`
  variant, migration or SQL is new.
