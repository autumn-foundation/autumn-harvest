## Swarm: a re-claim after a conflict checks out the current main (issue #2917)

A swarm member that got a `conflict` verdict followed the hint, claimed the
item again, and got its old base back. Main still changed the same path, so
each new submit conflicted again. The member looped until its budget ended.

A claim by the holder now keeps its epoch, renews the lease, checks out the
current main, and records it as the new base. So the files under the root
always equal the base. The conflict hint and the `swarm_claim` description
say so. The separate path for a lost base is gone, because no claim loads
the old base. No migration, no store change and no new `WorkflowEvent`.

The plan, with its brainstorm, reverse brainstorm and six hats, is in
`docs/design/DESIGN-2917.md`.

Tests:

- `gate_reclaim_after_a_conflict_takes_main` runs on each store. A re-claim
  after a conflict keeps the epoch and takes main as its base. The same
  change, made again on main, merges.
- `the_conflict_hint_leads_to_a_merge` follows the hint through the tools
  and merges.
- Verus: `theorem_a_claim_checks_out_main` and
  `theorem_an_unchanged_main_never_conflicts`.
