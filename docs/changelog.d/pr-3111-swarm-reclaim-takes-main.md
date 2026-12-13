## Swarm: a re-claim after a conflict checks out the current main (issue #2917)

A swarm member that got a `conflict` verdict followed the hint, claimed the
item again, and got its old base back. Main still changed the same path, so
each new submit conflicted again. The member looped until its budget ended.

A claim by the holder now keeps its epoch, renews the lease, checks out the
current main, and records it as the new base. So after each claim, the
files under the root equal the base. The conflict hint and the
`swarm_claim` description say so.

Each claim also writes its base to the marker
`.harvest-swarm/<swarm>/<item>.base` in the workspace, outside the root.
Each attempt of a submit compares the marker with the base of the item. A
mismatch, or no marker, logs `fenced` with the detail `stale_base`, and the
hint says to claim again. So a workspace that lost the checkout of a claim
never merges old files against a newer base. That covers an undo of a
claim, a failed workspace save, a crash, and a keep during a submit. A
claim made before this change has no marker, so its first submit needs one
more claim.

The change adds no migration, no new verdict and no new `WorkflowEvent`.
The plan, with its brainstorm, reverse brainstorm and six hats, is in
`docs/design/DESIGN-2917.md`.

Tests:

- `gate_reclaim_after_a_conflict_takes_main`, `gate_a_lapsed_keep_takes_main`
  and `gate_a_stale_workspace_never_merges` run on each store.
- `the_conflict_hint_leads_to_a_merge` follows the hints through the tools.
  `a_keep_during_a_submit_never_drops_a_change_of_main` lands a keep
  between two attempts of one submit.
- Verus: `theorem_a_claim_records_main_as_base`.
