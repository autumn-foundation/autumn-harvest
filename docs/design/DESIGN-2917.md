# Design — a re-claim after a conflict checks out the current main (issue #2917)

A swarm member that gets a `conflict` verdict follows the hint: it claims
the item again and does its change again. The re-claim checks out the
**base** of the claim, and the base never moves. Main still differs from
the base on the same path. So each new submit conflicts again, and the
member loops until its budget ends.

This record holds the plan of the fix. The swarm design is in
[`DESIGN-2814.md`](DESIGN-2814.md).

## 0. Planning record

### 0.1 Facts found before the plan

- `Swarm::claim` asks `kernel::decide_claim`. For the holder, the decision
  is `Keep`. A keep loads `row.base_snapshot` and checks it out under the
  root. It does not change the base.
- A keep with a lost base already takes the current main as its base
  (`gate_keep_heals_a_lost_base`, R17 of DESIGN-2814).
- `three_way` names a conflict only when main changed a path since the
  base (`pick` with `theirs_is_base == false`).
- A conflict keeps the claim, the epoch and the base.
- A release and a new claim take the current main at a new epoch. Between
  the two calls, the item is open, and another member can take it.
- The harness runs the tool calls of one turn in order. So one member has
  at most one claim or submit in flight.
- The Verus model `Item` has no base. No theorem covers the base.

### 0.2 Brainstorm — how can a member recover from a conflict?

| # | Option | Verdict |
|---|--------|---------|
| B1 | Change the hint only: release, then claim again. | Rejected. The item is open between the two calls, so another member can take it. Each round also costs an epoch. |
| B2 | A keep checks out the current main and records it as the new base. | **Adopted.** One call recovers. The member keeps its epoch and its item. The files under the root still equal the base. |
| B3 | A keep checks out the current main only after a `conflict` verdict. | Rejected. The keep must read the merge log. It gives the same result as B2 with more code and more states. |
| B4 | A new tool that shows the version of main of the conflicting paths. | Rejected for now. It adds a seventh tool. After B2, the workspace holds that version. |
| B5 | A conflict moves the base to main and keeps the files of the member. | Rejected. The next merge then takes the file of the member over the change of main, silently. |
| B6 | A conflict writes conflict markers into the files. | Rejected. Files can be binary, and the gate scores the files as they are. |

### 0.3 Reverse brainstorm — how can this change do harm?

| # | How to make it harmful | Mitigation |
|---|------------------------|------------|
| R1 | A keep moves the base under a submit in flight. The submit then merges old files against the new base, and drops the change of main. | The harness runs the calls of one member in order. A keep also moves the `rev`, so a commit in flight fails its swap and reads again. |
| R2 | A keep moves the epoch or the holder. | A keep writes only the lease, the base and the time. Verus proves that a keep keeps the holder and the epoch. |
| R3 | A claim that runs again after a crash leaves files that do not match its base. | Each claim checks out the snapshot that it records as the base. Verus proves the base is main after each claim that does not refuse. |
| R4 | A prune deletes the new base. | The new base is the current main, and a prune keeps the base of each claimed item. |
| R5 | The member loses its change on a re-claim. | The member loses it today too. The hint and the tool description say so. The model still has the change in its context. |
| R6 | The loop comes back by another path. | A conflict needs a change of main since the base. After a keep, the base is main. So each new conflict needs a new merge by another member. Verus proves that a pick on an unchanged main never conflicts. |
| R7 | The docs keep the old wording. | The PR changes the hint, the claim description, `docs/agent-swarm.md` §5, §6 and §8, and R3 of DESIGN-2814. |

### 0.4 Six thinking hats

- **White (facts).** Section 0.1. The issue reports that its repro loops
  10 of 10 times on both local stores.
- **Red (feeling).** A hint-only fix feels like a patch over a trap. A
  re-claim that refreshes feels like the natural meaning of "claim again".
- **Black (risks).** R1 is the main risk. It needs two calls of one member
  in flight at once, which the harness never does. The heal path of a
  lost base has the same exposure today.
- **Yellow (benefits).** One call recovers. The item stays with its
  member. The heal path for a lost base merges into the normal keep, so
  the code gets shorter.
- **Green (ideas).** B4, a read of main for the conflicting paths, can
  come later if members need to see their own change and main side by
  side.
- **Blue (process).** Spec and proof first. Then failing tests: a suite
  case on every store and a tool test that follows the hint. Then the
  code, then the docs.

### 0.5 Decision

Adopt B2. A claim by the holder keeps its epoch, renews the lease, checks
out the current main, and records it as the base. The conflict hint says
so. The heal path of a lost base goes away, because a keep no longer loads
the old base.

### 0.6 Out of scope

- A tool that reads main (B4).
- A merge finer than a file.

## 1. Acceptance criteria

| # | Criterion | Test |
|---|-----------|------|
| AC1 | After a conflict, a re-claim by the holder keeps the epoch and sets the base to the current main. | `gate_reclaim_after_a_conflict_takes_main` (suite, every store) |
| AC2 | The same change, made again after the re-claim, merges. | `gate_reclaim_after_a_conflict_takes_main` |
| AC3 | A member that follows the conflict hint through the tools merges. | `the_conflict_hint_leads_to_a_merge` (`tests/swarm.rs`) |
| AC4 | The conflict hint and the claim description name the current main, not the base. | `the_conflict_hint_leads_to_a_merge` |
| AC5 | A claim that does not refuse sets the base to main, and a keep keeps holder and epoch. | `theorem_a_claim_checks_out_main` (Verus) |
| AC6 | A pick on an unchanged main never conflicts. | `theorem_an_unchanged_main_never_conflicts` (Verus), `merging_onto_an_unchanged_main_gives_ours` (proptest) |
| AC7 | A keep with a lost base still takes the current main. | `gate_keep_heals_a_lost_base` |
