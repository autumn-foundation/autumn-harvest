# Design — a re-claim after a conflict checks out the current main (issue #2917)

A swarm member that gets a `conflict` verdict follows the hint: it claims
the item again and does its change again. Before this change, the re-claim
checked out the **base** of the claim, and the base never moved. Main still
differed from the base on the same path. So each new submit conflicted
again, and the member looped until its budget ended.

This record holds the plan of the fix. The swarm design is in
[`DESIGN-2814.md`](DESIGN-2814.md).

## 0. Planning record

### 0.1 Facts found before the plan

- Before this change, `Swarm::claim` asked `kernel::decide_claim`, and for
  the holder the decision was `Keep`. A keep loaded `row.base_snapshot`
  and checked it out under the root. It did not change the base.
- A keep with a lost base already took the current main as its base
  (`gate_keep_heals_a_lost_base`, R17 of DESIGN-2814).
- `three_way` names a conflict only when main changed a path since the
  base (`pick` with `theirs_is_base == false`).
- A conflict keeps the claim, the epoch and the base.
- A release and a new claim take the current main at a new epoch. Between
  the two calls, the item is open, and another member can take it.
- The agent workflow runs the calls of one turn in order (`run_round` in
  `workflow.rs`). Only a delegation runs in parallel. An embedder that
  calls `Swarm` directly gets no such order.
- A claim writes the item row first and the workspace after. The workspace
  write can be lost: an undo of the claim moves the workspace head back, a
  save can fail, and a crash can stop the call. The store then holds a
  base that the workspace files do not come from.
- The Verus model `Item` had no base.

### 0.2 Brainstorm — how can a member recover from a conflict?

| # | Option | Verdict |
|---|--------|---------|
| B1 | Change the hint only: release, then claim again. | Rejected. The item is open between the two calls, so another member can take it. Each round also costs an epoch. |
| B2 | A keep checks out the current main and records it as the new base. | **Adopted.** One call recovers. The member keeps its epoch and its item. After each claim, the files under the root equal the base. |
| B3 | A keep checks out the current main only after a `conflict` verdict. | Rejected. The keep must read the merge log. It gives the same result as B2 with more code and more states. |
| B4 | A new tool that shows the version of main of the conflicting paths. | Rejected for now. It adds a seventh tool. After B2, the workspace holds that version. |
| B5 | A conflict moves the base to main and keeps the files of the member. | Rejected. The next merge then takes the file of the member over the change of main, silently. |
| B6 | A conflict writes conflict markers into the files. | Rejected. Files can be binary, and the gate scores the files as they are. |
| B7 | Each claim writes its base to a marker file in the workspace, outside the root. A submit merges only when the marker names the base of the item. | **Adopted** with B2. The base travels with the files, so a lost workspace write can never merge against the wrong base. |
| B8 | A kept claim gets an undo that puts the old base back. | Rejected. It covers the undo only, not a failed save or a crash. |
| B9 | Pin the base at the first attempt of a submit. | Rejected. It covers a keep during a submit only. B7 covers it too. |

### 0.3 Reverse brainstorm — how can this change do harm?

| # | How to make it harmful | Mitigation |
|---|------------------------|------------|
| R1 | A keep lands between two attempts of a submit. The next attempt reads the new base and merges old files against it. Each path that main changed takes the old file, so the change of main is lost. | Each attempt compares the marker of the workspace with the base of the item. A mismatch logs `fenced` with `stale_base`. `a_keep_during_a_submit_never_drops_a_change_of_main`. |
| R2 | A keep moves the epoch or the holder. | A keep writes only the lease, the base and the time. Verus proves that the model of a keep keeps the holder and the epoch. |
| R3 | A claim records a base that it did not check out. | A claim checks out main and writes its marker in one change of the workspace. The Verus model records main as the base. The store suite checks `Swarm::claim`. |
| R4 | A prune deletes the new base. | The new base is the current main, and a prune keeps the base of each claimed item. |
| R5 | The member loses its change on a re-claim. | The member lost it before this change too. The hint and the tool description say so. The model still has the change in its context. |
| R6 | The loop comes back by another path. | A conflict needs a change of main since the base. After a keep, the base is main. So each new conflict needs a new merge by another member. |
| R7 | The docs keep the old wording. | The PR changes the hints, the claim description, `docs/agent-swarm.md` and R3 of DESIGN-2814. |
| R8 | The workspace write of a claim is lost: an undo moves the head back, a save fails, or a crash stops the call. The store has the new base, and the workspace has old files. | The workspace keeps its old marker, or has none. The submit is fenced with `stale_base`, and the hint says to claim again. `gate_a_stale_workspace_never_merges`. |
| R9 | The gate merges the marker, or the judge scores it. | The marker folder `.harvest-swarm/` is outside the root, and the gate drops it from the files of the member. A checkout keeps it. |
| R10 | A member deletes or edits its marker. | Its submit is fenced with `stale_base`. A claim writes the marker again. |
| R11 | A claim that was made before this change has no marker. | Its first submit is fenced with `stale_base`. One more claim writes the marker. The changelog says so. |

### 0.4 Six thinking hats

- **White (facts).** Section 0.1. The issue reports that its repro loops
  10 of 10 times on both local stores.
- **Red (feeling).** A hint-only fix feels like a patch over a trap. A
  re-claim that refreshes feels like the natural meaning of "claim again".
- **Black (risks).** The review of the first draft found R1 and R8. B2
  alone moves the base before the workspace follows it. Any lost
  workspace write then merges old files against main, with no conflict.
- **Yellow (benefits).** One call recovers. The item stays with its
  member. The marker also closes R8 for a take, which had the same gap
  before this change.
- **Green (ideas).** B4, a read of main for the conflicting paths, can
  come later if members need to see their own change and main side by
  side.
- **Blue (process).** Spec and proof first. Then failing tests: suite
  cases on every store and tool tests that follow the hints. Then the
  code, then the docs. A review from three angles found R1 and R8, and the
  marker went through the same red and green steps.

### 0.5 Decision

Adopt B2 and B7. A claim by the holder keeps its epoch, renews the lease,
checks out the current main, and records it as the base. Each claim
writes the base to `.harvest-swarm/<swarm>/<item>.base` in the workspace.
Each attempt of a submit compares that marker with the base of the item.
A mismatch, or no marker, logs `fenced` with the detail `stale_base`. The
verdict is not new, so the stores need no migration. A merge removes the
marker.

### 0.6 Out of scope

- A tool that reads main (B4).
- A merge finer than a file.

## 1. Acceptance criteria

| # | Criterion | Test |
|---|-----------|------|
| AC1 | After a conflict, a re-claim by the holder keeps the epoch and sets the base to the current main. | `gate_reclaim_after_a_conflict_takes_main` (suite, every store) |
| AC2 | A change made on the new base merges. | `gate_reclaim_after_a_conflict_takes_main` |
| AC3 | A member that follows the conflict hint through the tools merges. | `the_conflict_hint_leads_to_a_merge` (`tests/swarm.rs`) |
| AC4 | The conflict hint and the claim description name the current main. | `the_conflict_hint_leads_to_a_merge` |
| AC5 | The model of a claim that does not refuse records main as the base, and a keep keeps holder and epoch. | `theorem_a_claim_records_main_as_base` (Verus) |
| AC6 | A re-claim on an unchanged main keeps the base. A keep after a lapsed lease takes main. | `gate_claim_checks_out_main`, `gate_a_lapsed_keep_takes_main` |
| AC7 | A workspace with an older marker, or with none, is fenced with `stale_base`, and main keeps each change. | `gate_a_stale_workspace_never_merges`, `the_conflict_hint_leads_to_a_merge` |
| AC8 | A keep between two attempts of a submit fences the next attempt, and main keeps each change. | `a_keep_during_a_submit_never_drops_a_change_of_main` |
| AC9 | The old heal path of a lost base does not come back as a load of the old base. | `gate_keep_heals_a_lost_base` |
