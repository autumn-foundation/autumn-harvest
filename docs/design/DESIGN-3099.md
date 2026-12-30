# DESIGN-3099: pin a candidate overlay and check it on held-out items

Issue #3099. Parent: #2369. Follows #2380, #2381 and #2448, and their
designs [`DESIGN-2380.md`](DESIGN-2380.md),
[`DESIGN-2381.md`](DESIGN-2381.md) and [`DESIGN-2448.md`](DESIGN-2448.md).

## Problem

`agent_refine` picks an overlay from probes of its source runs. Nothing
measures that overlay on other inputs. The issue cites two papers. In
arXiv 2506.19773, tuned prompts gain 0.08 to 0.11 F1 in the domain that
tuned them, and -0.04 to +0.02 on another data set. So a gain on the
sources is weak evidence.

`agent_sweep` can measure a kind on a fixed item set. It reads the active
overlay only, so a caller must first put a candidate live to measure it.

A kind that runs only as a durable agent has no source run at all. Issue
#2577 refuses an `agent` run, and a sweep draw did not name its kind.

## Decision

### 1. A sweep pins a stored version

`SweepInput::overlay(version)` applies one stored version in place of the
active one. `bare_profile()` applies none. `SampleInput` has the same two
methods, because each sweep item is an `agent_sample` run.

- `OverlayPin` holds a version number, never overlay text. A version is
  immutable, so each run traces to one overlay. The pin adds a few bytes to
  each child input.
- `agent_profile_overlay` reads the named version. It applies it under the
  ceilings of the refine policy, as it does for the active version.
- The workflow checks the version that the read returns. An older worker
  can drop the new request field and read the active version. The run then
  fails, and does not report a version that it did not run.
- An activation moves the pointer, not the pin. So it does not stop a
  pinned sweep with `config_changed`.

### 2. A refine run checks its overlay on held-out items

`RefineInput::holdout(items, scorer)` adds one step between the loop and
the adoption gate:

1. The start step admits the sweep, before any model call.
2. A child sweep scores the base: the version that was active at refine
   start, or the bare profile.
3. `agent_refine_trial` stores the chosen overlay as an inactive
   `refine:<run>` version, and measures both prompts.
4. A child sweep scores that version.
5. `holdout_keeps` decides. A higher mean score keeps the overlay. An equal
   score keeps it only with a shorter prompt. Any other overlay ends the
   run as `held_back`.

The report holds both scores in `RefineReport::holdout`. The gate and an
auto adoption work as before. When the overlay waits, the gate uses the
stored version and puts no second one.

The length rule is a tie-break, as the issue asks. A weight that trades
score for length needs a unit that no operator can check.

A sweep gives a fair score only when each item ran to its end with a
verdict on an answer. A failed draw also gives a reject. An outage during
one sweep would then look like a loss, or like a gain. `SweepRow::faulted`
marks such a row, and the check ends as `incomplete`. It holds the overlay
back, because it has no evidence.

### 3. Sweep draws are the sanctioned sources

**A durable agent run stays refused as a source.** A probe replays one
task. A durable agent runs many ops in one entity history, over a
transcript, a memory and a workspace that change between ops. A replay
probe of one op needs the state at its start, and `eval` has no such cut.

**The draws of a sweep are the sanctioned path.** Each draw is an ended
`agent_loop` run of one task, so a probe replays it with no change to
`eval`. `agent_sample` now names the kind in each draw, so
`agent_refine_start` accepts it. The patch marker
`agent_sample_draw_kind` keeps the recorded inputs of a run in flight.

A draw runs the profile of the kind, not the op path. It has no memory, no
workspace and no transcript. So a refine from draws tunes the prompt for
single tasks. An app that needs more must put the context in the task text.

`agent_draws` and the samples of an agent op name no kind. The issue asks
for sweep draws only.

## Limits

- The run cannot know that a held-out item is new to the loop. The caller
  must keep the input of each source out of the set.
- A sweep child that fails in the engine returns no spend. The cost ledger
  keeps it, and the refine ledger does not.
- A sweep has no cost cap. A run with a cost cap checks it between the
  steps, so one sweep can pass it. The run then ends as
  `budget_exhausted`.
- The spend of the sweeps counts for the mesh of the kind profile, as each
  sweep does.
- One draw for each item is noisy. A caller names an item more than once.

## Brainstorm

| Question | Options | Choice |
|---|---|---|
| What a pin holds | The overlay text. A stored version. | The version. It keeps the audit trail, and an operator can activate what the sweep measured. |
| How to name the bare profile | A missing field. Version 0. An explicit value. | An explicit value. A missing field already means the active version. |
| Where the check runs | In the caller. In the run, before the gate. In the run, after the gate. | Before the gate. A person then decides with both scores in hand, and an auto adoption cannot skip the check. |
| How the run scores | A new loop. Child sweeps. | Child sweeps. They have the budget, the crash recovery and the parity already. |
| The size of a prompt | Tokens of a model. Bytes. | Bytes. The size needs no tokenizer and is the same on each worker. |
| An overlay with no gain | `unchanged`. A failure. A new status. | A new status. The run chose an overlay, so `unchanged` is wrong, and a failure hides the scores. |
| Sources of a durable agent | A replay of one op. Sweep draws. | Sweep draws. |

## Reverse brainstorm

How can the check pass a bad overlay, or do harm? Each failure has a guard.

| Failure | Guard |
|---|---|
| The loop fits the overlay to the items. | No stage request holds an item. A test reads each context. |
| An operator activates a version between the two sweeps. | Both sweeps pin a version. The gate then ends as `superseded`. |
| An outage makes the base look bad. | A faulted row gives `incomplete`. |
| The sampling policy changes between the two sweeps. | Both scores hold the policy revision. Two revisions give `incomplete`. |
| The budget cuts one side short. | A sweep that used its whole cap gives `budget_exhausted`. |
| A held-out draw writes with an overlay that nobody approved. | The draws keep only `probe_effects`. |
| The check stores a version, and the gate stores it again. | `adopt_trial` uses the version of the check. |
| That version counts as an earlier wait, so no auto adoption fires. | `adopt_trial` leaves the version of the check out of that search. |
| A retry of the store step stores two versions. | It looks for its own version first. |
| The pin raises a bound. | The ceilings of the refine policy apply to a pinned version too. |

## Six hats

- **White.** One item costs two draws. A set of 50 items costs 100 draws.
- **Red.** An operator trusts a number more than a diff of two prompts.
- **Black.** A small set gives a coarse score. One item can decide.
- **Yellow.** The sweep pin also serves a manual A/B test with no refine.
- **Green.** A later issue can add a margin to the keep rule.
- **Blue.** The check is off by default. A run with no `holdout` records the
  same history as before.

## Formal model

`formal/verus/src/refine_holdout.rs` proves `holdout_keeps`. A kept overlay
never lowers the score. An overlay with the same score and size is held
back. The rule is a strict order, so a chain of kept overlays never comes
back to an earlier one.

## Tests

| Done when | SQLite | Postgres |
|---|---|---|
| Two sweeps of one item set report two versions | `sweep.rs`: `two_sweeps_of_one_item_set_report_two_pinned_versions` | `refine_holdout_postgres.rs`: the same name |
| A refine records both held-out scores | `refine_holdout.rs`: `a_better_overlay_reaches_the_gate_with_both_scores`, `an_overlay_with_no_gain_is_held_back` | `refine_holdout_postgres.rs`: `a_better_overlay_is_adopted_and_one_with_no_gain_is_held_back` |
| A sweep draw is a source | `refine_holdout.rs`: `a_sweep_draw_is_a_refine_source` | `refine_holdout_postgres.rs`: the same name |

`refine_holdout.rs` also covers the tie-break, the base version, auto
adoption, an outage, the budget, the refusals and the strict replay.
