## Pin a candidate overlay, and check it on held-out items (issue #3099)

- `SweepInput::overlay(version)` runs a sweep under one stored overlay
  version, active or not. `bare_profile()` runs it with none. The report
  and each row name the version. `SampleInput` has the same two methods. A
  version pin with no overlay store is refused as `no_overlay_store`.
- `RefineInput::holdout(items, scorer)` checks the overlay that the loop
  chose. The run scores the base and the overlay on the items with two
  pinned sweeps. It keeps the overlay for a higher score, or for an equal
  score with a shorter prompt. Any other overlay ends the run with the new
  status `held_back`. `RefineReport::holdout` holds both scores. The check
  is off by default. A bad set fails the run as `RefineHoldoutRefused`
  before any model call.
- Each draw of `agent_sample` names its kind, so the draws of a sweep are
  valid sources of `agent_refine`. A durable `agent` run stays refused.
- An outage is not a score. `SweepRow::faulted` marks a row
  whose draw or score failed.

SQLite and Postgres behave the same. There is no migration and no new event
variant. The patch marker `agent_sample_draw_kind` keeps a sample run in
flight on its recorded inputs. Upgrade every worker before you start a run
with a pin or a held-out set.

New public fields: `SweepInput::overlay`, `SampleInput::overlay`,
`SweepRow::faulted`, `RefineInput::holdout` and `RefineReport::holdout`. A
struct literal of one of these types needs the new field.

Proof: `formal/verus/src/refine_holdout.rs`. Tests: `sweep.rs`,
`refine_holdout.rs` and `refine_holdout_postgres.rs`. The design is in
`docs/design/DESIGN-3099.md`.
