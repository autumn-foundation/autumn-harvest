## Phase — No arbitrary caps on agent prompt content (issue #3163)

The only real limit on what goes to a model is its context window. Fixed
caps that rejected or cut prompt content are gone. Each remaining bound
follows the request cap of the run or names the failure it prevents.

**Removed:**

- `MAX_OVERLAY_BYTES` (64 KiB) and `OverlayStoreError::TooLarge`. A put of
  a skill set of 77,752 bytes failed every time, so a littleguy agent ran
  on a stale skill set for weeks. The engine payload caps bound a version.
- `MAX_SKILLS` (32), `MAX_SKILL_BODY_BYTES` (32 KiB) and
  `MAX_SKILL_SUMMARY_CHARS` (200). The skill listing now fits a quarter of
  the request cap. Over that budget, later skills show their name only,
  then the rest are left out, and a last line counts what was left out.
  A history from before the change keeps its whole listing on replay
  (patch `agent_skill_listing_fit`).
- `MAX_PASS_FACTS` (32) and `MAX_FACT_PART_CHARS` (200). A pass keeps every
  valid fact. Its output cap bounds what the model writes. A history from
  before the change keeps the old cut on replay (patch
  `agent_consolidate_unbounded_facts`), so its write input still matches.
  A write over the activity payload cap rejects its largest edits until
  it fits, so a pass over a large block still moves on.
- `DEFAULT_MAX_TEXT_BYTES` (1,000) and `DEFAULT_MAX_PASS_EPISODES` (20).
  `EpisodeSettings::max_text_bytes` and `max_pass_episodes` are now
  `Option<u32>`, unset by default. An episode keeps the whole answer. A
  pass reads the oldest episodes that fit, and the rest wait for the next
  pass. One episode over a cap is cut, with a note of the bytes left out. The read result and the turn input each fit the activity payload
  cap whole, and the model request, with its instructions, fits the
  request cap.
- `DEFAULT_MAX_NOTES_BYTES` (8 KiB). `ContextReset::max_notes_bytes` is now
  `Option<u32>`. With no setting, `ContextReset::notes_bound` gives half
  the room that `reset_at_percent` leaves under the request cap.
- `followup::MAX_PROMPT_CHARS` (2,000). With no
  `Followups::max_prompt_chars`, a prompt takes at most a quarter of the
  request cap. A recorded task with no field keeps 2,000 characters on
  replay (`LEGACY_MAX_PROMPT_CHARS`). `Followups::new` sets the new field
  `prompt_follows_cap`. A recorded setting has no such field, so it
  encodes to its recorded shape, and activity inputs that carry it match.

**Kept, with the failure each prevents in its doc comment:**
`DEFAULT_MAX_EPISODES` (storage of the episode log), and the MCP import
guards `MAX_DESCRIPTION`, `MAX_INPUT_SCHEMA` and `MAX_LISTED_TOOLS`
(untrusted server input).

**Breaking:** `OverlayStoreError::TooLarge` is gone. The fields
`EpisodeSettings::max_text_bytes`, `EpisodeSettings::max_pass_episodes`
and `ContextReset::max_notes_bytes` are `Option<u32>`. The builder methods
keep their signatures. `context_reset::definition` takes the request cap.

**Tests:** `a_large_skill_overlay_is_stored` (regression for the 77,752
byte overlay), `a_large_skill_set_cuts_its_listing_to_the_request_cap`
(runs, cuts and replays), `a_long_listing_cuts_back_in_steps`,
`a_pass_fits_its_episodes_to_the_request_cap`,
`a_fitted_pass_request_fits_the_cap`, `a_long_single_episode_is_cut_to_fit`,
`a_write_over_the_payload_cap_rejects_its_largest_edits`,
`a_long_reply_keeps_every_fact_and_an_older_pass_replays` (an older
history replays with the old cut), `the_legacy_cut_matches_the_old_bounds`,
`a_pass_keeps_every_valid_fact`, `an_unset_notes_bound_follows_the_request_cap`,
`an_unset_bound_follows_the_request_cap` and the decode tests for recorded
settings.
