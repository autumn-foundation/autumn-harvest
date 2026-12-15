## Phase 5 — operator docs of the write ledger (issue #3077)

Part of epic #2972, phase 5 (write ledger export). The operator docs now
say what a write ledger record holds and what erasure does, on both
backends.

- `docs/audit-export.md` has a new section, "The write ledger of agent
  writes". It states the opt-in switch on each backend, the fields of a
  record, the OCSF shape, the keyed digest formula and its domain tags,
  the root rotation, the erasure rule, and the chain field order with the
  text form of each field, so a receiver can recompute a link. It says
  that the export is not a Ledger profile of `docs/ledger/`.
- `docs/sqlite-backend.md` and `docs/sqlite-plugin.md` document the switch,
  the export and the key destroy on SQLite. Both now say that the
  `audit_export_*` options do nothing on SQLite until #2947.
- Section 29 of `docs/agent-adapter.md` has a new "The write ledger
  (phase 5)" part, with a doctest of `write_ledger_config`.
- New upgrade guide `docs/upgrading/agent-write-ledger.md`. It moves the
  migration note of `20261214173135_harvest_write_ledger` out of the
  0.12.0 guide, because the migration lands after 0.12.0. It states the
  grants, the roll order and the rollback.
- New `HarvestSqlite::destroy_write_ledger_key`. Before it, an app under
  `HarvestPlugin` on SQLite could not reach the key destroy of #3075.
  Test: `the_handle_destroys_the_write_ledger_key_of_a_run`.
- Guards in `audit_export_docs.rs`:
  `the_write_ledger_section_names_the_opt_in_switch`,
  `the_write_ledger_section_says_it_is_not_a_ledger_profile`,
  `the_write_ledger_section_names_each_domain_tag_of_the_code`,
  `the_write_ledger_section_names_each_entry_field`,
  `the_write_ledger_section_states_the_ocsf_shape`,
  `the_write_ledger_section_states_the_text_form_of_each_field`,
  `the_write_ledger_section_describes_the_canonical_bytes_of_the_code` and
  `the_sqlite_guides_name_the_write_ledger_and_the_audit_export_gap`. The
  domain tag, field and OCSF guards read the values from the code. The
  canonical bytes guard builds the chain bytes from the rules of the page
  and compares them with the bytes of the code.
- No new `WorkflowEvent` variant, no writer of `harvest_events`, no
  migration and no patch id.
