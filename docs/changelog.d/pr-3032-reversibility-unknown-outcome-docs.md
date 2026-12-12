## Docs: the unknown outcome, the drain order and the rollback limit (issue #3032)

Part of epic #2972, phase 2 ("the unknown outcome"). This ticket documents
how an operator deploys phase 2, and when a rollback is safe.

- The upgrade guide `docs/upgrading/agent-unknown-outcome.md` opens with two
  sections. "Drain before the opt-in or a ceiling above `Off`" gives the
  deploy order. It also says why the fault paths and the SQLite column need
  no drain. "No rollback below phase 2 while `agent_unknown_outcome` is set"
  says why a rollback loses the pending entries. It lists the queries that
  find each run, and the steps that clear one.
- Sections 6, 10, 11 and 14 of the upgrade guide now link those sections.
  Sections 10 and 11 no longer say that `Enforce` stays refused, and
  section 1 names issue #3017 as the reader of `Refused`.
- `docs/agent-adapter.md`:
  - section 5 has a new table of what the model reads after each fault, and
    the pending gate names the rollback limit;
  - section 6 explains `ActivityContext::earlier_starts` on each backend,
    the re-run guard, `AgentHarness::rerun_in_doubt` and a crash inside a
    reconcile;
  - section 29 says that a run with no opt-in records a kind on a fault
    path. Its `Enforce` part links the drain order and the rollback limit.
- The phase 2 record has an "As built (#3032)" note in section 6.2.

Tests: four new guards in `tests/reversibility_docs.rs`, red first on the
missing sections and links. They read the patch ids from the hub table and
the texts from public constants (`OUTCOME_UNKNOWN`, `NOT_SAVED_NOTE`,
`UNKNOWN_OUTCOME_ATTR`, `TOOL_RECONCILE_PREFIX` and the `ReconcileVerdict`
wire names), so no guard holds a copied list. Docs and tests only: no
`WorkflowEvent` variant, no migration, no SQL and no patch id.
