## Agent: allow an Enforce ceiling and close the phase 2 gate (issue #3031)

Part of epic #2972, phase 2 ("the unknown outcome"). This ticket closes the
phase 2 gate, so the harness now allows the `Enforce` mode.

- `AgentHarness::reversibility_ceiling(RevMode::Enforce)` returns `Ok`.
  Phase 1 refused it with `CeilingRefused::EnforceNotYet`, because outcome
  kinds first exist in phase 2. That variant is removed. It never shipped
  in a release. `CeilingRefused` keeps `Unknown`, which the builder always
  refuses.
- The ceiling still defaults to `Off`. Raise it only after the workers of
  the previous release drain, and turn `Enforce` on only from shadow data.
- The clamp stays until phase 3. A class whose basis is not
  `HarnessVerified` still reads `Irreversible` under `Enforce`.
- A model-turn or tool-call activity that decodes a request mode that it
  does not know now acts as `Enforce`, the strictest mode that it
  implements (hub section 2.1). A phase 1 activity acted as `Shadow`.
- The hidden hook `AgentHarness::enforce_ceiling_for_tests` of #3021 is
  removed. Each test that used it now calls
  `reversibility_ceiling(RevMode::Enforce)`.
- The `Enforce` heartbeat test of record row 11 now replays each run of
  the agent strictly.

Gate walk: V11 to V16, the phase 2 rows of record section 9, the phase 1
rows that name `Enforce`, the `earlier_starts` conformance scenario and the
hub section 1.6 tests each pass. Hub section 5 criterion 2 holds for phase
2: no new `WorkflowEvent` variant, no new writer of `harvest_events`, no
Postgres migration, and no change to `CLAUDE.md`. The phase 2 record,
section 10, lists where each row lives.

Tests: `agent_reversibility.rs` `enforce_ceiling::enforce_ceiling_is_accepted`
(red first on `EnforceNotYet`), `tool_call_recheck::an_unknown_request_mode_acts_as_enforce`,
and the unit tests of `reversibility::call` and `reversibility::turn`. There
is no new `WorkflowEvent` variant, no migration, no SQL and no new patch id.
