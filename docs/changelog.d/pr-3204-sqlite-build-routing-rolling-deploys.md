## SQLite parity — build routing in rolling deploys (issue #3195, #2948)

Five paths of a SQLite fleet in a rolling deploy now keep a run on code of
its own build, or stop a wait for a build that never comes.

- **Decider wire revision.** `DECIDER_REVISION` (now 1) names the verdict
  fields that a driver reads: the frozen runs, the frozen trigger targets and
  target types, the body admission, the slot admission and the decider build.
  Each `RemoteDecision` carries `min_revision`, and the market row stores it
  in the new `revision` column (added on open to an older table). A decider
  of a lower revision skips the row at its claim. Each `RemoteVerdict` names
  its `revision` and `build`. A verdict below the revision of its decision
  does not settle unless its local body ran. The driver drops the decision,
  and the next drive publishes a fresh one. So a driver never reads its own
  registry for a child type, a successor type, a trigger target type or an
  admission that an older decider did not freeze.
- **Revoked compat pairs.** The settle checks the decider build against the
  compat pairs of now. A pair that an operator revokes after the claim of a
  decision stops its verdict, unless the local body ran.
- **Session tasks.** The inline claim takes a session task and a reserved
  session step whatever the build of the run, as a Postgres activity claim
  reads no build. A run that the driver may not decide gets its session or
  its `SessionAcquireTimeout`.
- **Updates.** An update of a run whose build the driver may not run is
  refused with `SqliteError::UpdateBuildIncompatible` (HTTP `409`) and
  writes no event. Postgres runs the handler in a workflow task on a
  compatible worker, so it has no such gap.
- **Digestless frozen targets.** A frozen trigger target of a decider built
  before the input digest has no digest. It now matches no input. Its
  frozen keys no longer admit the input of a mapping that changed before
  the settle. The driver resolves the keys with its own key expressions,
  or waits in the outbox when it has none.

No new `WorkflowEvent` variant and no file migration. The control database
market table gains one nullable column.

Tests: `remote_build_routing` (update refusal, session acquire and timeout,
revoked pair), `remote_frozen_wins` (pre-revision child start and
continue-as-new verdicts), `remote_frozen_triggers` (digestless
target after a mapping change), `market::decision_revision_tests` (claim filter,
column add) and `remote_decision::tests` (settle rule).
