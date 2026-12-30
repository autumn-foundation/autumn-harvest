## Phase — Sweep tool rows carry the scorer verdict (issue #3100)

`SweepToolRow` has a new field `verdict`. It is the `Verdict` of the
selected draw: `{"score": 0.5}` or `{"reject": "reason"}`. The calling model
now reads in the same op why a row is not `ok`. Before, a row said only that
its scorer did not accept it.

- `SweepRow` already kept the verdict and cut a reject reason to
  `MAX_SWEEP_REASON_BYTES` (256). The tool result now passes it on. A
  rejected row has no answer, so its reason takes less room than an answer.
- A row with no draw has no `verdict`. An old result still parses, and a row
  with no verdict keeps its old JSON shape.
- The patch `agent_sweep_row_verdict` gates the field. The rows are part of
  the next model input, which history records. A history from before the
  change replays with no verdict.
- A score carries no text. A scorer that must explain itself rejects with a
  reason.

**Source change:** code that builds a `SweepToolRow` literal must set
`verdict`.

There is no new event and no migration. The agent loop is the same code on
Postgres and SQLite.

**Tests:** `each_row_tells_the_model_the_verdict_of_its_scorer`,
`a_row_that_did_not_run_has_no_verdict`,
`a_history_from_before_the_verdict_still_replays` and
`a_result_from_before_the_verdict_still_parses`.
