## Accept an OpenRouter alias in the cost ledger model id

OpenRouter names a moving alias with a leading `~`, such as
`~google/gemini-neon-latest`. The cost ledger refused `~`, so the agent
harness recorded each turn of such a model under the model `unknown`.

- `llm_ledger::MODEL_ID_PUNCTUATION` is now `._:/@+~-`. The new set holds
  every id that the old set held.
- New migration `20261206190355_harvest_llm_ledger_model_tilde` swaps
  `harvest_llm_ledger_model_check` for the wider check. It adds the check
  `NOT VALID` and scans no row, because each stored row already meets it.
  `down.sql` restores the old check `NOT VALID`, so a stored row with `~`
  stays.
- The SQLite backend rebuilds an older `harvest_llm_ledger` in `migrate`,
  because `CREATE TABLE IF NOT EXISTS` keeps the old check. The rows and
  the index come over in one transaction.
- No `WorkflowEvent` variant, no event rewrite, no replay impact.

Tests: the core and both table checks accept `~google/gemini-neon-latest`
and still refuse a space. An old SQLite file keeps its rows after the
rebuild and then accepts the alias. The agent harness records a turn of an
alias model under its own id. The migration ran up, down and up again on
Postgres 16.
