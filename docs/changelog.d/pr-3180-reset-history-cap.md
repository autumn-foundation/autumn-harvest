## Fix — every reset checks the history cap before commit (PR #3180)

A reset copies the source prefix and adds a `WorkflowResetFork` marker. So
a plain reset can store a history at a worker history cap that the source
stayed under. Both backends checked the cap only for a reset of a fork
(issue #2000). The new run then dead-lettered on its first workflow task,
after the source was sealed.

Both backends now check the cap for every reset, before commit. A refusal
is `WorkflowResetError::HistoryCapReached` (`409`), and the source stays
unsealed. Without a registry the Postgres caps are unknown, so the check
sends no query. No migration and no new `WorkflowEvent` variant.

Tests: `a_reset_that_reaches_a_history_cap_is_refused` on Postgres, with its
SQLite twin of the same name. Each fails without the fix.
