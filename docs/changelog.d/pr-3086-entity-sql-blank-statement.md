## Entity SQL refuses blank SQL on every rusqlite version

`entity_sql::run` checks for blank SQL before `prepare`. Blank SQL holds
only whitespace, `--` and `/* */` comments, and semicolons. It returns
`EntitySqlError::Refused("the SQL holds no statement")`. rusqlite 0.43
returns its own `Error::Empty` for such SQL, which Harvest reported as
`EntitySqlError::Sql`. The check makes the refusal the same on rusqlite
0.42 and 0.43, and unblocks Dependabot PR #2790.

Tests: `an_empty_statement_is_refused` covers block, open-block and mixed
comments and lone semicolons. `blank_sql_holds_only_whitespace_comments_and_semicolons`
tests the helper, including near-misses such as `- 1` and `; SELECT 1`.
