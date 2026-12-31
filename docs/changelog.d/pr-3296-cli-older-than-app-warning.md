## Phase X.Y — The `harvest` CLI warns when it is older than the app

The CLI embeds the migrations of its own version. So an older CLI found
nothing pending, and `harvest migrate status --check` exited `0` while the app
still needed migrations.

- `harvest migrate status` and `harvest migrate run` read the version of
  `autumn-harvest` in the nearest `Cargo.lock`. They warn on stderr when the
  CLI is older.
- **Behavior change:** with an older CLI and nothing pending,
  `harvest migrate status --check` now exits `2`, "could not determine". A
  known pending migration still exits `1`.
- `harvest preflight` compares its version with the version in the server's
  report, and warns. Its exit code does not change. This works for a Postgres
  server and a SQLite server.

Limit: with no `Cargo.lock` near the current directory, `harvest migrate`
cannot compare the versions and stays silent.

No migration, no new `WorkflowEvent` variant and no new flag.
