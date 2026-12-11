## Docs: the documented Postgres floor is now 13+

The README requirement moves from Postgres 12+ to Postgres 13+. On Postgres
12, `gen_random_uuid()` exists only through `pgcrypto`. An install outside
`public`, or a second install in another schema, then fails with
`gen_random_uuid() does not exist`. Assay 18
(`docs/assays/0018-postgres-12-pgcrypto-schema.md`) measured that failure in
2 of 4 setups. Postgres 14 and 16 passed every setup.

No code, schema or migration changes. No engine code reads the server version,
so an existing Postgres 12 install keeps running as before. It is no longer a
supported target. CI still tests Postgres 16 only.
