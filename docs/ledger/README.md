# Ledger profiles (issue #2364)

Every function that sends SQL to Postgres or SQLite has a Ledger profile.
A profile records what the query touches, what makes it run, and whether
Ledger has measured its cost. The gate
`cargo xtask audit ledger-profiles`
([`xtask/src/audit/ledger_profiles/mod.rs`](../../xtask/src/audit/ledger_profiles/mod.rs))
fails CI's `lint` job when a query has no profile, or when a profile no longer matches
its query.

Ledger is the query-cost pass of this repository. It measures shared
buffers with `pg_stat_statements` and publishes each result in a
`docs/performance-*.md` page. See [the claim-path page](../performance.md)
and [the deep-backlog page](../performance-deep-backlog.md). Before the
catalog, only the queries that Ledger chose to measure had any record.

## Where a profile lives

The catalog has one TOML file for each source file, at the same path under
the crate name:

| Source file | Catalog file |
|---|---|
| `crates/autumn-harvest/src/queue/enqueue.rs` | `docs/ledger/autumn-harvest/queue/enqueue.toml` |
| `crates/autumn-harvest-plugin/src/durable_route/stream.rs` | `docs/ledger/autumn-harvest-plugin/durable_route/stream.toml` |

A profile is a table keyed by the function's path inside its file. A method
is `Type::method`. A function inside an inline module is `module::function`.
A `macro_rules!` macro is `name!`.

```toml
["claim_task_one_statement"]
driver = "per_task"
backend = ["postgres"]
kind = ["read", "write"]
tables = ["harvest_task_queue", "harvest_workflow_executions"]
measured = "docs/performance.md"
```

One file per source file keeps the catalog from becoming a conflict magnet.
Two PRs conflict on the catalog only when they change queries in the same
source file, and then they conflict on that source file too.

## The fields

| Field | Values | Set by |
|---|---|---|
| `driver` | `per_task`, `per_tick`, `per_request`, `setup`, `test_support` | the author |
| `backend` | `postgres`, `sqlite` | the scan, at least |
| `kind` | `read`, `write`, `ddl` | the scan, at least |
| `tables` | table names | the scan, at least |
| `measured` | a `docs/` page, or `unmeasured` | the author |
| `plan` | a page under `docs/ledger/plans/` (optional) | `cargo xtask audit ledger-census plan` |

`driver` says what makes the query run, and so how often it runs:

- `per_task`: each task claim, completion, heartbeat or decision commit.
  Its cost scales with throughput.
- `per_tick`: each pass of a background loop, scanner or sweeper. Its cost
  scales with the backlog that the pass reads.
- `per_request`: each API, UI, CLI or client call.
- `setup`: startup, a migration, or an operator maintenance operation such
  as a partition layout change or a shard rebalance.
- `test_support`: a test or verification harness that ships behind a
  feature.

The scan detects `backend`, `kind` and `tables` from the function body. It
also reads a same-file builder whose name ends in `_query`, `_sql`, `_stmt`,
`_ddl` or `_statement`, and an upper-case constant. A profile must list at
least what the scan detects. It can list more, because the scan cannot
follow a query that another module builds.

`measured` names the Ledger page that measures a query of the function. The
page must exist and must name the function. Write `unmeasured` when no page
does. An `unmeasured` profile is not a defect. It is the list of queries
whose cost nobody has measured yet:

```sh
grep -rl 'measured = "unmeasured"' docs/ledger | wc -l
grep -rB5 'measured = "unmeasured"' docs/ledger | grep -B4 'per_task'
```

## When you add or change a query

1. Run the gate:

   ```sh
   cargo xtask audit ledger-profiles
   ```

2. For a missing profile, print a stub and paste it into the catalog file:

   ```sh
   cargo xtask audit ledger-profiles --scaffold
   ```

   The stub has `driver = "CHOOSE"`. Choose a driver. The gate refuses any
   other value.

3. When you rename or delete a function, rename or delete its profile. The
   gate reports a profile that matches no function.

4. When Ledger measures a query, set `measured` to the page.

5. To refresh a `plan` page, run the census below again.

## What the scan counts as a query

- `sql_query(...)`, `insert_into(...)`, `diesel::update(...)` and
  `diesel::delete(...)`
- the Diesel methods `load`, `load_stream`, `first`, `get_result`,
  `get_results`, `execute` and `batch_execute`, with one argument
- the `rusqlite` methods `prepare`, `prepare_cached`, `query_row`,
  `query_row_and_then`, `query_map`, `query_and_then`, `execute`,
  `execute_batch` and the `pragma_*` calls

Code under `#[cfg(test)]` or `#[test]` is out of scope, and so is a module
that a `#[cfg(test)] mod name;` declaration includes. `autumn-harvest-redis`
sends Redis commands, not SQL. `autumn-harvest-macros` generates calls into
engine functions, and those functions hold the queries.

The scan reads source text. It does not compile the code. Its self-test
covers the forms that it must get right: comments, strings, raw strings,
lifetimes, atomics, `impl` blocks, macros and test modules.

```sh
cargo xtask audit ledger-profiles --self-test
```

## How the first catalog was written

The scan found the query sites and filled `backend`, `kind` and `tables`.
Each `driver` came from the role of the module, with a per-function
override where a function plays a different role. Each `measured` link
names a page that names both the function and its module. A driver is a
judgment. Correct one in a normal PR when a profile is wrong.

## Plans: the access path of each query (issue #2366)

`measured` needs a Ledger page with real buffer counts, and each page costs
a benchmark. The census is a cheaper first pass over the whole catalog. It
records whether an index can serve each statement. The result is in
[`plans/`](plans/README.md), and the `plan` field of a profile links its
page.

The census has two steps:

1. `crates/autumn-harvest/src/ledger_census.rs` installs a Diesel instrumentation
   hook when `HARVEST_LEDGER_CENSUS` names a file. While the DB suites run,
   the hook writes each statement, its bind values and the source frames of
   its call stack. The module exists only with the `ledger-census` feature,
   and the variable is unset in every ordinary run.
2. `cargo xtask audit ledger-census`
   ([`xtask/src/audit/ledger_census/mod.rs`](../../xtask/src/audit/ledger_census/mod.rs)) maps each
   statement to the profile of the innermost profiled frame. It then runs
   `EXPLAIN (GENERIC_PLAN, FORMAT JSON)` for each statement on a migrated
   database, with `enable_seqscan = off`.

`enable_seqscan = off` makes the planner take any index that can serve the
predicate. A `Seq Scan` that remains means that no index can, so that
finding does not depend on table size or statistics. Bool and string bind
values replace their parameters first, as in the custom plan that Postgres
makes for each call. Without them, a generic plan cannot use a partial index
such as `WHERE NOT consumed`.

A generic plan also cannot infer the type of a parameter in `($3)[2]` or
`unnest($1)`. When a plan fails, the script guesses each type from the
recorded bind value and plans again with casts. A statement that still
fails shows its error on the page. Most are a list of `None` with no type,
or a table that a partition or preview step creates at run time.

The tables are empty, so the index that the planner picks among several
usable ones is a hint only. A plan is not a buffer count, so the census
does not change `measured`.

```sh
export HARVEST_LEDGER_CENSUS=/var/tmp/census.jsonl
export RUSTFLAGS="-C link-arg=-Wl,-u,harvest_ledger_census_anchor"
cargo test --target x86_64-unknown-linux-gnu -p autumn-harvest \
    --features ledger-census --test integration -- --test-threads=6
cargo test --target x86_64-unknown-linux-gnu -p autumn-harvest-plugin \
    --features autumn-harvest/ledger-census --tests -- --test-threads=1
cargo xtask audit ledger-census attribute /var/tmp/census.jsonl
cargo xtask audit ledger-census plan postgres://postgres@127.0.0.1/ledger_plan --driver per_tick
```

The hook installs itself from `.init_array`, before `main`. The `-u` flag
makes the linker keep the module in every test binary, so neither crate's
tests need a call site. `--target` keeps `RUSTFLAGS` off the build scripts
and proc macros, which do not link the module.

Run the suites with no `HARVEST_TEST_DATABASE_URL`, so that each suite boots
a migrated container. Apply every migration to the plan database first.
`attribute` writes `docs/perf-artifacts/ledger-census/statements.json`,
which is committed, so `plan` needs no test run. The census reaches only the
profiles that the suites exercise. `plan` lists the rest as not reached.

### SQLite (issue #2429)

The same hook covers SQLite. It registers a SQLite auto-extension, which
runs for each connection that the process opens. The extension installs a
`trace_v2` callback that records each statement when it starts to run. Its
line carries `"backend": "sqlite"` and no bind values.

`plan-sqlite` needs no database. It replays every SQLite `CREATE` and
`ALTER` statement that the census recorded into an in-memory database. It
then runs `EXPLAIN QUERY PLAN` for each statement, with each parameter
unbound. SQLite has no `enable_seqscan`. With no statistics it assumes a
large table, so it takes any index that can serve the predicate. A `SCAN`
that names no index is the finding, as a remaining `Seq Scan` is.

```sh
export HARVEST_LEDGER_CENSUS=/var/tmp/census.jsonl
export RUSTFLAGS="-C link-arg=-Wl,-u,harvest_ledger_census_anchor"
cargo test --target x86_64-unknown-linux-gnu -p autumn-harvest-sqlite \
    --features autumn-harvest/ledger-census
cargo test --target x86_64-unknown-linux-gnu -p autumn-harvest \
    --features ledger-census,owner-disk-cache --lib -- owner_disk_cache entity_sql
cargo xtask audit ledger-census attribute /var/tmp/census.jsonl
cargo xtask audit ledger-census plan-sqlite
```

A profile whose statements are only DDL or pragmas, such as the schema
set-up, has nothing to plan. `plan-sqlite` names it in its not-reached list.
