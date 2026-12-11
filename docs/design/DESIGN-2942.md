# Design — the SQLite parity guard (issue #2942)

A refusal on SQLite is a gap to close, not a documented limit. This record
plans the guard that makes each gap visible to CI. The guard fails on each
of these:

- a new refusal;
- a new Postgres option that SQLite does not classify;
- a Postgres route that SQLite does not serve;
- a `#[dag]` feature with no conformance scenario.

**No migration. No new `WorkflowEvent` variant. No `harvest_events` write. No
new route. No public API.**

---

## 0. Planning record

### 0.1 Facts found before the plan

| # | Fact | Source |
|---|------|--------|
| F1 | The conformance guard sees only the commands and named rejections of the runtime. It does not see a registration refusal, a schedule refusal, a plugin option or a route. | `crates/autumn-harvest-conformance/tests/conformance/coverage.rs` |
| F2 | `unsupported_workflow_feature` and `unsupported_activity_feature` are `if` chains. Nothing lists their features. | `runtime/features.rs` |
| F3 | `check_supported` and `refuse_unsupported_override` build a `(field, bool)` array from a value. | `crates/autumn-harvest-sqlite/src/schedule.rs` |
| F4 | `build_sqlite` refuses through a closure. Each check reads a field, and some fields exist only under a cargo feature. | `crates/autumn-harvest-plugin/src/plugin/build.rs` |
| F5 | The SQLite router sends each unported path to a catch-all `501`. A path with a missing method gets `405`. | `crates/autumn-harvest-plugin/src/sqlite/api.rs` |
| F6 | `management_api_routes()` lists every Postgres route. The OpenAPI tests pin it to the router. | `src/api/contract.rs`, `tests/openapi_spec.rs` |
| F7 | A DAG lowers to a shadow `WorkflowInfo`. Its handler holds the whole graph, so the conformance drivers can run it as a workflow. | `DagInfo::as_workflow_info` |
| F8 | No core option struct is `non_exhaustive`, so a test can destructure each one with no `..`. | `info.rs`, `policy.rs`, `schedule_patch.rs`, `dag.rs` |
| F9 | Postgres also refuses an acquire beside `StartTimer`, a local activity beside a durable awaitable, and an external activity beside another awaitable. It accepts two local activities in one batch, unawaited commands in the last cycle, and a cross-type continue-as-new. | `worker/commands.rs:175`, `worker/extract.rs:643`, `worker/extract.rs:881`, `worker/commands.rs:698`, `worker/continue_as_new.rs:93` |
| F10 | The gap issues are #2935 to #2949, except #2942. Each one names its refusals. | issue bodies |

### 0.2 Brainstorm — how does a refusal become visible?

| # | Idea | Verdict |
|---|------|---------|
| B1 | Turn each refusal chain into a table of `(feature, hint, predicate)`. A guard reads the table. | **Adopted** for `features.rs` and `schedule.rs`. The table is the code that refuses, so it cannot drift. |
| B2 | Scan the source for `SqliteError::Unsupported`. | Rejected for options. A scan misses a feature that a helper names. Kept for commands, where `coverage.rs` already scans named rejections. |
| B3 | A census test that destructures each option struct with no `..`. Each field is honoured, inert, refused or ignored. | **Adopted.** A new Postgres field is a compile error until its author classifies it. |
| B4 | Probe each route over HTTP on a booted SQLite app. | **Adopted** (F5, F6). |
| B5 | A text diff of route paths. | Rejected. #2941 reports false positives and false negatives. |
| B6 | One allow list for every surface. | Rejected. The tables are crate-private. Each crate keeps its own list in the guard that reads it. |
| B7 | Key each command gap by its rejection scenario. | **Adopted** (F9). One token, such as `AcquireMutex`, covers a shared rule and a gap. A scenario names one shape. |
| B8 | A DAG feature census over `DagTask`, `TriggerRule`, `DagInputBinding`, `MapFailurePolicy` and `GateTimeoutAction`. | **Adopted.** Each feature needs a scenario that runs on both backends. |
| B9 | A ratchet over the allow lists against the merge base. | **Adopted.** `cargo xtask audit parity-gaps` fails when a list gains an entry. |

### 0.3 Reverse brainstorm — how could the guard fail to catch a gap?

| # | Failure | Counter |
|---|---------|---------|
| R1 | An author adds a refusal and its allow-list entry in one PR. | The ratchet (B9) fails the `lint` job. |
| R2 | An author adds a Postgres field and SQLite drops it silently. | The census (B3) does not compile until the field is classified. An `Ignored` field is a gap with an issue. |
| R3 | An allow-list entry outlives its refusal. | Each guard fails on a stale entry, so the list shrinks when a gap closes. |
| R4 | A route answers `405` or `400` in place of `501`. | The sweep treats `405` as a gap. A `400` that names SQLite is an option refusal, left to each gap issue. |
| R5 | A stream route holds its response open, and the sweep hangs. | Each probe has a timeout. A timeout means the route serves. |
| R6 | A refusal exists only under a cargo feature, so CI never sees it. | Each plugin check is listed without a feature. Only its predicate reads the feature. |
| R7 | A DAG feature runs only on SQLite. | The DAG census needs a `Same` scenario. `runner::check` runs it on both backends and replays each history. |
| R8 | A scenario claims a DAG feature that its graph does not use. | A guard reads the built `DagDefinition` of each scenario and derives its features. |
| R9 | A comment states Postgres behaviour wrongly. | F9 corrects `corpus.rs` and `commands.rs`. |

### 0.4 Six thinking hats

- **White (facts).** F1 to F10. Many Postgres routes answer `501` on SQLite today.
- **Red (feelings).** A long allow list looks like debt. That is the point: the list is the debt, in one place, with an issue on each line.
- **Black (risks).** A route sweep is slow, and an app boot can flake. One boot serves every probe. The tables change `const fn` checks into plain `fn`s, with no caller in a `const` context.
- **Yellow (value).** Each gap issue gets a test that turns green when its entry goes. "Done" becomes "the entry is gone".
- **Green (alternatives).** A per-gap `#[ignore]` test. It hides the gap in a skipped test. Rejected.
- **Blue (process).** Red: the guards and the DAG scenarios fail first. Green: the tables, the lists and the fixes. Refactor: the census, the ratchet and the docs.

---

## 1. Decisions

1. **Runtime guard** (`crates/autumn-harvest-sqlite/src/runtime/parity.rs`, test only). The registration and schedule tables, and a census of `WorkflowInfo`, `ActivityInfo`, `WorkflowSchedule` and `WorkflowSchedulePatch`. `RUNTIME_GAPS` lists each refused or ignored field with its issue. `SHARED` lists each refusal that Postgres makes too, with its reason.
2. **Command guard** (`coverage.rs`). Each rejection scenario and each unreachable rejection is in `COMMAND_GAPS` or `POSTGRES_RULES`.
3. **Plugin option guard** (`crates/autumn-harvest-plugin/src/sqlite/parity.rs`, test only). `build_sqlite` destructures `HarvestPlugin` with no `..`. Each refusal is a named check in `sqlite_option_checks`, `builder_checks` or `tenant_check`. `OPTION_GAPS` keys each one by its name.
4. **Route guard** (`tests/sqlite_plugin/route_parity.rs`). One boot. Each route of `management_api_routes()` gets one request. A `501` or a `405` must be in `ROUTE_GAPS`.
5. **DAG scenarios** (`tests/conformance/dags.rs`). Each DAG feature has a scenario, run on both backends. One scenario can cover several features.
6. **Ratchet** (`cargo xtask audit parity-gaps --base origin/trunk-dev`). It reads each `*_GAPS` list at the base and at the head. A new entry fails.

## 2. Acceptance criteria

| AC | Criterion |
|----|-----------|
| AC1 | A test fails while a refusal is not in an allow list with its issue. The refusal sites are `features.rs`, `schedule_activity.rs`, `schedule.rs::check_supported`, `commands.rs` (beyond the Postgres rules), `builder_refusals` and `build_sqlite`. |
| AC2 | The allow list starts with today's refusals, and can only shrink. |
| AC3 | A test boots the SQLite plugin and calls every route of the Postgres router. A `501` or a `405` fails unless the route is in the allow list. |
| AC4 | Each `#[dag]` feature has a conformance scenario on both backends. |
| AC5 | A new Postgres-only option, command or route fails CI. |
| AC6 | Each new history replays with `ReplaySucceeded` on the core `WorkflowReplayer`. |

## 3. Review and follow-ups

Four reviews read the change: guard soundness, test validity, repository rules and docs. This change fixes these findings:

- A cancellable timer await beside an acquire or an external activity, and a side effect after an external activity, are SQLite-only rejections. Each one now has a scenario and a `COMMAND_GAPS` entry.
- A start-to-close bound now fires in `dag_task_times_out`. A fail-fast map now fails in `dag_map_fail_fast_fails`.
- A route probe that times out must be in `STREAM_ROUTES`. A hung handler no longer passes as served.
- `OPTION_GAPS` keys an option by its name, and each key is unique.
- The ratchet finds a list that moved, and it fails a list with a key that is not a string literal.

These findings need a change of their own. Each one can let a gap ship with a green CI:

- A census of the `HarvestBuilder`, `WorkerConfig` and `RetentionConfig` fields, of the request fields of each route, and of nested structs such as `RetryPolicy`.
- A route probe that compares the matched route template. A static Postgres route can reach a SQLite `{id}` handler and answer `400`.
- A ratchet on `SHARED`, `POSTGRES_RULES` and `UNREACHABLE_REJECTIONS`, and a Postgres run of each rejection scenario that proves its class.
- A check that each `Refused` census class matches its refusal predicate.
- One constructor for each `SqliteError::Unsupported`, so the coverage scan sees each refusal. `schedule.rs::check_trigger_policy` is outside every table today.
- A CI build of the SQLite plugin with every plugin feature.
- Expected-event assertions in the DAG scenarios, so a defect on both backends fails.
