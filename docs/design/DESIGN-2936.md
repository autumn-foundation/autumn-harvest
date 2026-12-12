# DESIGN-2936: Workflow admission options on SQLite

## Gap

`register_workflow` on SQLite panics for a `#[workflow]` that declares
`concurrency`, `debounce`, `batch`, `throttle`, `quota` or a raised
`max_input_bytes`. Postgres honors each one. The gap closes when each option
has a SQLite test that mirrors its Postgres test, and
`unsupported_workflow_feature` no longer exists.

## Facts

- One writer serialises every start. So each gate is a read and a write in
  the start transaction. No advisory lock is necessary.
- The pure helpers compile without the `db` feature: the key resolvers,
  `debounce::compute_fire_deadline`, `event_batch::batch_fire_at`,
  `throttle::bucket_key`, `throttle::compute_expiry`, `quota::check_quota`,
  `quota::quota_key_over_cap`, `concurrency::supersede_count` and
  `llm_budget::check_llm_budget`.
- The token-bucket math is SQL in the `db`-only `queue` module. This backend
  computes it in Rust.
- On Postgres, the `defer` limit of `concurrency` counts workflow tasks that
  a worker runs now. A parked task does not count. One writer runs one
  decision cycle at a time, so a limit of one or more holds by construction.
- The typed Postgres client refuses a start that a debounce, throttle or
  batch policy can defer (`WorkflowInfo::reject_if_admission_may_defer`).
  Only the HTTP start route admits such a start.
- `QuotaPolicy` also holds the LLM budget caps. Without the `db` feature,
  `ActivityContext::check_llm_budget` checks nothing.

## Brainstorming

1. Port each Postgres table to a SQLite table, and port each scanner to the
   drive pass.
2. Add one admission method that returns a typed outcome. Keep the plain
   start methods, and refuse a start that a policy can defer, as the typed
   Postgres client does.
3. Store the concurrency key and the quota key on the run row. A
   continue-as-new and a retry copy them, as they copy the memo.
4. Give the LLM budget check a snapshot hook in the core, so a backend with
   no `db` feature can give it the spend.
5. Fire due admissions in `poll_once` and `run_until_idle`, beside the
   schedules. Add their deadlines to `next_wake_at`, so the plugin driver
   wakes for them.
6. Route the plugin start through the admission method, so `POST
   /workflows/{name}/start` answers `202` for a deferred start.

## Reverse brainstorming: how to make this fail

| Way to fail | Guard |
|---|---|
| A deferred start is lost on a crash. | Each pending row commits in the admission transaction. A fire deletes the row in the start transaction. |
| A start fires twice. | A fire starts the run and deletes the row in one transaction. |
| The plugin driver never wakes for a due row. | `next_wake_at` reads each pending table. |
| A quota rejection leaves a run row. | The check runs after the insert, in the same transaction. An error drops the transaction. |
| A latest-wins start cancels a run of another type. | The supersede query filters on the workflow name. |
| An attach supersedes a live run. | Only a created run supersedes. |
| A retry supersedes the newer run. | A retry and a continue-as-new copy the key and never supersede. |
| A child over its quota fails the parent. | The parent waits for a backoff and tries again, as on Postgres. |
| A raised input cap applies at start but not in the workflow context. | The cycle passes the resolved cap to `run_workflow`. |
| An LLM cap is dropped in silence. | The activity context gets a spend snapshot at claim. |
| A history replays differently. | No new event variant. Each new history replays with `ReplaySucceeded`. |
| A run keeps firing forever in `run_until_idle`. | Only the first pass fires due admissions, as for schedules. |

## Six thinking hats

- **White (facts).** Postgres semantics are in the Facts section and in the
  Postgres tests: `debounce_tests.rs`, `event_batch_tests.rs`,
  `throttle_tests.rs`, `quota_enforcement_tests.rs`,
  `concurrency_supersede_tests.rs` and `payload_cap_tests.rs`.
- **Red (feelings).** Six features in one change is a large diff. Each
  feature gets its own module and its own test file, so a review can read
  one at a time.
- **Black (risks).** The history-bytes stock reads `length(event_json)`.
  Postgres reads `pg_column_size`, the stored size. The numbers differ, but
  each grows with the history. This backend keeps no dead letters (issue
  #2949), so that stock is zero.
- **Yellow (benefits).** An app moves between the backends with no change
  to its `#[workflow]` attributes. The refusal list shrinks by six entries.
- **Green (ideas).** One `admission` module holds the gates. The fire pass
  is one function that the drive pass calls.
- **Blue (process).** Red: a failing test per feature that mirrors its
  Postgres test. Green: the smallest code that passes. Refactor: split the
  modules, run clippy and the audits. Then a review from several angles.

## Decision

- `SqliteRuntime::admit_start` returns `Admission`: `Started`, `Debounced`,
  `Batched` or `Throttled`. A plain start of a workflow whose debounce,
  batch or throttle key resolves returns `SqliteError::DeferrableStart`.
- New tables: `harvest_debounce`, `harvest_event_batches`,
  `harvest_start_throttle` and `harvest_start_throttle_buckets`.
- New run columns: `concurrency_key` and `quota_key`.
- `QuotaExceeded` is a new error. The plugin answers `429`.
- `max_input_bytes` raises the input cap at each start, a child start and in
  the workflow context. The rule is the Postgres one: `max(declared,
  global)`.
- The core adds `ActivityContext::with_llm_budget`. The SQLite
  drive reads the spend from its ledger at claim.

## Acceptance criteria

1. Each option has a SQLite test that mirrors its Postgres test.
2. `unsupported_workflow_feature` no longer exists.
3. Each new history replays with `ReplaySucceeded` on `WorkflowReplayer`.
4. `docs/sqlite-backend.md`, `docs/sqlite-plugin.md` and the crate docs no
   longer list the refusal.

## The admin routes

The route parity guard came after the first plan. It lists eight Postgres
routes of the admission options as gaps of this issue. Each one is a view or
an override of an option, so this change ports them too.

- The views read `SqliteReader`, never the driver. Each count uses the
  filter of its admission check, so a view shows what the check sees.
- A throttle override is three nullable columns on the bucket. The balance,
  the fire scan and the wake read take the rate and the burst in effect, as
  the Postgres `effective_available_tokens_expr` does.
- The end of an override is a wake time for a bucket with a held start.
  Without it, a held start waits on the override rate after the override
  ends.
- This backend stores no run default override, so `GET /admin/quotas`
  reports `override_source: "none"`.
