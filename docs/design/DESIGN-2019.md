# DESIGN-2019: SQLite backend parity with Postgres

Epic #2019 makes each Postgres feature run on the SQLite backend. Sixteen
sub-issues are closed. This record plans the open ones, and records the
planning method that the work used.

## Facts

- Four gap lists record each missing feature. They only shrink.
  `cargo xtask audit parity-gaps` fails a change that adds an entry.
  - `RUNTIME_GAPS` in `crates/autumn-harvest-sqlite/src/runtime/parity.rs`.
  - `COMMAND_GAPS` in `crates/autumn-harvest-conformance/tests/conformance/coverage.rs`.
  - `OPTION_GAPS` in `crates/autumn-harvest-plugin/src/sqlite/parity.rs`.
  - `ROUTE_GAPS` in `crates/autumn-harvest-plugin/tests/sqlite_plugin/route_parity.rs`.
- A SQLite refusal names its feature and seals the run `FAILED` with
  `UnsupportedFeature`. A refusal is never silent.
- The conformance suite runs one corpus on both backends and compares the
  normalized histories. Each new history must replay with `ReplaySucceeded`
  on the core `WorkflowReplayer`.
- Each sub-issue goes red, then green, then refactor. A test fails first.

## Open sub-issues

| Issue | Scope | Estimate |
|---|---|---|
| #2943 | `continue_as_new` to another workflow type | 400 lines |
| #2944 | The batch shapes that Postgres accepts | 600 lines |
| #2938 | Pause and resume of a run, an activity type and a queue | 2,700 lines |
| #2939 | Reset, fork, rerun and batch operations | 4,500 lines |
| #2940 | The schedule fields and the schedule routes | 5,500 lines |
| #2941 | The other management routes | shipped |
| #2945 | Payload store, codec envelope, erasure and key rotation | open |
| #2946 | SLA scanner and observability options | open |
| #2947 | Tenants, audit rows and agent options | open |
| #2948 | Queues and several workers on one database | needs an ADR first |
| #2949 | Sharding and the Vantage write pages | open |

## Brainstorming

The goal is the smallest change that removes a refusal with exact parity.

- Reuse the core code that is not behind the `db` feature. The replay
  matcher, the batch extractor and the policy structs are shared.
- Mirror each Postgres check in the Postgres order. Then one error text
  serves both backends, and a conformance scenario compares them.
- Turn each rejection scenario into a parity scenario. The gap entry then
  goes, and the guard proves that the gap does not come back.
- Fix a Postgres defect in the engine when the conformance suite finds one.
  Parity with a defect is not parity.
- Start with the small, isolated issues. They teach the code paths that the
  large issues share.

## Reverse brainstorming

The question is: how can this work make SQLite worse? Each answer gives a
guard.

| How to fail | Guard |
|---|---|
| Accept a shape that replays differently | Each new history replays with `ReplaySucceeded`. The conformance suite compares it with Postgres. |
| Copy a Postgres defect into SQLite | Run each new scenario on Postgres. A defect gets an engine fix and a regression scenario. |
| Fire a timer before a mutex grant | A run that waits for a key fires no timer. A test holds the timer until the grant. |
| Drop an abandoned dispatch silently | A failing cycle records the dispatch as abandoned, as Postgres does. A test pins the four events. |
| Lose a cross-type successor in a read | The run chain test follows a successor of another type. |
| Add a gap entry to pass a guard | `parity-gaps` fails a change that adds one. |
| Leave a doc that still claims a refusal | The docs guards and a grep for each issue number run before each commit. |
| Fill the disk with build output | Build with `CARGO_INCREMENTAL=0`. Remove the incremental cache when the disk fills. |

## Six thinking hats

- **White (facts).** The gap lists, the refusal sites and the Postgres
  reference code are the inputs. A reader per issue maps them first.
- **Red (intuition).** The large issues (#2939, #2940) touch the schedule
  engine and the history copy. They carry the most risk.
- **Black (risks).** A pause adds a new live state. Every check of
  `RUNNING` that means "live" must then accept `PAUSED`. A missed check
  loses signals or frees a workflow id. A reset copies history, so the
  append-only guard must stay intact.
- **Yellow (benefits).** Each closed gap removes a refusal from the docs.
  An embedder can then move from SQLite to Postgres with no code change.
- **Green (options).** A SQLite run has no queue. So a queue pause holds the
  activity tasks of the queue until #2948 adds queues.
- **Blue (process).** Do one sub-issue at a time, with one commit set each.
  Run the full suites and the audits before each push. Review the whole
  change from several angles at the end, then list each acceptance
  criterion with its evidence.

## Decision

Work in this order: #2943, #2944, #2938, #2939, #2940, then #2941 and
#2945 to #2949 as far as time allows. #2948 needs an ADR before code.

## Engine defects found

The conformance suite found these Postgres defects while #2944 ran. Each
one has an engine fix and a parity scenario.

- The external matcher stopped at a side effect, a marker or a timer event
  after an external activity. Replay wedged in a hot wake loop. The matcher
  now reads past them (`replay/external.rs`).
- A batch with two local activities ran the last one. The first call then
  read the result of the second. The worker now runs the first one
  (`worker/extract.rs`).
- An external activity park dropped the deadline of an awaited timer. The
  timer never woke the run. The park now keeps it
  (`worker/suspension.rs`, `park_until`).
