## Phase — worker sessions run on the SQLite backend (issue #2935)

`ctx.create_session(..)` failed on SQLite: the runtime refused the session fields of `ScheduleActivity` and sealed the run `FAILED` with `UnsupportedFeature`. It now runs, with the same events as Postgres, so a session history replays on the core `WorkflowReplayer`.

- **Engine.** A new `harvest_sessions` table holds each session, and `harvest_tasks` gains `session_id`, `session_worker_id` and `schedule_to_start_at` (nullable, added on open). The drain runs the reserved acquire, release and drop release in the transaction of their terminal event. It checks each member when it claims it: a member runs only on an `ACTIVE` session of this worker with a live lease, and pushes the lease. A lost host, an expired lease or an ended run breaks the session with the Postgres reason, and its member fails with `SessionBroken`. A full slot cap defers an acquire with no attempt. A deadline past the acquisition timeout records `ActivityTimedOut { ScheduleToStart }`. A drop release leaves a dedicated batch and the last cycle, as on Postgres.
- **API.** `SqliteRuntime::worker_id`, `set_worker_id`, `max_concurrent_sessions`, `set_max_concurrent_sessions` and `session`, and the `SessionRecord` and `SessionState` types. Each open draws a random worker id, as a Postgres worker does. The default has no cap. `0` turns sessions off.
- **Core.** The reserved session activity names and `is_reserved_session_activity_name` are public under `autumn_harvest::context`.
- **Plugin.** The SQLite driver passes `WorkerConfig::max_concurrent_sessions` to the runtime, so a plugin app keeps the Postgres default (off).
- **Proof.** `formal/verus/src/session_steps.rs` proves the acquire and member steps.
- **Docs.** `docs/sqlite-backend.md` gains §9c and drops the gap. The crate README and docs drop it too.

No new `WorkflowEvent` variant and no Postgres migration.

Tests: `crates/autumn-harvest-sqlite/tests/integration/worker_sessions.rs` (pinning, worker ids, timeout, slot cap, reopen with a new and a fixed id, lease expiry, run end, drop releases, every history replayed on the core). The conformance scenario `worker_session` compares Postgres and SQLite. The tests that used a session as a refused feature now use a mutex acquire beside a signal.
