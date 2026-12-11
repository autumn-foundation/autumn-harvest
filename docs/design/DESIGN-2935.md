# Design — worker sessions on SQLite (issue #2935)

The guide is [`docs/sqlite-backend.md`](../sqlite-backend.md). The code is
the `session` module of `autumn-harvest-sqlite`.

**No new `WorkflowEvent` variant. No core engine change. No Postgres
migration.** The SQLite schema gets one table and three task columns. A
session history on SQLite has the same events as on Postgres, so the core
`WorkflowReplayer` replays it.

---

## 0. Planning record

### 0.1 Facts found before the plan

- `ctx.create_session` records a `session:{seq}` marker, then runs the
  reserved activity `__harvest_session_acquire`. Its input is the session
  id. Its output is the host worker id. Its `schedule_to_start_override` is
  the acquisition timeout.
- A member activity and `Session::complete` carry `session_id` and
  `session_worker_id`. The release is `__harvest_session_release`. A dropped
  session schedules `__harvest_session_drop_release`, which no body awaits.
  Replay skips the records of a drop release.
- Postgres keeps a `harvest_sessions` row: `ACTIVE`, `BROKEN` or
  `COMPLETED`. A host that dies, a lease that expires (24 h, pushed by each
  member) or a run that ends breaks the session. A member of a broken
  session fails with `ActivityFailed { error_type: "SessionBroken",
  non_retryable: true }`. A drop release of a broken session fails its task
  and records no event.
- Postgres gives each worker `max_concurrent_sessions` slots. A full worker
  defers the acquire and spends no attempt. The default is `0`, so sessions
  are off. The acquire times out with `ActivityTimedOut { ScheduleToStart }`
  when its timeout elapses.
- Postgres drops a drop release from a batch with a local activity, a mutex
  acquire or an external activity. A terminal cycle records no drop release.
- SQLite refuses the three session fields in `apply_schedule_activity`.
  Several SQLite test files use a session as the example of a refused
  feature. So does a scenario of the conformance crate.
- Postgres gives each worker a random UUID by default. A restart is a new
  worker, so the sessions of the old one break.

### 0.2 Brainstorm — how can SQLite run a session?

| # | Idea | Verdict |
|---|------|---------|
| B1 | Register a body for each reserved name, as an ordinary activity. | Rejected. A body gets no connection, so it cannot write the session row in the finalize transaction. |
| B2 | Intercept the reserved names in the drain, as the Postgres worker does. | **Adopted.** The session write and the terminal event commit in one transaction. |
| B3 | Treat the process as the worker and skip the session row. | Rejected. The issue asks for the record, its heartbeat and its release. A reopen must break a session whose host is gone. |
| B4 | A scanner pass in each drive, as the Postgres timeout loop. | Rejected. It adds a statement to every cycle. |
| B5 | Check each session task when the drain claims it. | **Adopted.** The verdict is the same as the Postgres scanner for each member. It costs a read only for a session task. |
| B6 | A slot cap, `set_max_concurrent_sessions`. | **Adopted.** The acquisition timeout means nothing with no cap. |
| B7 | A fixed worker id, so a reopen keeps its sessions. | Rejected as a default. A new process lost its machine-local state, as a restarted Postgres worker did. `set_worker_id` keeps a fixed id when the caller wants it. |
| B8 | One pure kernel decides each session step. Verus proves it. | **Adopted.** The rules are small, and a wrong one runs a member on a lost host. |

### 0.3 Reverse brainstorm — how could the port go wrong?

| # | Failure | Guard |
|---|---------|-------|
| R1 | A member runs after its host is gone. | The claim gate admits a member only on an `ACTIVE` row of this worker with a live lease. Verus proves it. A test reopens under a new id. |
| R2 | An acquire passes the cap. | The kernel grants only below the cap. Verus proves it. A test runs two sessions under a cap of 1. |
| R3 | An acquire succeeds after its timeout. | The deadline check comes before the slot check. A test with a cap of 0 sees `SessionAcquireTimeout`. |
| R4 | A run that ends keeps its session `ACTIVE`, so its slot leaks. | `release_run`, the one terminal choke point, breaks the sessions of the run. |
| R5 | A drop release beside a mutex, local or external activity seals the run. | The drive drops it from that batch, as Postgres does. |
| R6 | A drop release in the last cycle seals the run as an unawaited activity. | The terminal drain skips it, as Postgres does. |
| R7 | A drop release frees the slot while a member can still run. | It waits while the session has a live member task. |
| R8 | A history differs from Postgres. | A conformance scenario compares both backends. Each test replays its history on the core. |
| R9 | A crash between the claim and the session write. | The write and the finalize share one transaction. A reopen returns the task to `PENDING`, and each write is idempotent. |
| R10 | The old refusal tests lose their example. | They wait for a mutex beside a signal, a batch that SQLite still refuses (`AcquireMutex`). A test whose run ends with an unawaited acquire uses an unawaited plain activity. |
| R11 | A long member uses up the lease, or a far drive of one run breaks the session of another. | A completed member pushes the lease. The slot count writes nothing. Two edge tests hold both cases. |

### 0.4 Six hats

- **White (facts).** Section 0.1. The events are those of Postgres. Only
  storage and the drain change.
- **Red (feel).** A pinned member that runs on a new process is the worst
  outcome. It must fail loudly, as on Postgres.
- **Black (risk).** Each claim of a session task adds a read. Ordinary tasks
  pay nothing. Each terminal write adds one `UPDATE` and one `DELETE`, each
  served by an index on `exec_id`. The migration adds nullable columns only, so an old file
  opens.
- **Yellow (value).** A session workflow written for Postgres now runs on an
  embedded file. The composition tests stop depending on a gap.
- **Green (options).** The kernel can serve the Postgres worker later. This
  issue does not change Postgres.
- **Blue (process).** Red tests first, then the kernel and the store, then
  the drain, then the docs. Each new history replays on the core.

## 1. Decision

### 1.1 Storage

`harvest_sessions` holds one row for each session: `session_id`, `exec_id`,
`host_worker_id`, `queue`, `state`, `created_at`, `expires_at`,
`broken_at`, `broken_reason` and `completed_at`. The times are epoch
milliseconds. `harvest_tasks` gets `session_id`, `session_worker_id` and
`schedule_to_start_at`. Each is nullable.

### 1.2 Worker identity and capacity

- `SqliteRuntime::worker_id` is a random UUID for each runtime, as on
  Postgres. `set_worker_id` replaces it.
- `set_max_concurrent_sessions(n)` caps the `ACTIVE` sessions of this worker.
  The default has no cap, because the feature is new on this backend. `0`
  turns sessions off, as on Postgres. `HarvestPlugin` passes
  `WorkerConfig::max_concurrent_sessions` through, so a plugin app behaves
  as on Postgres.

### 1.3 The session steps

`session::acquire_step` and `session::member_step` are pure. Verus proves
them in `formal/verus/src/session_steps.rs`.

| Task | Step |
|------|------|
| Acquire | Past its deadline: `ActivityTimedOut { ScheduleToStart }`. A row of this worker that is `ACTIVE`: complete with this worker id. Any other row: `SessionBroken`. No row and a free slot: insert `ACTIVE`, complete with this worker id. No row and no slot: defer, and spend no attempt. |
| Member | Admit only an `ACTIVE` row of this worker with a live lease, pinned to this worker. Push the lease at the claim and again at completion. Otherwise break the row and fail the member with `SessionBroken`, at the attempt that Postgres records. |
| Release | Gate as a member, with no lease push. Then mark the row `COMPLETED` and complete with `null`. |
| Drop release | As a release. A live member task defers it. A failed gate fails the task with no event. |

A run that ends breaks each `ACTIVE` session of the run, and removes its
pending drop releases. The slot count reads only `ACTIVE` rows with a live
lease, and writes nothing. So a drive of one run at a far time cannot break
the session of another run. A cancel seal fails a pending acquire or
release with `CancelSealed`, and records nothing for a drop release.

### 1.4 Commands

`apply_schedule_activity` stores the three fields. A reserved task gets one
attempt and no default from a spec. A batch with a local activity, a mutex
acquire or an external activity skips its drop releases, and the batch
shape checks ignore them. The terminal drain skips a drop release.

## 2. Acceptance criteria

| AC | Evidence |
|----|----------|
| A session workflow runs on SQLite, and its history replays on the core. | `tests/integration/worker_sessions.rs` |
| The conformance crate has a session scenario on both backends. | `worker_session` in `crates/autumn-harvest-conformance/tests/conformance/corpus.rs` |
| `composition.rs` uses another refused feature, or none. | `child_unsupported` waits for a mutex beside a signal (`AcquireMutex`). |
| The refusal leaves `docs/sqlite-backend.md`, `docs/sqlite-plugin.md` and the crate docs. | The docs diff. `docs/sqlite-plugin.md` never listed it. `docs/rnd/sqlite-feasibility.md` drops it too. |
