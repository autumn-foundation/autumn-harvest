//! Hand-written `SQLite` DDL for the embedded backend, plus the additive
//! [`migrate`] step that brings a pre-existing database file up to the current
//! shape.
//!
//! Deliberately **not** the Postgres migration DDL. The dialect differs: TEXT for
//! UUIDs/JSON, INTEGER for sequence numbers and epoch timestamps. This backend
//! persists only what a single-writer, embedded runtime needs. The DDL
//! is applied idempotently (`CREATE TABLE IF NOT EXISTS`) on every
//! [`SqliteRuntime::open`](crate::SqliteRuntime::open), so re-opening an existing
//! file is safe.
//!
//! Tables:
//! - `harvest_executions` — one row per workflow run (input + terminal state).
//! - `harvest_events` — the append-only
//!   [`WorkflowEvent`](autumn_harvest::WorkflowEvent) log, keyed `(exec_id, seq)`;
//!   `event_json` is `serde_json::to_string(&WorkflowEvent)`. This is the
//!   *canonical, replayable* history. Each event's JSON encoding is byte-identical
//!   to the Postgres backend's: the shared adjacently-tagged `serde` form. So a
//!   history produced here replays unchanged on the core `WorkflowReplayer`, and in
//!   principle on a Postgres hub.
//! - `harvest_tasks` — the activity task queue (the `FOR UPDATE SKIP LOCKED`
//!   analog; single writer — see [`queue`](crate::queue)).
//! - `harvest_timers` — durable timers with an absolute epoch `fire_at` and a
//!   monotonic `arm_seq`. `arm_seq` breaks ties when several timers share one
//!   `fire_at`, as in `tokio::join!(ctx.timer("a", 1), ctx.timer("b", 1))`. Due
//!   timers fire in `(fire_at, arm_seq)` order. So the `TimerFired` events land in
//!   the order of the `TimerStarted` events. The core
//!   `HistoryMatcher::match_timer` scans for its own `TimerFired`. It STOPS at an
//!   unconsumed sibling `TimerFired`, so a reversed fire order would wedge replay
//!   (issue #1069).
//! - `harvest_signals` — staged inbound signals. The next drive appends each one
//!   to history (issue #2020). Each row records the epoch-millisecond the signal
//!   arrived (`received_at`, issue #1069 P2). Millisecond precision keeps an
//!   on-time signal from losing a deadline race near a second boundary. The
//!   ingest compares `received_at` with the `fire_at` of a deadline timer. So a
//!   signal delivered after an expired `wait_for_signal_timeout` deadline cannot
//!   win the race (issue #476). This mirrors the Postgres `merge_wake_events`
//!   order of `received_at` and `fires_at`. An optional `idempotency_key` is
//!   unique per execution (issue #2028). A seal keeps a keyed row, so the key
//!   still dedupes a retry.
//! - `harvest_external_tasks` — the handoffs of external (task-token)
//!   activities. One row per token. See [`external_task`](crate::external_task).
//! - `harvest_sessions` — the worker sessions. One row per session, with its
//!   host and its lease. See [`session`](crate::session).
//! - `harvest_activity_attempts` — a per-attempt audit log. **Retryable** activity
//!   failures live here, not in `harvest_events`, mirroring the Postgres engine's
//!   `requeue_for_retry` (which stores the attempt error on the task-queue row,
//!   not `harvest_events`). The replayable log gets one `ActivityStarted` per
//!   attempt and the terminal outcome, as on Postgres.
//! - `harvest_mutex_locks`, `harvest_mutex_waiters` and `harvest_mutex_seq` —
//!   the workflow mutex (issue #2029). A lock row holds a key. The waiter rows
//!   form a FIFO queue per key. The counter mints each fencing `lock_seq`.
//! - `harvest_schedules` — cron and interval schedules (issue #2031). One row
//!   per workflow name, as on Postgres.
//! - `harvest_schedule_overrides` — operator overrides of those schedules
//!   (issue #2390). One row per workflow name. An override wins over the code
//!   value and survives a reopen, as on Postgres.
//! - `harvest_schedule_handoffs` and `harvest_schedule_handoff_takes` — the
//!   code schedules that left the control file in slot mode, and the moves
//!   that a slot file took. See `schedule_handoff`.
//! - `harvest_entity_state` — the newest state snapshot of each entity key
//!   (issue #2259), as on Postgres. A trigger writes it. See
//!   [`entity_state`](crate::entity_state).
//! - `harvest_external_outbox_pending` — each external signal, cancel or
//!   await request with no outcome yet (issue #2724), as on Postgres. Two
//!   triggers write it. The open installs it with the other projections.
//! - `harvest_llm_ledger` — the agent cost ledger (issue #2275). One row per
//!   LLM call of a completed activity attempt, keyed `(exec_id, event_seq,
//!   call_index)`. See [`llm_ledger`](crate::llm_ledger).
//! - `harvest_debounce`, `harvest_event_batches`, `harvest_start_throttle`
//!   and `harvest_start_throttle_buckets` — the deferred starts of the
//!   admission options. See [`admission`](crate::runtime::admission).
//! - `harvest_rate_limit_buckets` — the token buckets of the activity rate
//!   limits. See [`dispatch`](crate::dispatch).
//! - `harvest_activity_pauses` and `harvest_queue_pauses` — the operator holds
//!   on an activity type and on a queue. One row per held name, as on
//!   Postgres. See [`dispatch_pause`](crate::dispatch_pause).
//! - `harvest_fairness_weights` — the fairness weight overrides of the
//!   operator, as on Postgres. See [`fairness`](crate::fairness).
//! - `harvest_build_policies`, `harvest_build_compat` and
//!   `harvest_ramp_retired_ids` — the build routing state, as on Postgres.
//!   See [`build_routing`](crate::build_routing).
//! - `harvest_batch_jobs` — the batch operations. One row per job, with its
//!   progress, as on Postgres. See [`batch`](crate::batch).
//! - `harvest_write_ledger`, `harvest_write_ledger_keys`,
//!   `harvest_write_ledger_cursor` and `harvest_write_ledger_file` — the
//!   opt-in write ledger of agent writes
//!   (issue #3072), as on Postgres. A row holds codes, ids, times and keyed
//!   digests only. Guards refuse each `UPDATE` but the one stamp of the
//!   claim. See [`write_ledger`](crate::write_ledger).
//!
//! Two triggers keep `harvest_events` append-only (issue #2031). One refuses
//! each `UPDATE` that a sanctioned writer does not make. The other refuses an
//! `INSERT` over a stored `(exec_id, seq)`. See [`APPEND_ONLY_GUARD`].

/// The DDL of the durable codec key state.
///
/// [`SCHEMA`] holds it. A codec key operation runs it again on its own
/// connection, so a file that an older runtime wrote gets the table. A macro
/// keeps one copy, because `concat!` takes only literals.
macro_rules! codec_key_state_ddl {
    () => {
        r"
-- The durable state of each codec key, as on Postgres. A key row is
-- `active`, `retiring` or `retired`. At most one row is `active`. An
-- activation and a retirement write it, and each driver tick reads the
-- active key from it. The times hold epoch microseconds. The table is new,
-- so `CREATE TABLE IF NOT EXISTS` adds it to an older file.
CREATE TABLE IF NOT EXISTS harvest_codec_key_state (
    key_id         TEXT    PRIMARY KEY,
    state          TEXT    NOT NULL CHECK (state IN ('active', 'retiring', 'retired')),
    activated_at   INTEGER,
    retiring_since INTEGER,
    retired_at     INTEGER,
    updated_at     INTEGER NOT NULL
);
-- At most one active key. Each active row has the same indexed value, so a
-- second one collides with the first.
CREATE UNIQUE INDEX IF NOT EXISTS idx_harvest_codec_key_state_one_active
    ON harvest_codec_key_state (state) WHERE state = 'active';
"
    };
}

/// The DDL of the durable codec key state, for a connection that opens a
/// file outside a runtime.
pub const CODEC_KEY_STATE_DDL: &str = codec_key_state_ddl!();

/// The DDL of the run-default and activity-default override tables.
///
/// `SCHEMA` holds it, and so does a fleet control database: with
/// ownership on, every host reads one set of overrides there. A macro keeps
/// one copy, because `concat!` takes only literals.
macro_rules! run_default_overrides_ddl {
    () => {
        r"
-- The run-default overrides that an operator stored, as on Postgres. The
-- control file holds them. A row overrides the code defaults of one workflow
-- type, and a NULL column inherits the code value. Each CHECK keeps the
-- Postgres bound, so the table refuses a value that the engine cannot read.
-- One such row would fail the load of every override. A value must also be
-- an integer, as the Postgres column types require. The `_us` columns hold
-- epoch microseconds. The table is new, so `CREATE TABLE IF NOT EXISTS`
-- adds it to an older file. An older file holds no row, so the code decides.
CREATE TABLE IF NOT EXISTS harvest_run_default_overrides (
    workflow_name                TEXT    PRIMARY KEY,
    sla_secs                     INTEGER CHECK (sla_secs IS NULL
        OR (typeof(sla_secs) = 'integer' AND sla_secs > 0)),
    execution_timeout_secs       INTEGER CHECK (execution_timeout_secs IS NULL
        OR (typeof(execution_timeout_secs) = 'integer' AND execution_timeout_secs > 0)),
    chain_execution_timeout_secs INTEGER CHECK (chain_execution_timeout_secs IS NULL
        OR (typeof(chain_execution_timeout_secs) = 'integer'
            AND chain_execution_timeout_secs > 0)),
    concurrency_limit            INTEGER CHECK (concurrency_limit IS NULL
        OR (typeof(concurrency_limit) = 'integer'
            AND concurrency_limit BETWEEN 1 AND 2147483647)),
    quota_max_active_executions  INTEGER CHECK (quota_max_active_executions IS NULL
        OR (typeof(quota_max_active_executions) = 'integer'
            AND quota_max_active_executions BETWEEN 1 AND 4294967295)),
    quota_max_history_bytes      INTEGER CHECK (quota_max_history_bytes IS NULL
        OR (typeof(quota_max_history_bytes) = 'integer' AND quota_max_history_bytes > 0)),
    quota_max_dead_letters       INTEGER CHECK (quota_max_dead_letters IS NULL
        OR (typeof(quota_max_dead_letters) = 'integer'
            AND quota_max_dead_letters BETWEEN 1 AND 4294967295)),
    retry_max_attempts           INTEGER CHECK (retry_max_attempts IS NULL
        OR (typeof(retry_max_attempts) = 'integer'
            AND retry_max_attempts BETWEEN 1 AND 2147483647)),
    retry_initial_interval_ms    INTEGER CHECK (retry_initial_interval_ms IS NULL
        OR (typeof(retry_initial_interval_ms) = 'integer'
            AND retry_initial_interval_ms BETWEEN 1 AND 31536000000)),
    retry_max_interval_ms        INTEGER CHECK (retry_max_interval_ms IS NULL
        OR (typeof(retry_max_interval_ms) = 'integer'
            AND retry_max_interval_ms BETWEEN 1 AND 31536000000)),
    reason                       TEXT,
    updated_by                   TEXT    NOT NULL,
    created_at_us                INTEGER NOT NULL,
    updated_at_us                INTEGER NOT NULL,
    CHECK (retry_max_interval_ms >= retry_initial_interval_ms),
    CHECK (
        sla_secs IS NOT NULL
        OR execution_timeout_secs IS NOT NULL
        OR chain_execution_timeout_secs IS NOT NULL
        OR concurrency_limit IS NOT NULL
        OR quota_max_active_executions IS NOT NULL
        OR quota_max_history_bytes IS NOT NULL
        OR quota_max_dead_letters IS NOT NULL
        OR retry_max_attempts IS NOT NULL
        OR retry_initial_interval_ms IS NOT NULL
        OR retry_max_interval_ms IS NOT NULL
    )
);

-- The activity default overrides that an operator stored, as on Postgres.
-- The control file holds them. A row overrides the code defaults of one
-- activity, and a NULL column inherits the code value. Each CHECK keeps the
-- Postgres bound, so the table refuses a value that the engine cannot read.
-- A timeout stops at 100 years and a retry delay at 365 days. A count fits
-- the Postgres `INTEGER` column. A value must also be an integer, as the
-- Postgres column types require. The `_us` columns hold epoch
-- microseconds. The table is new, so `CREATE TABLE IF NOT EXISTS` adds it
-- to an older file. An older file holds no row, so the code decides.
CREATE TABLE IF NOT EXISTS harvest_activity_default_overrides (
    activity_name             TEXT    PRIMARY KEY,
    retry_max_attempts        INTEGER CHECK (retry_max_attempts IS NULL
        OR (typeof(retry_max_attempts) = 'integer'
            AND retry_max_attempts BETWEEN 1 AND 2147483647)),
    retry_initial_interval_ms INTEGER CHECK (retry_initial_interval_ms IS NULL
        OR (typeof(retry_initial_interval_ms) = 'integer'
            AND retry_initial_interval_ms BETWEEN 1 AND 31536000000)),
    retry_max_interval_ms     INTEGER CHECK (retry_max_interval_ms IS NULL
        OR (typeof(retry_max_interval_ms) = 'integer'
            AND retry_max_interval_ms BETWEEN 1 AND 31536000000)),
    start_to_close_ms         INTEGER CHECK (start_to_close_ms IS NULL
        OR (typeof(start_to_close_ms) = 'integer'
            AND start_to_close_ms BETWEEN 1 AND 3153600000000)),
    heartbeat_timeout_ms      INTEGER CHECK (heartbeat_timeout_ms IS NULL
        OR (typeof(heartbeat_timeout_ms) = 'integer'
            AND heartbeat_timeout_ms BETWEEN 1 AND 3153600000000)),
    schedule_to_start_ms      INTEGER CHECK (schedule_to_start_ms IS NULL
        OR (typeof(schedule_to_start_ms) = 'integer'
            AND schedule_to_start_ms BETWEEN 1 AND 3153600000000)),
    schedule_to_close_ms      INTEGER CHECK (schedule_to_close_ms IS NULL
        OR (typeof(schedule_to_close_ms) = 'integer'
            AND schedule_to_close_ms BETWEEN 1 AND 3153600000000)),
    max_concurrent            INTEGER CHECK (max_concurrent IS NULL
        OR (typeof(max_concurrent) = 'integer'
            AND max_concurrent BETWEEN 1 AND 2147483647)),
    reason                    TEXT,
    updated_by                TEXT    NOT NULL,
    created_at_us             INTEGER NOT NULL,
    updated_at_us             INTEGER NOT NULL,
    CHECK (retry_max_interval_ms >= retry_initial_interval_ms),
    CHECK (
        retry_max_attempts IS NOT NULL
        OR retry_initial_interval_ms IS NOT NULL
        OR retry_max_interval_ms IS NOT NULL
        OR start_to_close_ms IS NOT NULL
        OR heartbeat_timeout_ms IS NOT NULL
        OR schedule_to_start_ms IS NOT NULL
        OR schedule_to_close_ms IS NOT NULL
        OR max_concurrent IS NOT NULL
    )
);

"
    };
}

/// The DDL of the override tables, for a database outside a runtime, such
/// as the control database of a fleet with many hosts.
pub const RUN_DEFAULT_OVERRIDES_DDL: &str = run_default_overrides_ddl!();

/// The DDL of the agent cost ledger (issue #2275).
///
/// [`SCHEMA`] holds it, and [`migrate`] runs it again to rebuild an older
/// table. A macro keeps one copy, because `concat!` takes only literals.
macro_rules! llm_ledger_ddl {
    () => {
        r"
-- The agent cost ledger (issue #2275), as on Postgres (issue #1996). One row
-- per LLM call of a completed activity attempt. The runtime writes the rows in
-- the transaction that appends the completion event. `event_seq` is the
-- `seq` of that event, as `event_id` is on Postgres. A crash before the
-- commit writes no row, so a re-run counts each call once. The table is new,
-- so `CREATE TABLE IF NOT EXISTS` adds it to an older file. An older file
-- with a narrower model check gets a rebuild in `migrate`.
CREATE TABLE IF NOT EXISTS harvest_llm_ledger (
    exec_id         TEXT    NOT NULL,
    event_seq       INTEGER NOT NULL,
    call_index      INTEGER NOT NULL,
    activity_name   TEXT    NOT NULL,
    model           TEXT    NOT NULL,
    input_tokens    INTEGER NOT NULL,
    output_tokens   INTEGER NOT NULL,
    cost_usd_micros INTEGER,               -- millionths of a US dollar. NULL =
                                           -- unpriced.
    latency_ms      INTEGER NOT NULL,
    recorded_at     INTEGER NOT NULL,      -- the epoch millisecond of the
                                           -- completion
    PRIMARY KEY (exec_id, event_seq, call_index),
    -- The bounds match the Postgres table and `llm_ledger.rs` in the core.
    CHECK (
        call_index BETWEEN 0 AND 255
        AND input_tokens BETWEEN 0 AND 1000000000000
        AND output_tokens BETWEEN 0 AND 1000000000000
        AND (cost_usd_micros IS NULL OR cost_usd_micros BETWEEN 0 AND 1000000000000000)
        AND latency_ms BETWEEN 0 AND 10000000000
    ),
    -- A model id is a token: no space, no control character, no NUL.
    CHECK (
        length(CAST(model AS BLOB)) BETWEEN 1 AND 200
        AND model NOT GLOB '*[^A-Za-z0-9._:/@+~-]*'
    )
);

-- A usage report reads the ledger in a window of `recorded_at`.
CREATE INDEX IF NOT EXISTS idx_harvest_llm_ledger_recorded_at
    ON harvest_llm_ledger (recorded_at);
"
    };
}

/// The DDL of the write ledger (issue #3072), as on Postgres.
///
/// [`SCHEMA`] holds it, so each open adds the tables and their guards to an
/// older file. A macro keeps the ledger DDL in one block, because `concat!`
/// takes only literals.
macro_rules! write_ledger_ddl {
    () => {
        r"
-- The write ledger of agent writes (issue #3072, epic #2972 phase 5). The
-- Postgres migration `20261214173135_harvest_write_ledger` holds the same
-- tables. `write_ledger/row.rs` in the core crate maps an entry to these
-- columns, so both backends store one shape.
--
-- A row holds codes, ids, times and keyed 32-byte digests only. A code is 1
-- to 64 bytes of `a-z`, `0-9`, `_`, `.`, `:` and `-`. An id is 1 to 128
-- bytes of ASCII letters, digits, `_`, `.`, `:`, `/` and `-`. A list column
-- holds at most 16 tags or codes, with one space between two of them. A tag
-- is `kind` or `kind=code`. GLOB cannot check the length of each tag, so
-- the decode in the core crate checks it on each read.
--
-- `flags` packs four booleans: 1 retriable, 2 confined, 4 reconcilable and
-- 8 truncated. `occurred_at_us` is the epoch microsecond, the precision of
-- the Postgres `timestamptz`.
CREATE TABLE IF NOT EXISTS harvest_write_ledger (
    exec_id         TEXT    NOT NULL,
    activity_id     TEXT    NOT NULL,
    attempt         INTEGER NOT NULL,
    entry_index     INTEGER NOT NULL,
    step            TEXT    NOT NULL,
    activity_type   TEXT    NOT NULL,
    occurred_at_us  INTEGER NOT NULL,
    call_exec_id    TEXT,
    call_step       INTEGER,
    call_id         TEXT,
    tool            TEXT,
    outcome         TEXT,
    unknown_cause   TEXT,
    unknown_attempt INTEGER,
    class_scope     TEXT,
    class_code      TEXT,
    class_declared  TEXT,
    class_basis     TEXT,
    flags           INTEGER NOT NULL,
    residue         TEXT    NOT NULL,
    irreversible    TEXT    NOT NULL,
    violations      TEXT    NOT NULL,
    waiver          TEXT,
    compensation    TEXT,
    input_digest    BLOB,
    output_digest   BLOB,
    -- The stamp of the claim (issue #3074). All three stay NULL until the
    -- claim stamps the row once.
    export_seq      INTEGER,
    chain_prev      BLOB,
    chain_hash      BLOB,
    PRIMARY KEY (exec_id, activity_id, attempt, entry_index),
    CHECK (
        length(exec_id) = 36 AND length(activity_id) = 36
        AND (call_exec_id IS NULL OR length(call_exec_id) = 36)
        AND attempt BETWEEN 0 AND 4294967295
        AND entry_index BETWEEN 0 AND 63
        AND (call_step IS NULL OR call_step BETWEEN 0 AND 4294967295)
        AND (unknown_attempt IS NULL OR unknown_attempt BETWEEN 0 AND 4294967295)
        AND flags BETWEEN 0 AND 15
        AND typeof(occurred_at_us) = 'integer'
    ),
    CHECK (step IN ('call', 'compensation', 'timeout', 'cancel')),
    CHECK (
        (length(activity_type) BETWEEN 1 AND 64 AND activity_type NOT GLOB '*[^a-z0-9_.:-]*')
        AND (outcome IS NULL OR (length(outcome) BETWEEN 1 AND 64 AND outcome NOT GLOB '*[^a-z0-9_.:-]*'))
        AND (unknown_cause IS NULL OR (length(unknown_cause) BETWEEN 1 AND 64 AND unknown_cause NOT GLOB '*[^a-z0-9_.:-]*'))
        AND (class_scope IS NULL OR (length(class_scope) BETWEEN 1 AND 64 AND class_scope NOT GLOB '*[^a-z0-9_.:-]*'))
        AND (class_code IS NULL OR (length(class_code) BETWEEN 1 AND 64 AND class_code NOT GLOB '*[^a-z0-9_.:-]*'))
        AND (class_declared IS NULL OR (length(class_declared) BETWEEN 1 AND 64 AND class_declared NOT GLOB '*[^a-z0-9_.:-]*'))
        AND (class_basis IS NULL OR (length(class_basis) BETWEEN 1 AND 64 AND class_basis NOT GLOB '*[^a-z0-9_.:-]*'))
        AND (waiver IS NULL OR (length(waiver) BETWEEN 1 AND 64 AND waiver NOT GLOB '*[^a-z0-9_.:-]*'))
    ),
    CHECK (
        (call_id IS NULL OR (length(call_id) BETWEEN 1 AND 128 AND call_id NOT GLOB '*[^A-Za-z0-9_.:/-]*'))
        AND (tool IS NULL OR (length(tool) BETWEEN 1 AND 128 AND tool NOT GLOB '*[^A-Za-z0-9_.:/-]*'))
    ),
    CHECK (
        (residue = '' OR (length(residue) <= 2079
            AND residue NOT GLOB '*[^a-z0-9_.:= -]*'
            AND residue NOT GLOB ' *' AND residue NOT GLOB '* ' AND residue NOT GLOB '*  *'
            AND residue NOT GLOB '=*' AND residue NOT GLOB '*=' AND residue NOT GLOB '* =*'
            AND residue NOT GLOB '*= *' AND residue NOT GLOB '*==*'
            AND length(residue) - length(replace(residue, ' ', '')) <= 15))
        AND (irreversible = '' OR (length(irreversible) <= 2079
            AND irreversible NOT GLOB '*[^a-z0-9_.:= -]*'
            AND irreversible NOT GLOB ' *' AND irreversible NOT GLOB '* ' AND irreversible NOT GLOB '*  *'
            AND irreversible NOT GLOB '=*' AND irreversible NOT GLOB '*=' AND irreversible NOT GLOB '* =*'
            AND irreversible NOT GLOB '*= *' AND irreversible NOT GLOB '*==*'
            AND length(irreversible) - length(replace(irreversible, ' ', '')) <= 15))
        AND (violations = '' OR (length(violations) <= 1039
            AND violations NOT GLOB '*[^a-z0-9_.: -]*'
            AND violations NOT GLOB ' *' AND violations NOT GLOB '* '
            AND violations NOT GLOB '*  *'
            AND length(violations) - length(replace(violations, ' ', '')) <= 15))
        AND (compensation IS NULL OR (length(compensation) BETWEEN 1 AND 129
            AND compensation NOT GLOB '*[^a-z0-9_.:=-]*'
            AND compensation NOT GLOB '=*' AND compensation NOT GLOB '*='
            AND compensation NOT GLOB '*=*=*'))
    ),
    -- A call reference is whole or absent. So is an unknown outcome and a
    -- class. A class bit needs a class, and the reconcilable bit needs an
    -- unknown outcome.
    CHECK (
        ((call_exec_id IS NULL) = (call_step IS NULL) AND (call_step IS NULL) = (call_id IS NULL))
        AND (unknown_cause IS NULL) = (unknown_attempt IS NULL)
        AND ((class_scope IS NULL) = (class_code IS NULL)
             AND (class_code IS NULL) = (class_basis IS NULL))
        AND (class_scope IS NOT NULL OR (class_declared IS NULL AND (flags & 3) = 0))
        AND (unknown_cause IS NOT NULL OR (flags & 4) = 0)
    ),
    -- Only a call step holds a digest, and a digest is 32 bytes.
    CHECK (
        (input_digest IS NULL OR (step = 'call' AND typeof(input_digest) = 'blob'
                                  AND length(input_digest) = 32))
        AND (output_digest IS NULL OR (step = 'call' AND typeof(output_digest) = 'blob'
                                       AND length(output_digest) = 32))
    ),
    -- The stamp is whole or absent, and its seq starts at 1.
    CHECK (
        (export_seq IS NULL) = (chain_prev IS NULL)
        AND (chain_prev IS NULL) = (chain_hash IS NULL)
        AND (export_seq IS NULL OR export_seq >= 1)
        AND (chain_prev IS NULL OR (typeof(chain_prev) = 'blob' AND length(chain_prev) = 32))
        AND (chain_hash IS NULL OR (typeof(chain_hash) = 'blob' AND length(chain_hash) = 32))
    )
);

-- The claim scan reads the unstamped rows in time order.
CREATE INDEX IF NOT EXISTS harvest_write_ledger_unexported_idx
    ON harvest_write_ledger (occurred_at_us, exec_id, activity_id, attempt, entry_index)
    WHERE export_seq IS NULL;

-- The delivery scan reads by seq. The index is unique, so no two rows of
-- one file share a seq.
CREATE UNIQUE INDEX IF NOT EXISTS harvest_write_ledger_export_seq_idx
    ON harvest_write_ledger (export_seq)
    WHERE export_seq IS NOT NULL;

-- A row changes once: the claim sets the three stamp columns of an
-- unstamped row. Each other `UPDATE` fails. The guard names each other
-- column, and a test in `schema.rs` checks that it names each one.
CREATE TRIGGER IF NOT EXISTS harvest_write_ledger_stamp_once
    BEFORE UPDATE ON harvest_write_ledger
    WHEN OLD.export_seq IS NOT NULL
      OR NEW.export_seq IS NULL
      OR NEW.exec_id IS NOT OLD.exec_id
      OR NEW.activity_id IS NOT OLD.activity_id
      OR NEW.attempt IS NOT OLD.attempt
      OR NEW.entry_index IS NOT OLD.entry_index
      OR NEW.step IS NOT OLD.step
      OR NEW.activity_type IS NOT OLD.activity_type
      OR NEW.occurred_at_us IS NOT OLD.occurred_at_us
      OR NEW.call_exec_id IS NOT OLD.call_exec_id
      OR NEW.call_step IS NOT OLD.call_step
      OR NEW.call_id IS NOT OLD.call_id
      OR NEW.tool IS NOT OLD.tool
      OR NEW.outcome IS NOT OLD.outcome
      OR NEW.unknown_cause IS NOT OLD.unknown_cause
      OR NEW.unknown_attempt IS NOT OLD.unknown_attempt
      OR NEW.class_scope IS NOT OLD.class_scope
      OR NEW.class_code IS NOT OLD.class_code
      OR NEW.class_declared IS NOT OLD.class_declared
      OR NEW.class_basis IS NOT OLD.class_basis
      OR NEW.flags IS NOT OLD.flags
      OR NEW.residue IS NOT OLD.residue
      OR NEW.irreversible IS NOT OLD.irreversible
      OR NEW.violations IS NOT OLD.violations
      OR NEW.waiver IS NOT OLD.waiver
      OR NEW.compensation IS NOT OLD.compensation
      OR NEW.input_digest IS NOT OLD.input_digest
      OR NEW.output_digest IS NOT OLD.output_digest
BEGIN
    SELECT RAISE(ABORT, 'harvest_write_ledger is append-only: the claim stamps a row once (issue #3072)');
END;
-- `INSERT OR REPLACE` deletes the old row and fires no `UPDATE` trigger.
CREATE TRIGGER IF NOT EXISTS harvest_write_ledger_no_replace
    BEFORE INSERT ON harvest_write_ledger
    WHEN EXISTS (SELECT 1 FROM harvest_write_ledger
                 WHERE exec_id = NEW.exec_id AND activity_id = NEW.activity_id
                   AND attempt = NEW.attempt AND entry_index = NEW.entry_index)
BEGIN
    SELECT RAISE(ABORT, 'harvest_write_ledger is append-only: a row is never replaced (issue #3072)');
END;

-- The sealed digest key of each run. A row with no root and no key marks a
-- destroyed key, so a later insert adds no fresh key. `created_at` is the
-- epoch millisecond. A key row never changes.
CREATE TABLE IF NOT EXISTS harvest_write_ledger_keys (
    exec_id    TEXT    PRIMARY KEY,
    root_id    TEXT,
    sealed_key BLOB,
    created_at INTEGER NOT NULL,
    CHECK (
        length(exec_id) = 36
        AND (root_id IS NULL) = (sealed_key IS NULL)
        AND (root_id IS NULL OR (length(root_id) BETWEEN 1 AND 64 AND root_id NOT GLOB '*[^a-z0-9_.:-]*'))
        AND (sealed_key IS NULL OR (typeof(sealed_key) = 'blob' AND length(sealed_key) = 32))
    )
);
CREATE TRIGGER IF NOT EXISTS harvest_write_ledger_keys_immutable_upd
    BEFORE UPDATE ON harvest_write_ledger_keys
BEGIN
    SELECT RAISE(ABORT, 'harvest_write_ledger_keys is append-only: a key row never changes (issue #3072)');
END;
CREATE TRIGGER IF NOT EXISTS harvest_write_ledger_keys_immutable_ins
    BEFORE INSERT ON harvest_write_ledger_keys
    WHEN EXISTS (SELECT 1 FROM harvest_write_ledger_keys WHERE exec_id = NEW.exec_id)
BEGIN
    SELECT RAISE(ABORT, 'harvest_write_ledger_keys is append-only: a key row never changes (issue #3072)');
END;

-- The shard of the file in the ledger stream: one row, drawn at random when
-- the file is created. A receiver dedupes on the stream, the shard and the
-- seq. A deleted and re-created file restarts its seq at 1, so its new shard
-- keeps its records apart from the old ones. The row never changes.
CREATE TABLE IF NOT EXISTS harvest_write_ledger_file (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    shard_id   INTEGER NOT NULL CHECK (shard_id BETWEEN 1 AND 2147483647),
    created_at INTEGER NOT NULL
);
CREATE TRIGGER IF NOT EXISTS harvest_write_ledger_file_once
    BEFORE INSERT ON harvest_write_ledger_file
    WHEN EXISTS (SELECT 1 FROM harvest_write_ledger_file)
BEGIN
    SELECT RAISE(IGNORE);
END;
CREATE TRIGGER IF NOT EXISTS harvest_write_ledger_file_immutable_upd
    BEFORE UPDATE ON harvest_write_ledger_file
BEGIN
    SELECT RAISE(ABORT, 'harvest_write_ledger_file is append-only: the shard of a file never changes');
END;
CREATE TRIGGER IF NOT EXISTS harvest_write_ledger_file_immutable_del
    BEFORE DELETE ON harvest_write_ledger_file
BEGIN
    SELECT RAISE(ABORT, 'harvest_write_ledger_file is append-only: the shard of a file never changes');
END;
INSERT INTO harvest_write_ledger_file (id, shard_id, created_at)
    VALUES (1, abs(random() % 2147483647) + 1, CAST(unixepoch('subsec') * 1000 AS INTEGER));

-- The delivery cursor of the stream, one row per stream and shard. The
-- shard is the shard of the file. Its shape follows the Postgres cursor.
-- Each time is the epoch millisecond. The exporter provisions the row
-- (issue #3074).
CREATE TABLE IF NOT EXISTS harvest_write_ledger_cursor (
    stream_id            TEXT    NOT NULL,
    shard_id             INTEGER NOT NULL,
    last_assigned_seq    INTEGER NOT NULL DEFAULT 0,
    last_acked_seq       INTEGER NOT NULL DEFAULT 0,
    claim_epoch          INTEGER NOT NULL DEFAULT 0,
    lease_until          INTEGER,
    next_attempt_at      INTEGER NOT NULL DEFAULT 0,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    last_status          INTEGER,
    last_error           TEXT,
    last_delivered_at    INTEGER,
    updated_at           INTEGER NOT NULL DEFAULT 0,
    retired_at           INTEGER,
    chain_head           BLOB,
    chain_start_seq      INTEGER,
    chain_head_seq       INTEGER,
    chain_newest_at      INTEGER,
    chain_mac            BLOB,
    PRIMARY KEY (stream_id, shard_id),
    CHECK (
        (length(stream_id) BETWEEN 1 AND 64 AND stream_id NOT GLOB '*[^a-z0-9_.:-]*')
        AND shard_id >= 0
        AND last_acked_seq >= 0
        AND last_assigned_seq >= 0
        AND claim_epoch >= 0
        AND consecutive_failures >= 0
        AND last_acked_seq <= last_assigned_seq
        AND (chain_head IS NULL OR length(chain_head) = 32)
        AND (chain_mac IS NULL OR length(chain_mac) = 32)
    )
);
-- The assigned seq and the epoch never move back, so no seq and no epoch is
-- used twice. A row is never deleted or replaced, because a new row would
-- restart the seq at 0.
CREATE TRIGGER IF NOT EXISTS harvest_write_ledger_cursor_forward
    BEFORE UPDATE ON harvest_write_ledger_cursor
    WHEN NEW.stream_id IS NOT OLD.stream_id
      OR NEW.shard_id IS NOT OLD.shard_id
      OR NEW.last_assigned_seq < OLD.last_assigned_seq
      OR NEW.claim_epoch < OLD.claim_epoch
BEGIN
    SELECT RAISE(ABORT, 'harvest_write_ledger_cursor never moves back (issue #3072)');
END;
CREATE TRIGGER IF NOT EXISTS harvest_write_ledger_cursor_keep
    BEFORE DELETE ON harvest_write_ledger_cursor
BEGIN
    SELECT RAISE(ABORT, 'harvest_write_ledger_cursor: a cursor row is never deleted (issue #3072)');
END;
CREATE TRIGGER IF NOT EXISTS harvest_write_ledger_cursor_no_replace
    BEFORE INSERT ON harvest_write_ledger_cursor
    WHEN EXISTS (SELECT 1 FROM harvest_write_ledger_cursor
                 WHERE stream_id = NEW.stream_id AND shard_id = NEW.shard_id)
BEGIN
    SELECT RAISE(ABORT, 'harvest_write_ledger_cursor: a cursor row is never deleted (issue #3072)');
END;
"
    };
}

/// The full schema, applied idempotently on
/// [`SqliteRuntime::open`](crate::SqliteRuntime::open).
pub const SCHEMA: &str = concat!(
    r"
CREATE TABLE IF NOT EXISTS harvest_executions (
    exec_id       TEXT PRIMARY KEY,
    workflow_name TEXT NOT NULL,
    workflow_id   TEXT NOT NULL DEFAULT '', -- the run-scoped BUSINESS workflow id
                                           -- (issue #698, Codex #1069 P2 runtime.rs:780):
                                           -- the value `ctx.info().workflow_id` reports,
                                           -- documented for minting idempotency keys.
                                           -- Persisted at start and re-read into the
                                           -- WorkflowContext on EVERY drive cycle, so it is
                                           -- STABLE across replays (never regenerated).
                                           -- Defaults to the `exec_id` string form when the
                                           -- caller supplies none, so it is never empty and
                                           -- distinct per run (mirrors the Postgres worker,
                                           -- which injects StartWorkflowParams.workflow_id).
    input_json    TEXT NOT NULL,
    state         TEXT NOT NULL,          -- RUNNING | PAUSED | COMPLETED | FAILED |
                                           -- CANCELLED | TERMINATED | TIMED_OUT |
                                           -- CONTINUED_AS_NEW
    output_json   TEXT,
    error         TEXT,
    cancel_reason TEXT,                    -- a cooperative cancel request (issue #2021).
                                           -- NULL until `cancel` stores a request. The
                                           -- drive reads it only while the run is
                                           -- RUNNING. A terminal run keeps the value.
    cancel_from_seq INTEGER,               -- the history length when `cancel` stored
                                           -- the request (issue #2021). It bounds the
                                           -- events that a cleanup can add.
    parent_exec_id      TEXT,              -- the parent run of a child (issue #2026)
    parent_close_policy TEXT,              -- NULL for an awaited child; the policy of a
                                           -- detached child
    started_at    INTEGER,                 -- the `WorkflowStarted` time in epoch
                                           -- microseconds (issue #2027). NULL on a row
                                           -- written before that issue.
    closed_at     INTEGER,                 -- the time of the first terminal write in
                                           -- epoch microseconds (issue #2027). NULL while the
                                           -- run is open.
    search_attrs  TEXT,                    -- the search attributes as a JSON object
                                           -- (issue #2027). NULL until a start or an
                                           -- upsert sets one.
    memo          TEXT,                    -- the start memo as JSON (issue #2027). No
                                           -- command changes it after the start.
    execution_timeout_ms INTEGER,          -- the declared execution_timeout (issue
                                           -- #2029). NULL = no timeout. A successor
                                           -- re-anchors its deadline with it.
    deadline_at INTEGER,                   -- the epoch-millisecond deadline of this run
                                           -- (issue #2029). NULL = no deadline.
    start_at INTEGER,                      -- the earliest epoch-millisecond a drive may
                                           -- run this run (issue #2029). A retry
                                           -- successor waits for its backoff here.
    workflow_attempt INTEGER NOT NULL DEFAULT 1, -- the 1-based workflow retry attempt
                                           -- (issue #2029).
    retry_policy_json TEXT,                -- the frozen workflow-level RetryPolicy
                                           -- (issue #2029). NULL = no retry.
    retry_of_exec_id TEXT,                 -- the failed run that this retry replaces
                                           -- (issue #2029).
    local_retry_at INTEGER,                -- the epoch-millisecond end of a local
                                           -- activity's retry backoff (issue #2029).
                                           -- A drive before it waits.
    schedule_name TEXT,                    -- the schedule that started this run
                                           -- (issue #2031). A successor copies it.
                                           -- NULL = not a scheduled run.
    concurrency_key TEXT,                  -- the resolved concurrency key. A
                                           -- successor copies it. NULL = no key.
    concurrency_limit INTEGER,             -- the limit of the type for the key.
                                           -- A remote decision counts against it.
    quota_key TEXT,                        -- the resolved quota key. A successor
                                           -- copies it. NULL = no key.
    paused_at INTEGER,                     -- the pause time in epoch microseconds.
                                           -- NULL while the run is not PAUSED.
    pause_reason TEXT,                     -- the operator reason of the pause, if any.
    pause_actor TEXT,                      -- who paused the run. NULL while the run
                                           -- is not PAUSED.
    start_source TEXT,                     -- how the run started: `reset`, `fork`
                                           -- or `batch`. NULL for an ordinary start.
    start_source_ref TEXT,                 -- the run that this run started from. NULL
                                           -- for an ordinary start.
    schedule_origin TEXT,                  -- how a schedule started this run:
                                           -- `scheduled`, `backfill` or
                                           -- `manual_trigger`. NULL for another run.
    scheduled_for INTEGER,                 -- the slot of a schedule run in epoch
                                           -- microseconds. NULL for a manual trigger.
    owner TEXT,                            -- the triage owner tag. NULL = not set.
    severity TEXT,                         -- the triage severity tag. NULL = not set.
    triage_note TEXT,                      -- the triage note. NULL = not set.
    legal_hold_set_at INTEGER,             -- the hold time in epoch microseconds.
                                           -- NULL = no hold. A held run is not purged.
    legal_hold_until INTEGER,              -- the hold end in epoch microseconds.
                                           -- NULL = the hold has no end.
    legal_hold_reason TEXT,                -- the reason of the hold, if any.
    legal_hold_actor TEXT,                 -- who set the hold.
    sla_ms INTEGER,                        -- the soft SLA budget in milliseconds,
                                           -- clamped to the execution timeout.
                                           -- NULL = no SLA. A successor re-anchors
                                           -- its SLA deadline with it.
    sla_deadline_at INTEGER,               -- the epoch-millisecond SLA deadline.
                                           -- NULL = no SLA. A pause moves it.
    sla_breached INTEGER NOT NULL DEFAULT 0, -- 1 once a drive pass saw the run
                                           -- pass its SLA deadline. Each run
                                           -- breaches at most once.
    sla_breached_at INTEGER,               -- the time of the breach scan in epoch
                                           -- microseconds. NULL = no breach.
    start_pending INTEGER NOT NULL DEFAULT 0, -- 1 until the start metric of the
                                           -- run is recorded. Each start writes 1.
                                           -- The first cycle sets it to 0, so a
                                           -- reopen does not count the run again.
    tenant TEXT,                           -- the verified tenant of the run (issue
                                           -- #1977). NULL = no tenant. A derived
                                           -- run copies it. History never holds it.
    chain_execution_timeout_ms INTEGER,    -- the chain lifetime cap in milliseconds.
                                           -- NULL = no chain cap. A retry and a
                                           -- continue-as-new copy it.
    chain_deadline_at INTEGER,             -- the epoch-millisecond chain deadline,
                                           -- anchored at the first run of the chain.
                                           -- NULL = no chain deadline. A pause never
                                           -- moves it.
    completion_callbacks TEXT,             -- the per-run callback targets as a JSON
                                           -- list, as the start request gave them.
                                           -- NULL = only the builder defaults apply.
    nd_blocked_at INTEGER,                 -- the time of the last replay divergence
                                           -- that blocked the run, in epoch
                                           -- microseconds. NULL = not blocked.
    nd_block_reason TEXT,                  -- the divergence error of that block.
    nd_block_count INTEGER NOT NULL DEFAULT 0, -- the blocks since the last clean
                                           -- cycle. It sets the backoff.
    context_headers TEXT,                  -- the ambient context headers as a JSON
                                           -- object of strings. NULL = no headers.
                                           -- A child and each successor copy it. An
                                           -- erasure clears it.
    queue_name TEXT NOT NULL DEFAULT 'default', -- the task queue of the run, as on
                                           -- Postgres. A successor, a retry and a
                                           -- child copy it.
    assigned_build_id TEXT,                -- the worker build of the run, as on
                                           -- Postgres. NULL = any build. A fresh
                                           -- start takes it from the build policy
                                           -- of its queue. A successor, a retry, a
                                           -- reset and a child copy it.
    frozen_quota_json TEXT,                -- the quota of the type of the run, as
                                           -- the decider of its last remote batch
                                           -- registers it. A remote start reads its
                                           -- LLM caps here first. NULL = no remote
                                           -- batch froze one.
    priority INTEGER NOT NULL DEFAULT 0,   -- the start priority of the run, as the
                                           -- Postgres `Priority::as_i32` stores it.
                                           -- Each activity task copies it. A
                                           -- successor and a child start at 0.
    fairness_key TEXT                      -- the fairness key of the run. NULL = the
                                           -- quota key, when it is a valid key. A
                                           -- successor and a child copy the key that
                                           -- their source resolves.
);

-- Non-unique lookup index for the (workflow_name, workflow_id) reuse-policy probe
-- (issue #1068, `store::find_active_execution_by_key`). Deliberately NON-unique: a
-- unique index would FAIL to build on reopen of any database file already holding
-- duplicate active ids from the pre-#1068 always-fresh start behavior, breaking
-- durability. The reuse matrix is instead enforced in the single-writer start
-- transaction (there are no concurrent writers, so a lookup-then-decide is atomic).
-- `CREATE INDEX IF NOT EXISTS` is idempotent and never fails on duplicate keys, so
-- it is applied by the base SCHEMA on every open — including pre-existing files —
-- needing no separate additive migration.
CREATE INDEX IF NOT EXISTS idx_harvest_executions_key
    ON harvest_executions (workflow_name, workflow_id);

-- The state filter of a listing (issue #2027). It indexes the same expression
-- the filter tests, so the planner can use it. The filter compares bytes, so a
-- value in the wrong storage class still matches. Without the index, a filter
-- on `state` reads past `input_json` on every row, which is slow when the
-- inputs are large. The index is non-unique and idempotent, so it builds on
-- every open of an older file.
CREATE INDEX IF NOT EXISTS idx_harvest_executions_state
    ON harvest_executions (cast(state as blob));

CREATE TABLE IF NOT EXISTS harvest_events (
    exec_id    TEXT NOT NULL,
    seq        INTEGER NOT NULL,
    event_json TEXT NOT NULL,
    recorded_at INTEGER,                   -- the append time in epoch microseconds
                                           -- (issue #2489). NULL on a row written
                                           -- before that issue. Replay never reads it.
    PRIMARY KEY (exec_id, seq)
);

CREATE TABLE IF NOT EXISTS harvest_tasks (
    task_id      TEXT PRIMARY KEY,
    exec_id      TEXT NOT NULL,
    activity_id  TEXT NOT NULL,            -- the scheduled ActivityExecId
    name         TEXT NOT NULL,
    input_json   TEXT NOT NULL,
    queue        TEXT NOT NULL,
    state        TEXT NOT NULL,            -- PENDING | RUNNING | DONE | FAILED
    attempt      INTEGER NOT NULL,         -- attempts consumed so far
    run_at       INTEGER NOT NULL,         -- earliest epoch-millisecond this may run
    seq          INTEGER NOT NULL,         -- FIFO ordering within the queue
    max_attempts INTEGER,                  -- per-call retry cap from the command's
                                           -- retry_policy_override (issue #1069 P2);
                                           -- NULL = use the registered ActivitySpec default
    retry_policy_json TEXT,                -- the WHOLE serialized RetryPolicy from the
                                           -- command's retry_policy_override (issue #1069 P2,
                                           -- Codex runtime.rs:985) — initial_interval,
                                           -- backoff_coefficient, max_interval,
                                           -- non_retryable_errors, jitter — so the worker
                                           -- honors backoff timing and non-retryable
                                           -- classification, not just max_attempts.
                                           -- NULL = raw-path task (no declared policy):
                                           -- immediate requeue, no policy non-retryable list.
    start_to_close_ms INTEGER,             -- per-activity start-to-close budget in
                                           -- milliseconds from the command's
                                           -- start_to_close_override (issue #1069 P2);
                                           -- NULL = no budget (unbounded, prior behavior).
                                           -- Enforced as a post-execution outcome by the
                                           -- worker: a body whose real wall-clock runtime
                                           -- exceeds it records a terminal ActivityTimedOut
                                           -- { StartToClose } instead of ActivityCompleted,
                                           -- byte-equivalent to what the Postgres timeout
                                           -- scanner durably records.
    scheduled_at INTEGER NOT NULL,         -- ABSOLUTE epoch-millisecond the ScheduleActivity
                                           -- command was persisted (== the initial `run_at`).
                                           -- The STABLE anchor for the activity's total
                                           -- (cross-retry) schedule_to_close deadline (issue
                                           -- #378, Codex #1069 P2 runtime.rs:944): unlike
                                           -- `run_at`, it is NEVER mutated by a retry requeue,
                                           -- so it always denotes when the activity was first
                                           -- scheduled. The FROZEN absolute deadline derived from
                                           -- it lives in `schedule_to_close_at` below (issue
                                           -- #1068).
    schedule_to_close_at INTEGER,          -- The FROZEN absolute (epoch-millisecond) total
                                           -- (cross-retry) schedule_to_close deadline for this
                                           -- task (issue #1068): `scheduled_at +
                                           -- default_schedule_to_close`. NULL = no total cap
                                           -- (the activity declared no schedule_to_close, or was
                                           -- raw-registered). Resolved ONCE and frozen — at
                                           -- schedule time when the activity is already registered
                                           -- (`defaults_frozen = 1`), else at first CLAIM for a
                                           -- LATE-registered activity — so an in-flight run's
                                           -- deadline is IMMUTABLE and a crash/reopen or a
                                           -- re-registration under a changed spec cannot alter it,
                                           -- mirroring the Postgres engine (which freezes the
                                           -- deadline onto the task-queue row). Anchoring to
                                           -- `scheduled_at` (never claim time) keeps the wall-clock
                                           -- budget measured from when the activity was first
                                           -- scheduled, so a wait for late registration does not
                                           -- extend it.
    defaults_frozen INTEGER NOT NULL DEFAULT 0, -- Whether the four resolved-default scalars
                                           -- (`retry_policy_json`, `max_attempts`,
                                           -- `start_to_close_ms`, `schedule_to_close_at`) have
                                           -- been RESOLVED onto this row (issue #1068). 0 = not
                                           -- yet resolved (the activity was scheduled before its
                                           -- body/`ActivityInfo` was registered) — the CLAIM path
                                           -- resolves them from the now-present registered spec,
                                           -- persists them, and sets this to 1. 1 = frozen: read
                                           -- the four columns VERBATIM (a NULL means resolved-to-
                                           -- None) and NEVER re-consult the mutable registry for
                                           -- them. The activity BODY is always resolved from the
                                           -- registry regardless — only the policy/deadline
                                           -- scalars are frozen. `DEFAULT 0` so a row created by
                                           -- the additive migration (pre-#1068) is treated as
                                           -- unresolved and gets frozen on its next claim.
    heartbeat_details TEXT,                -- The latest heartbeat payload as JSON (issue
                                           -- #2024). NULL = no heartbeat yet. A retry or a
                                           -- reopen reads it back as the checkpoint.
    last_error TEXT,                       -- The previous attempt's error message (issue
                                           -- #2024). `ActivityContext::previous_failure`
                                           -- reads it. NULL on the first attempt.
    session_id TEXT,                       -- The worker session of a session task. NULL
                                           -- for an ordinary task.
    session_worker_id TEXT,                -- The host that holds the pin of a session task.
                                           -- NULL for an acquire and an ordinary task.
    schedule_to_start_at INTEGER,          -- The epoch millisecond after which a task that
                                           -- never started times out. The acquire of a
                                           -- session sets it. NULL = no bound.
    reclaims INTEGER NOT NULL DEFAULT 0,   -- How many times a reclaim put this row back
                                           -- from RUNNING to PENDING (issue #3016). A
                                           -- reclaimed body may have run, and a reclaim
                                           -- consumes no attempt. So the worker reports
                                           -- `attempt + reclaims` as
                                           -- `ActivityContext::earlier_starts`. The count
                                           -- only grows.
    heartbeat_timeout_ms INTEGER,          -- The frozen heartbeat timeout. An attempt
                                           -- that sends no heartbeat in it times out.
                                           -- NULL = no heartbeat timeout.
    schedule_to_start_ms INTEGER,          -- The frozen start budget. Each requeue for a
                                           -- retry sets `schedule_to_start_at` again from
                                           -- it. NULL = the bound does not move.
    concurrency_key TEXT,                  -- The key of a concurrency cap. NULL = no cap.
    concurrency_cap INTEGER,               -- The most RUNNING rows of the key, across all
                                           -- runs.
    rate_limit_key TEXT,                   -- The key of the token bucket in
                                           -- `harvest_rate_limit_buckets`. NULL = no limit.
    required_capabilities TEXT,            -- The `requires` string of the activity. A
                                           -- worker runs the row only when its labels
                                           -- meet it. NULL = any worker.
    parked INTEGER NOT NULL DEFAULT 0,     -- 1 = the labels of this worker do not meet
                                           -- `required_capabilities`. A claim then skips
                                           -- the row until its start or close deadline.
                                           -- A change of labels clears it.
    start_credit_ms INTEGER NOT NULL DEFAULT 0, -- The hold time that a resume credits to a
                                           -- start budget that is not set yet. The first
                                           -- claim adds it to the start deadline.
    close_credit_ms INTEGER NOT NULL DEFAULT 0, -- The pause span that a workflow resume
                                           -- credits to a total deadline that is not set
                                           -- yet. The first claim adds it to that deadline.
    rate_deferred INTEGER NOT NULL DEFAULT 0, -- 1 = the rate limit gate moved `run_at` to the
                                           -- next token. The gate only meets a due row, so
                                           -- such a row has no backoff left. A pacing change
                                           -- wakes it. A claim and each other move of
                                           -- `run_at` clear it.
    result_writer INTEGER NOT NULL DEFAULT 0, -- 1 = a fan-out with the result writer scheduled
                                           -- the task. The worker then stores
                                           -- the result in the PayloadStore, and history
                                           -- records a reference.
    remote_at INTEGER,                     -- The publish time of a task that another process
                                           -- runs through the task market. NULL for each
                                           -- task that this file runs inline.
    remote_started_at INTEGER,             -- When this file admitted the start of a remote
                                           -- task. NULL while the task waits in the market.
                                           -- Only an admitted task holds a rate token.
    remote_attempt_recorded INTEGER NOT NULL DEFAULT 0, -- 1 = a driver recorded the attempt
                                           -- metrics of the admitted remote claim. Each
                                           -- admission sets it to 0. A later settle of the
                                           -- same claim then records nothing.
    max_result_bytes INTEGER,              -- The frozen result cap. A registered activity
                                           -- gives its own cap. A driver that does not
                                           -- register the activity reads this one. NULL =
                                           -- the default cap.
    priority INTEGER NOT NULL DEFAULT 0    -- The claim priority. The insert copies the
                                           -- priority of the run. `PATCH /tasks/{id}`
                                           -- changes it while the task waits.
);

-- Non-unique index on `harvest_tasks(seq)` so `MAX(seq)` (the next-`seq` allocation
-- read in `queue`, used on every enqueue and every zero-delay requeue-to-back) is
-- satisfied from the index instead of a full-table scan (issue #1068, hardening item
-- 3). The new zero-delay requeue-to-back (which reassigns a fresh `MAX(seq) + 1` on
-- each immediate race retry) makes that read hotter, so the index keeps a busy retry
-- loop cheap. `CREATE INDEX IF NOT EXISTS` is idempotent and non-unique — it runs on
-- every open (including a pre-existing file) and never fails, so no separate additive
-- migration is needed.
CREATE INDEX IF NOT EXISTS idx_harvest_tasks_seq
    ON harvest_tasks (seq);

-- The tasks of one run, by state and then in claim order. The claim reads
-- the oldest `PENDING` task of a run. A run keeps its `DONE` rows, so an
-- index on `exec_id` alone made each claim read every task of the run and
-- sort the ready ones. With this index a claim seeks to its first row.
--
-- The `exec_id` prefix also serves each statement that names only the run.
-- A purge deletes the tasks of a batch of runs by `exec_id` (issue #2031).
-- Without an index, each batch scans the whole table, so a large purge is
-- quadratic. So the older index on `exec_id` alone has no use left, and the
-- schema drops it. The columns exist in every file, so the base schema
-- builds the index on each open. The first open of an older file builds it
-- once from the stored tasks.
CREATE INDEX IF NOT EXISTS idx_harvest_tasks_exec_state_seq
    ON harvest_tasks (exec_id, state, seq);
DROP INDEX IF EXISTS idx_harvest_tasks_exec;

CREATE TABLE IF NOT EXISTS harvest_timers (
    timer_id TEXT NOT NULL,
    exec_id  TEXT NOT NULL,
    fire_at  INTEGER NOT NULL,            -- absolute epoch-millisecond (issue #1069 P2:
                                          -- sub-second precision so a timer never fires
                                          -- before its true deadline)
    fired    INTEGER NOT NULL DEFAULT 0,  -- 1 = fired. 2 = held: the run failed with a
                                          -- dead letter, and its redrive sets 0 again
                                          -- (issue #3095)
    arm_seq  INTEGER NOT NULL DEFAULT 0,  -- monotonic arm order (issue #1069 P2);
                                          -- the deterministic tie-breaker for equal
                                          -- fire_at deadlines, so multiple timers armed
                                          -- in one batch (a join! of two timers) FIRE in
                                          -- TimerStarted-append order, which the core
                                          -- matcher requires to replay
    PRIMARY KEY (exec_id, timer_id)
);

-- Each timer arm reads `MAX(arm_seq)` over every timer row (issue #2429). Fired
-- rows stay until retention purges their run, so without this index each arm
-- reads the whole table. The column exists in every file, so the base schema
-- builds the index.
CREATE INDEX IF NOT EXISTS idx_harvest_timers_arm_seq
    ON harvest_timers (arm_seq);

CREATE TABLE IF NOT EXISTS harvest_signals (
    signal_seq   INTEGER PRIMARY KEY AUTOINCREMENT,
    exec_id      TEXT NOT NULL,
    name         TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    delivered    INTEGER NOT NULL DEFAULT 0,
    received_at  INTEGER NOT NULL DEFAULT 0,  -- absolute epoch-millisecond the signal arrived
    idempotency_key TEXT                      -- the caller's dedupe key (issue #2028).
                                              -- NULL = no key. `migrate` builds the
                                              -- unique index on (exec_id, key).
);

-- Without this, every exec_id/delivered-scoped query here (the signal read,
-- delete_undelivered_signals_for_execution) scans the whole table, unlike
-- harvest_timers, whose (exec_id, timer_id) PRIMARY KEY already covers this.
-- The trailing columns serve the arrival order of the signal read (issue
-- #2020). Without them, the read sorts the whole backlog before its first row.
-- It replaces the (exec_id, delivered) index of earlier files. Both statements
-- are idempotent and run on every open, so no separate migration is needed.
CREATE INDEX IF NOT EXISTS idx_harvest_signals_exec_arrival
    ON harvest_signals (exec_id, delivered, received_at, signal_seq);
DROP INDEX IF EXISTS idx_harvest_signals_exec_delivered;

-- The workflow mutex (issue #2029). A lock row means the key is held. Each
-- grant and each release runs in one write transaction of the single writer.
CREATE TABLE IF NOT EXISTS harvest_mutex_locks (
    lock_key       TEXT PRIMARY KEY,
    holder_exec_id TEXT NOT NULL,
    lock_seq       INTEGER NOT NULL        -- the fencing token of the grant
);
CREATE INDEX IF NOT EXISTS idx_harvest_mutex_locks_holder
    ON harvest_mutex_locks (holder_exec_id);

-- The FIFO queue of runs that wait for a key. `waiter_seq` is the order.
CREATE TABLE IF NOT EXISTS harvest_mutex_waiters (
    waiter_seq     INTEGER PRIMARY KEY AUTOINCREMENT,
    lock_key       TEXT NOT NULL,
    waiter_exec_id TEXT NOT NULL,
    UNIQUE (lock_key, waiter_exec_id)
);
CREATE INDEX IF NOT EXISTS idx_harvest_mutex_waiters_exec
    ON harvest_mutex_waiters (waiter_exec_id);

-- One row. It mints a new `lock_seq` for each grant, so a token is never
-- reused after a release.
CREATE TABLE IF NOT EXISTS harvest_mutex_seq (
    id   INTEGER PRIMARY KEY CHECK (id = 1),
    last INTEGER NOT NULL
);

-- Cron and interval schedules (issue #2031). The workflow name is the key,
-- as on Postgres. Each `poll_once` pass fires the rows whose slot is due.
CREATE TABLE IF NOT EXISTS harvest_schedules (
    workflow_name   TEXT PRIMARY KEY,
    schedule_json   TEXT NOT NULL,         -- the `Schedule` spec as JSON
    input_json      TEXT NOT NULL,         -- the input of each run
    overlap_policy  TEXT NOT NULL,         -- skip | allow_all
    max_active_runs INTEGER NOT NULL,      -- the run limit of `skip`
    paused          INTEGER NOT NULL DEFAULT 0,
    next_run_at     INTEGER,               -- the next slot in epoch milliseconds.
                                           -- NULL = never fires.
    last_run_at     INTEGER,               -- the slot of the last started run in
                                           -- epoch milliseconds
    code_json       TEXT,                  -- the code `WorkflowSchedule` as JSON
                                           -- (issue #2390). The row holds the
                                           -- effective value; an override
                                           -- merges over this one.
    pause_reason    TEXT,                  -- the reason of the pause, while
                                           -- paused (issue #2471)
    effective_json  TEXT,                  -- the effective `WorkflowSchedule`
                                           -- as JSON. NULL on an old row.
    buffered_runs_json TEXT NOT NULL DEFAULT '[]', -- the buffered slots
    runs_started    INTEGER NOT NULL DEFAULT 0,
    exhausted_at    INTEGER,               -- when a bound ended the schedule
    exhausted_reason TEXT,                 -- end_at_reached | max_runs_exhausted
    consecutive_failure_count INTEGER NOT NULL DEFAULT 0,
    auto_paused_at  INTEGER,               -- when the failure limit paused it
    due_at          INTEGER,               -- the jittered fire time of the
                                           -- next slot, for the wake time
    last_catchup_dropped INTEGER NOT NULL DEFAULT 0,
    last_catchup_at INTEGER
);

-- The decision log of the schedule tick, as on Postgres. Each fire and each
-- skip adds one row. The id orders the rows.
CREATE TABLE IF NOT EXISTS harvest_schedule_decisions (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    schedule_name TEXT NOT NULL,           -- the schedule, or the DAG
    target_kind   TEXT NOT NULL,           -- workflow | dag
    decision      TEXT NOT NULL,           -- fired | skipped
    reason_code   TEXT NOT NULL,
    detail_json   TEXT,
    occurred_at   INTEGER NOT NULL,        -- epoch milliseconds
    next_fire_at  INTEGER NOT NULL         -- epoch milliseconds
);
CREATE INDEX IF NOT EXISTS idx_harvest_schedule_decisions_name
    ON harvest_schedule_decisions (schedule_name, id);

-- The backfill log, as on Postgres. Each backfill of a schedule adds one
-- row. The schedule routes show the newest row as `last_backfill`.
CREATE TABLE IF NOT EXISTS harvest_backfill_log (
    id            TEXT PRIMARY KEY,        -- a UUID v4
    schedule_name TEXT NOT NULL,
    actor         TEXT NOT NULL,
    source        TEXT NOT NULL,
    from_ts       INTEGER NOT NULL,        -- epoch microseconds
    to_ts         INTEGER NOT NULL,        -- epoch microseconds
    dry_run       INTEGER NOT NULL,
    total         INTEGER NOT NULL,
    dispatched    INTEGER NOT NULL,
    skipped       INTEGER NOT NULL,
    failed        INTEGER NOT NULL,
    status        TEXT NOT NULL,           -- dry_run | complete | partial
    error_summary TEXT,
    started_at    INTEGER NOT NULL,        -- epoch microseconds
    completed_at  INTEGER                  -- epoch microseconds
);
CREATE INDEX IF NOT EXISTS idx_harvest_backfill_log_schedule
    ON harvest_backfill_log (schedule_name, started_at);

-- Named sets of excluded dates for calendar-aware schedules, as on
-- Postgres. A built-in calendar cannot be deleted.
CREATE TABLE IF NOT EXISTS harvest_calendars (
    name        TEXT PRIMARY KEY,
    description TEXT,
    built_in    INTEGER NOT NULL DEFAULT 0,
    created_at  INTEGER NOT NULL,          -- epoch milliseconds
    updated_at  INTEGER NOT NULL           -- epoch milliseconds
);
CREATE TABLE IF NOT EXISTS harvest_calendar_exclusions (
    calendar_name TEXT NOT NULL REFERENCES harvest_calendars(name) ON DELETE CASCADE,
    excluded_date TEXT NOT NULL,           -- YYYY-MM-DD
    PRIMARY KEY (calendar_name, excluded_date)
);

CREATE TABLE IF NOT EXISTS harvest_schedule_overrides (
    workflow_name TEXT PRIMARY KEY,
    fields_json   TEXT NOT NULL,           -- the override fields as JSON
    reason        TEXT,
    updated_by    TEXT NOT NULL,
    created_at    INTEGER NOT NULL,        -- epoch milliseconds
    updated_at    INTEGER NOT NULL         -- epoch milliseconds
);

-- The code schedules that left this file in slot mode. One row per
-- workflow name keeps the operator state of the old row, so each target
-- slot takes it once. See `schedule_handoff`.
CREATE TABLE IF NOT EXISTS harvest_schedule_handoffs (
    workflow_name        TEXT PRIMARY KEY,
    handoff_id           TEXT NOT NULL,    -- a UUID v4, one per move
    paused               INTEGER NOT NULL,
    pause_reason         TEXT,
    override_fields_json TEXT,             -- NULL when the old row had no
                                           -- override
    override_reason      TEXT,
    override_by          TEXT,
    targets_json         TEXT NOT NULL,    -- the target slots, a JSON array
    handed_at            INTEGER NOT NULL  -- epoch milliseconds
);

-- The schedule handoffs that this file took. One row per handoff id, so a
-- reopen applies no handoff twice.
CREATE TABLE IF NOT EXISTS harvest_schedule_handoff_takes (
    handoff_id    TEXT PRIMARY KEY,
    workflow_name TEXT NOT NULL,
    taken_at      INTEGER NOT NULL         -- epoch milliseconds
);

-- External (task-token) activity handoffs. One row per token. A dispatcher
-- reads the `PENDING` rows and settles each token. The deadline also lives in
-- `harvest_timers`, so it fires through the timer path. The table is new, so
-- `CREATE TABLE IF NOT EXISTS` adds it to an older file.
CREATE TABLE IF NOT EXISTS harvest_external_tasks (
    token       TEXT PRIMARY KEY,
    exec_id     TEXT NOT NULL,
    activity_id TEXT NOT NULL,
    name        TEXT NOT NULL,             -- the activity name
    queue       TEXT NOT NULL,
    input_json  TEXT NOT NULL,
    state       TEXT NOT NULL,             -- PENDING | COMPLETED | FAILED |
                                           -- TIMED_OUT | CANCELLED
    created_at  INTEGER NOT NULL,          -- epoch milliseconds
    updated_at  INTEGER NOT NULL,          -- epoch milliseconds
    deadline_at INTEGER NOT NULL           -- the schedule-to-close deadline in
                                           -- epoch milliseconds
);

-- The dispatcher read: pending rows of one activity, by deadline.
CREATE INDEX IF NOT EXISTS idx_harvest_external_tasks_pending
    ON harvest_external_tasks (state, name, deadline_at);

-- A terminal write and a purge find the rows of one run.
CREATE INDEX IF NOT EXISTS idx_harvest_external_tasks_exec
    ON harvest_external_tasks (exec_id);

-- The worker sessions, as on Postgres. A row is `ACTIVE`, `BROKEN` or
-- `COMPLETED`. The times are epoch milliseconds. The table is new, so
-- `CREATE TABLE IF NOT EXISTS` adds it to an older file.
CREATE TABLE IF NOT EXISTS harvest_sessions (
    session_id     TEXT PRIMARY KEY,
    exec_id        TEXT NOT NULL,
    host_worker_id TEXT NOT NULL,
    queue          TEXT NOT NULL,
    state          TEXT NOT NULL,
    created_at     INTEGER NOT NULL,
    expires_at     INTEGER NOT NULL,
    broken_at      INTEGER,
    broken_reason  TEXT,
    completed_at   INTEGER
);

-- A run that ends breaks its `ACTIVE` sessions. A purge deletes the rows of
-- a batch of runs.
CREATE INDEX IF NOT EXISTS idx_harvest_sessions_exec
    ON harvest_sessions (exec_id);

-- An acquire counts the `ACTIVE` sessions of its host.
CREATE INDEX IF NOT EXISTS idx_harvest_sessions_host
    ON harvest_sessions (host_worker_id, state);

-- The references of each run to its payload blobs, as the
-- Postgres `harvest_payload_refs`. The result writer adds one row per stored
-- result, in the transaction of its completion event. A fork adds a row for
-- each blob that its copied history names. A purge deletes the rows of its
-- runs, and a blob with no row left goes from the store. The table is new,
-- so `CREATE TABLE IF NOT EXISTS` adds it to an older file.
CREATE TABLE IF NOT EXISTS harvest_payload_refs (
    blob_key   TEXT    NOT NULL,
    exec_id    TEXT    NOT NULL,
    store_id   TEXT    NOT NULL,
    byte_len   INTEGER NOT NULL,
    created_at INTEGER NOT NULL,           -- epoch milliseconds
    PRIMARY KEY (blob_key, exec_id)
);

-- A purge deletes the references of a batch of runs by `exec_id`.
CREATE INDEX IF NOT EXISTS idx_harvest_payload_refs_exec
    ON harvest_payload_refs (exec_id);

-- Each offload reference in a stored event adds a row for its blob, in the
-- transaction of the insert. Postgres adds the rows in the transaction of
-- its events too. The trigger also covers a fork and a reset, which copy
-- stored rows. The fields and the shape are those of the core
-- `refs_in_event_value`. A unit test compares the two.
CREATE TRIGGER IF NOT EXISTS harvest_events_payload_refs_trg
    AFTER INSERT ON harvest_events
    WHEN instr(NEW.event_json, '_harvest_offload_envelope') > 0
BEGIN
    INSERT OR IGNORE INTO harvest_payload_refs
        (blob_key, exec_id, store_id, byte_len, created_at)
    SELECT json_extract(f.value, '$.key'), NEW.exec_id,
           json_extract(f.value, '$.store_id'), json_extract(f.value, '$.len'),
           CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)
      FROM json_each(NEW.event_json, '$.data') AS f
     WHERE f.key IN ('input', 'output', 'payload', 'details', 'value',
                     'last_completion_result')
       AND f.type = 'object'
       AND json_type(f.value, '$._harvest_offload_envelope') = 'integer'
       AND json_extract(f.value, '$._harvest_offload_envelope') = 1
       AND json_type(f.value, '$.store_id') = 'text'
       AND json_type(f.value, '$.key') = 'text'
       AND json_type(f.value, '$.len') = 'integer'
       AND json_extract(f.value, '$.len') >= 0
       AND json_type(f.value, '$.checksum') = 'text';
END;

CREATE TABLE IF NOT EXISTS harvest_activity_attempts (
    attempt_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    exec_id     TEXT NOT NULL,
    name        TEXT NOT NULL,
    attempt     INTEGER NOT NULL,
    ok          INTEGER NOT NULL,         -- 1 = success, 0 = failure
    detail      TEXT NOT NULL             -- output JSON on success, error on failure
);

-- A purge deletes the attempts of a batch of runs by `exec_id` (issue
-- #2031), as for `harvest_tasks` above.
CREATE INDEX IF NOT EXISTS idx_harvest_activity_attempts_exec
    ON harvest_activity_attempts (exec_id);

",
    llm_ledger_ddl!(),
    write_ledger_ddl!(),
    codec_key_state_ddl!(),
    r"
-- The durable workflow log lines (issue #2468), as on Postgres (issue #790).
-- `seq` is the call ordinal of a line, so a re-driven cycle stores it once.
-- `seq = i64::MAX` is the truncation marker. The table is new, so
-- `CREATE TABLE IF NOT EXISTS` adds it to an older file.
CREATE TABLE IF NOT EXISTS harvest_workflow_logs (
    exec_id     TEXT    NOT NULL,
    seq         INTEGER NOT NULL,
    level       TEXT    NOT NULL,
    message     TEXT    NOT NULL,
    occurred_at INTEGER NOT NULL,          -- epoch microseconds
    PRIMARY KEY (exec_id, seq)
);

-- The durable workflow output stream chunks, as on Postgres (issue #1974).
-- `stream_offset` is the call ordinal of a chunk. It orders the chunks, it is
-- the resume cursor, and it is the dedup key of a re-driven cycle.
-- `stream_offset = i64::MAX` is the truncation marker. A chunk is not an
-- event, so replay never reads it. The table is new, so `CREATE TABLE IF NOT
-- EXISTS` adds it to an older file.
CREATE TABLE IF NOT EXISTS harvest_stream_chunks (
    exec_id       TEXT    NOT NULL,
    stream_offset INTEGER NOT NULL,
    chunk_json    TEXT    NOT NULL,
    created_at    INTEGER NOT NULL,        -- epoch microseconds
    PRIMARY KEY (exec_id, stream_offset)
);

-- The pending debounced starts. One row per (workflow_name, debounce_key).
-- A new admission moves the fire time and keeps the last input. The fire
-- starts the run and deletes the row in one transaction. Times are epoch
-- milliseconds.
CREATE TABLE IF NOT EXISTS harvest_debounce (
    workflow_name     TEXT    NOT NULL,
    debounce_key      TEXT    NOT NULL,
    workflow_id       TEXT    NOT NULL,    -- the id of the first admission
    last_input        TEXT    NOT NULL,
    start_options     TEXT    NOT NULL,    -- the reuse policy, memo and search
                                           -- attributes of the last admission
    effective_fire_at INTEGER NOT NULL,
    max_fire_at       INTEGER NOT NULL,    -- the cap that max_wait sets
    pending_count     INTEGER NOT NULL,
    created_at        INTEGER NOT NULL,
    updated_at        INTEGER NOT NULL,    -- the last admission
    PRIMARY KEY (workflow_name, debounce_key)
);
CREATE INDEX IF NOT EXISTS idx_harvest_debounce_fire
    ON harvest_debounce (effective_fire_at);

-- The open event batches. One row per (workflow_name, batch_key). The run of
-- a batch gets the buffered payloads as one JSON array, in arrival order.
CREATE TABLE IF NOT EXISTS harvest_event_batches (
    workflow_name     TEXT    NOT NULL,
    batch_key         TEXT    NOT NULL,
    workflow_id       TEXT    NOT NULL,    -- the id of the first admission
    buffered_payloads TEXT    NOT NULL,    -- a JSON array
    start_options     TEXT    NOT NULL,    -- the options of the first admission
    fire_at           INTEGER NOT NULL,    -- fixed by the first admission
    max_size          INTEGER NOT NULL,
    created_at        INTEGER NOT NULL,
    updated_at        INTEGER NOT NULL,    -- the last admission
    PRIMARY KEY (workflow_name, batch_key)
);
CREATE INDEX IF NOT EXISTS idx_harvest_event_batches_fire
    ON harvest_event_batches (fire_at);

-- The token bucket of each start throttle key. `tokens` is the balance at
-- `last_refilled_at`. A read adds the refill since then, up to `burst`. An
-- operator override replaces the rate or the burst until it expires.
CREATE TABLE IF NOT EXISTS harvest_start_throttle_buckets (
    bucket_key           TEXT    PRIMARY KEY,
    tokens               REAL    NOT NULL,
    refill_rate          REAL    NOT NULL,     -- tokens per second
    burst                REAL    NOT NULL,
    last_refilled_at     INTEGER NOT NULL,
    override_refill_rate REAL,                 -- NULL = the declared rate
    override_burst       REAL,                 -- NULL = the declared burst
    override_expires_at  INTEGER,              -- NULL = no override
    created_at           INTEGER,              -- epoch milliseconds
    updated_at           INTEGER,              -- the last operator or config write
    baseline_set_at      INTEGER,              -- the last permanent operator baseline
    last_registered_at   INTEGER               -- the last registration
);

-- The deferred throttled starts. A bucket admits its rows in `deferred_at`
-- order, then `id` order.
CREATE TABLE IF NOT EXISTS harvest_start_throttle (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    workflow_name TEXT    NOT NULL,
    throttle_key  TEXT    NOT NULL,
    bucket_key    TEXT    NOT NULL,
    workflow_id   TEXT    NOT NULL,
    input         TEXT    NOT NULL,
    start_options TEXT    NOT NULL,
    deferred_at   INTEGER NOT NULL,
    expires_at    INTEGER                  -- NULL = no schedule_to_start
);
CREATE INDEX IF NOT EXISTS idx_harvest_start_throttle_bucket
    ON harvest_start_throttle (bucket_key, deferred_at, id);
CREATE INDEX IF NOT EXISTS idx_harvest_start_throttle_id
    ON harvest_start_throttle (workflow_name, workflow_id);
-- Each fire pass drops the expired rows (issue #2835).
CREATE INDEX IF NOT EXISTS idx_harvest_start_throttle_expires
    ON harvest_start_throttle (expires_at) WHERE expires_at IS NOT NULL;

-- The token buckets of the activity rate limits, as on Postgres. The first
-- schedule of a key adds its row with a full bucket. A claim takes one token.
-- An operator override replaces the rate or the burst until it expires. The
-- times are epoch milliseconds. An old row has no create or update time.
CREATE TABLE IF NOT EXISTS harvest_rate_limit_buckets (
    bucket_key           TEXT    PRIMARY KEY,
    tokens               REAL    NOT NULL,
    refill_rate          REAL    NOT NULL,      -- tokens per second
    burst                REAL    NOT NULL,
    last_refilled_at     INTEGER NOT NULL,
    override_refill_rate REAL,                  -- NULL = the declared rate
    override_burst       REAL,                  -- NULL = the declared burst
    override_expires_at  INTEGER,               -- NULL = no override
    created_at           INTEGER,
    updated_at           INTEGER,               -- the last operator or config write
    baseline_set_at      INTEGER,               -- the last permanent operator baseline
    last_registered_at   INTEGER                -- the last registration
);

-- The operator holds on an activity type and on a queue, as on Postgres.
-- A row holds the `PENDING` tasks of its name until a resume deletes it.
-- `paused_at` holds epoch microseconds. Postgres also stores the shard scope
-- of a hold. This backend has one shard, so every hold is fleet-wide. The
-- tables are new, so `CREATE TABLE IF NOT EXISTS` adds them to an older file.
CREATE TABLE IF NOT EXISTS harvest_activity_pauses (
    activity_name TEXT    PRIMARY KEY,
    reason        TEXT    NOT NULL,
    paused_by     TEXT    NOT NULL,
    paused_at     INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS harvest_queue_pauses (
    queue_name TEXT    PRIMARY KEY,
    reason     TEXT    NOT NULL,
    paused_by  TEXT    NOT NULL,
    paused_at  INTEGER NOT NULL
);
-- The fairness weight overrides of the operator, one row per queue and key,
-- as on Postgres. `updated_at` holds epoch microseconds.
CREATE TABLE IF NOT EXISTS harvest_fairness_weights (
    queue_name   TEXT    NOT NULL,
    fairness_key TEXT    NOT NULL,
    weight       REAL    NOT NULL CHECK (weight > 0),
    updated_by   TEXT    NOT NULL,
    updated_at   INTEGER NOT NULL,
    PRIMARY KEY (queue_name, fairness_key)
);

-- The build policy of each queue, as on Postgres. A fresh start takes its
-- build from this row. `ramp_id` and `ramp_caller_id` name the ramp that a
-- keyed request set. The times hold epoch microseconds.
CREATE TABLE IF NOT EXISTS harvest_build_policies (
    id              TEXT    NOT NULL PRIMARY KEY,
    queue_name      TEXT    NOT NULL UNIQUE,
    build_id        TEXT    NOT NULL,
    deployment_name TEXT,
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL,
    target_build_id TEXT,
    ramp_percent    INTEGER CHECK (ramp_percent BETWEEN 0 AND 100),
    ramp_id         TEXT,
    ramp_caller_id  TEXT
);
-- The compat pairs, as on Postgres. A worker of `build_id` may run the
-- runs of `compatible_with`.
CREATE TABLE IF NOT EXISTS harvest_build_compat (
    id              TEXT    NOT NULL PRIMARY KEY,
    build_id        TEXT    NOT NULL,
    compatible_with TEXT    NOT NULL,
    declared_at     INTEGER NOT NULL,
    UNIQUE (build_id, compatible_with)
);
-- The ramp ids that a later write replaced or cleared, as on Postgres. A
-- keyed retry of such a request is refused.
CREATE TABLE IF NOT EXISTS harvest_ramp_retired_ids (
    queue_name TEXT NOT NULL,
    ramp_id    TEXT NOT NULL,
    PRIMARY KEY (queue_name, ramp_id)
);

-- A pause counts the held tasks of its name, and a resume credits them. The
-- task table keeps its `DONE` rows until retention, so these partial indexes
-- hold only the `PENDING` rows. A hold then reads its backlog, not the whole
-- history of the file.
CREATE INDEX IF NOT EXISTS idx_harvest_tasks_pending_name
    ON harvest_tasks (name) WHERE state = 'PENDING';
CREATE INDEX IF NOT EXISTS idx_harvest_tasks_pending_queue
    ON harvest_tasks (queue) WHERE state = 'PENDING';
-- The queue gauges of `GET /admin/metrics` count the live tasks of each
-- queue. This partial index holds only those rows, as the Postgres live
-- index does, so a scrape never reads the `DONE` history.
CREATE INDEX IF NOT EXISTS idx_harvest_tasks_live_queue
    ON harvest_tasks (queue) WHERE state IN ('PENDING', 'RUNNING');

-- A batch operation, as on Postgres. The row is the durable job state, so a
-- job goes on after a reopen. Each drive pass dispatches one chunk of each
-- open job. The times hold epoch microseconds. The table is new, so
-- `CREATE TABLE IF NOT EXISTS` adds it to an older file.
CREATE TABLE IF NOT EXISTS harvest_batch_jobs (
    id                 TEXT    PRIMARY KEY,
    action             TEXT    NOT NULL,           -- `Cancel`, `Terminate` or `Signal`.
    filter_json        TEXT    NOT NULL,           -- the `BatchFilter` as JSON.
    signal_name        TEXT,                       -- set for a `Signal` job only.
    signal_payload_json TEXT,
    status             TEXT    NOT NULL DEFAULT 'Pending',
    total              INTEGER NOT NULL DEFAULT 0, -- the targets at the first claim.
    completed          INTEGER NOT NULL DEFAULT 0,
    failed             INTEGER NOT NULL DEFAULT 0,
    errors_json        TEXT    NOT NULL DEFAULT '[]',
    processed_ids_json TEXT    NOT NULL DEFAULT '[]', -- each dispatched run, so a
                                                      -- later pass skips it.
    created_at         INTEGER NOT NULL,
    updated_at         INTEGER NOT NULL,
    started_at         INTEGER,
    completed_at       INTEGER,
    idempotency_key    TEXT,
    created_by         TEXT,
    awaiting_shards    TEXT                        -- slot mode, control file only: a JSON
                                                   -- array of the slots that have not taken
                                                   -- the job yet. NULL when none.
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_harvest_batch_jobs_idempotency_key
    ON harvest_batch_jobs (idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_harvest_batch_jobs_status
    ON harvest_batch_jobs (status, created_at);
CREATE INDEX IF NOT EXISTS idx_harvest_batch_jobs_created_at
    ON harvest_batch_jobs (created_at);

-- An operator admission gate, as on Postgres. Each start producer reads the
-- active gates in its start transaction and refuses a matching new run. A
-- lift sets `lifted_at`, so the row stays as an audit of the gate. The times
-- hold epoch microseconds. The table is new, so `CREATE TABLE IF NOT EXISTS`
-- adds it to an older file.
CREATE TABLE IF NOT EXISTS harvest_admission_gates (
    id          TEXT    PRIMARY KEY,
    scope_kind  TEXT    NOT NULL,   -- `fleet`, `workflow_name`, `queue`, `shard_id` or `owner`.
    scope_value TEXT,               -- NULL for a `fleet` gate.
    reason      TEXT    NOT NULL,
    message     TEXT,
    created_at  INTEGER NOT NULL,
    created_by  TEXT    NOT NULL,
    expires_at  INTEGER,            -- NULL = no expiry.
    lifted_at   INTEGER,            -- NULL = not lifted.
    lifted_by   TEXT
);
CREATE INDEX IF NOT EXISTS idx_harvest_admission_gates_open
    ON harvest_admission_gates (created_at) WHERE lifted_at IS NULL;

-- The cursor of the codec re-encryption sweep, as on Postgres. A file is one
-- shard, so the table holds one row at most. `last_event_id` is the last
-- `harvest_events` rowid that the pass examined. A cursor of another key is
-- stale, and the next pass starts from the first row. The times hold epoch
-- microseconds. The table is new, so `CREATE TABLE IF NOT EXISTS` adds it to
-- an older file.
CREATE TABLE IF NOT EXISTS harvest_codec_rotation_cursor (
    shard_id             INTEGER PRIMARY KEY,
    active_key_id        TEXT    NOT NULL,
    last_event_id        INTEGER NOT NULL,
    rows_reencrypted     INTEGER NOT NULL,
    unresolved_rows      INTEGER NOT NULL,
    completed_at         INTEGER,          -- NULL until a census confirms the pass.
    updated_at           INTEGER NOT NULL,
    next_revalidation_at INTEGER           -- the next re-census of a completed pass.
);

-- The summary tier of retention, as on Postgres. A purge with a summary
-- policy writes one row for each run that it removes, in the transaction of
-- the delete. The times hold epoch microseconds. `result` and `error` stay
-- NULL unless the policy captures the payload. A file is one shard, so the
-- table has no shard column. The table is new, so `CREATE TABLE IF NOT
-- EXISTS` adds it to an older file.
CREATE TABLE IF NOT EXISTS harvest_execution_summaries (
    exec_id        TEXT PRIMARY KEY,
    workflow_name  TEXT    NOT NULL,
    workflow_id    TEXT    NOT NULL,
    state          TEXT    NOT NULL,
    started_at     INTEGER NOT NULL,
    completed_at   INTEGER NOT NULL,
    duration_ms    INTEGER,
    search_attrs   TEXT,
    result         TEXT,
    error          TEXT,
    parent_exec_id TEXT,
    summarized_at  INTEGER NOT NULL
);
-- The summary GC and the keyset list read the rows in this order.
CREATE INDEX IF NOT EXISTS idx_harvest_execution_summaries_completed
    ON harvest_execution_summaries (completed_at, exec_id);
CREATE INDEX IF NOT EXISTS idx_harvest_execution_summaries_key
    ON harvest_execution_summaries (workflow_name, workflow_id);
-- The cascade of an erasure finds the summarized children of a run.
CREATE INDEX IF NOT EXISTS idx_harvest_execution_summaries_parent
    ON harvest_execution_summaries (parent_exec_id) WHERE parent_exec_id IS NOT NULL;

-- The child links that a purge keeps with the summary of a parent, as the
-- Postgres migration `20261227235121_harvest_summary_child_links` does. The
-- purge removes the history, which names each started child. The relay
-- deletes its row of a child in another slot file when it delivers the
-- result. So the purge copies each started child id here, in the
-- transaction of the delete, and an erasure of the summary reads it. A row
-- holds two ids and no payload. The trigger removes the links of a summary
-- with the summary, also on a connection with no `foreign_keys` pragma. A
-- parent purged before the table existed has no links. The table is new, so
-- `CREATE TABLE IF NOT EXISTS` adds it to an older file.
CREATE TABLE IF NOT EXISTS harvest_summary_child_links (
    parent_exec_id TEXT NOT NULL,
    child_exec_id  TEXT NOT NULL,
    PRIMARY KEY (parent_exec_id, child_exec_id)
) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS harvest_summary_child_links_gc
AFTER DELETE ON harvest_execution_summaries
BEGIN
    DELETE FROM harvest_summary_child_links WHERE parent_exec_id = OLD.exec_id;
END;

-- The dead letters of the runs of this file, as on Postgres. A history cap
-- writes one row in the transaction of the seal. The delivery pump writes a
-- `CALLBACK` row for a completion callback that it gives up. `failed_at`
-- holds epoch microseconds. `workflow_name` and `quota_key` copy the run, so
-- the quota stock never reads the run row. The table is new, so `CREATE
-- TABLE IF NOT EXISTS` adds it to an older file.
CREATE TABLE IF NOT EXISTS harvest_dead_letters (
    id               TEXT    PRIMARY KEY,
    original_task_id TEXT    NOT NULL,
    queue_name       TEXT    NOT NULL,
    task_type        TEXT    NOT NULL,   -- `workflow`, `activity` or `CALLBACK`.
    exec_id          TEXT    NOT NULL,   -- the run of the task.
    activity_name    TEXT,
    input_json       TEXT    NOT NULL,   -- the stored input of the task.
    error            TEXT    NOT NULL,
    attempts         INTEGER NOT NULL,
    failed_at        INTEGER NOT NULL,
    owner            TEXT,
    severity         TEXT,
    workflow_name    TEXT,
    quota_key        TEXT
);
-- The list reads the newest rows first, and the bulk filters the oldest.
CREATE INDEX IF NOT EXISTS idx_harvest_dead_letters_failed_at
    ON harvest_dead_letters (failed_at, id);
-- The quota stock counts the rows of one type and key.
CREATE INDEX IF NOT EXISTS idx_harvest_dead_letters_quota
    ON harvest_dead_letters (workflow_name, quota_key) WHERE quota_key IS NOT NULL;
-- The purge and the redrive filter read the rows of one run.
CREATE INDEX IF NOT EXISTS idx_harvest_dead_letters_exec
    ON harvest_dead_letters (exec_id);
-- A delivery redrive deletes the `CALLBACK` row of its delivery, as the
-- Postgres `idx_harvest_dl_original_task` serves it. `CREATE INDEX IF NOT
-- EXISTS` adds it to an older file.
CREATE INDEX IF NOT EXISTS idx_harvest_dead_letters_original_task
    ON harvest_dead_letters (original_task_id);

-- The slot identity of this file. A fleet claims it once, and each id that
-- the file mints encodes the slot. A slot fits in the 16 bits of an id, and
-- the top value is the UNENCODED mark. The row never changes, so a claim as
-- another slot is refused. The table is new, so `CREATE TABLE IF NOT EXISTS`
-- adds it to an older file. An older file holds no row and mints UNENCODED
-- ids, as before.
CREATE TABLE IF NOT EXISTS harvest_shard_identity (
    id       INTEGER PRIMARY KEY CHECK (id = 1),
    slot     INTEGER NOT NULL CHECK (slot BETWEEN 0 AND 65534),
    key_name TEXT    NOT NULL
);
CREATE TRIGGER IF NOT EXISTS harvest_shard_identity_immutable
    BEFORE UPDATE ON harvest_shard_identity
BEGIN
    SELECT RAISE(ABORT, 'harvest_shard_identity rows are immutable');
END;

-- The TLS key exchange policy that an operator stored, as on Postgres. The
-- control file holds the one row. A NULL `key_exchange` means that the
-- config of each process decides: a reset writes it. `revision` counts
-- every set and reset, so it never goes back. `updated_at_us` holds epoch
-- microseconds. The table is new, so `CREATE TABLE IF NOT EXISTS` adds it
-- to an older file. An older file holds no row, so its config decides.
CREATE TABLE IF NOT EXISTS harvest_tls_policy (
    singleton     INTEGER PRIMARY KEY CHECK (singleton = 1),
    key_exchange  TEXT    CHECK (key_exchange IN ('prefer-hybrid', 'require-pq')),
    revision      INTEGER NOT NULL CHECK (revision > 0),
    updated_by    TEXT    NOT NULL CHECK (updated_by <> ''),
    updated_at_us INTEGER NOT NULL
);

",
    run_default_overrides_ddl!(),
    r"
-- The completion triggers of this file, as on Postgres. A row starts a run of
-- its target type when a run of its source type ends in one of its states.
-- The JSON columns keep the Postgres JSON, so the fire plan of core reads
-- both backends the same way. The `_us` columns hold epoch microseconds.
-- The tables of this block are new, so `CREATE TABLE IF NOT EXISTS` adds
-- them to an older file. An older file holds no row, so nothing fires.
CREATE TABLE IF NOT EXISTS harvest_completion_triggers (
    id                   TEXT    PRIMARY KEY,
    source_workflow_name TEXT    NOT NULL,
    terminal_states      TEXT    NOT NULL,   -- a JSON list of state names.
    target_workflow_name TEXT    NOT NULL,
    input_mapping        TEXT    NOT NULL,   -- the JSON of an `InputMapping`.
    queue_name           TEXT,
    is_static            INTEGER NOT NULL DEFAULT 0 CHECK (is_static IN (0, 1)),
    created_at_us        INTEGER NOT NULL,
    updated_at_us        INTEGER NOT NULL,
    condition            TEXT                -- the JSON of the output guard. NULL =
                                             -- the trigger always fires.
);
-- The terminal hook reads the triggers of one source type.
CREATE INDEX IF NOT EXISTS idx_harvest_completion_triggers_source
    ON harvest_completion_triggers (source_workflow_name);

-- One row for each (source run, trigger) pair that a terminal resolved. The
-- key makes each fire happen once. A NULL `outcome` is a fire. Another value
-- names a resolved skip. The target columns record the target at fire time.
CREATE TABLE IF NOT EXISTS harvest_completion_trigger_fires (
    source_exec_id       TEXT    NOT NULL,
    trigger_id           TEXT    NOT NULL,
    fired_at_us          INTEGER NOT NULL,
    outcome              TEXT,
    target_shard         INTEGER,
    target_workflow_name TEXT,
    PRIMARY KEY (source_exec_id, trigger_id)
);
-- The summary GC deletes the fires rows by age, as on Postgres.
CREATE INDEX IF NOT EXISTS idx_harvest_completion_trigger_fires_fired_at
    ON harvest_completion_trigger_fires (fired_at_us);

-- The target starts that wait for a retry, as on Postgres. A full quota at
-- the target puts a start here. `target_input` holds the column form of the
-- input. `next_attempt_at` holds epoch milliseconds, as the wake reads
-- them. NULL means that the row is due at once. `tenant` is the tenant of
-- the source run, and the target run gets it. `frozen_target_json` holds
-- the target type that a remote verdict froze. NULL reads the registry.
-- `awaits_type` marks a start with no frozen type and no registration of
-- its type. The relay keeps it until the driver registers the type, for
-- a bounded time.
CREATE TABLE IF NOT EXISTS harvest_completion_trigger_outbox (
    id                       TEXT    PRIMARY KEY,
    source_exec_id           TEXT    NOT NULL,
    trigger_id               TEXT    NOT NULL,
    target_shard             INTEGER NOT NULL,
    target_workflow_name     TEXT    NOT NULL,
    target_workflow_id       TEXT    NOT NULL,
    target_input             TEXT    NOT NULL,
    queue_name               TEXT,
    concurrency_key          TEXT,
    concurrency_limit        INTEGER,
    priority                 TEXT    NOT NULL,
    max_workflow_input_bytes INTEGER NOT NULL,
    created_at_us            INTEGER NOT NULL,
    next_attempt_at          INTEGER,
    tenant                   TEXT,
    frozen_target_json       TEXT,
    awaits_type              INTEGER NOT NULL DEFAULT 0
);
-- The relay reads the due rows, the oldest first.
CREATE INDEX IF NOT EXISTS idx_harvest_completion_trigger_outbox_next_attempt
    ON harvest_completion_trigger_outbox (next_attempt_at, created_at_us);
-- The fire GC keeps a fire with an outbox row. It probes this index, as on
-- Postgres.
CREATE INDEX IF NOT EXISTS idx_harvest_completion_trigger_outbox_source_trigger
    ON harvest_completion_trigger_outbox (source_exec_id, trigger_id);

-- The completion callback deliveries of this file, as on Postgres. A
-- terminal writes one row for each matching target. The unique key keeps
-- one row for each (run, target) pair, so a second terminal pass adds none.
-- `payload` holds the column form of the envelope. `next_attempt_at` holds
-- epoch milliseconds, as the wake reads them.
CREATE TABLE IF NOT EXISTS harvest_completion_deliveries (
    id              TEXT    PRIMARY KEY,
    exec_id         TEXT    NOT NULL,
    callback_index  INTEGER NOT NULL,
    workflow_name   TEXT    NOT NULL,
    workflow_id     TEXT    NOT NULL,
    target_url      TEXT    NOT NULL,
    event_filter    TEXT    NOT NULL,
    terminal_state  TEXT    NOT NULL,
    payload         TEXT    NOT NULL,
    state           TEXT    NOT NULL DEFAULT 'PENDING', -- PENDING | INFLIGHT |
                                                        -- DELIVERED | FAILED
    attempt         INTEGER NOT NULL DEFAULT 0,
    max_attempts    INTEGER NOT NULL,
    retry_policy    TEXT    NOT NULL,
    next_attempt_at INTEGER NOT NULL,
    last_status     INTEGER,
    last_error      TEXT,
    created_at_us   INTEGER NOT NULL,
    updated_at_us   INTEGER NOT NULL,
    delivered_at_us INTEGER,
    UNIQUE (exec_id, callback_index)
);
-- The delivery pump reads the due rows of one state.
CREATE INDEX IF NOT EXISTS idx_harvest_completion_deliveries_due
    ON harvest_completion_deliveries (state, next_attempt_at);

-- The applied set of the inbox on the control database. The driver of this
-- file applies an inbox row and adds its row here in one transaction. So a
-- second apply of the row reads the stored outcome and changes nothing.
-- `outcome` holds the JSON of the outcome. `applied_at` holds epoch
-- milliseconds. `target` names the run whose data the outcome holds, so an
-- erasure of that run finds the row. It is NULL for an outcome with no
-- payload. The table is new, so `CREATE TABLE IF NOT EXISTS` adds it to an
-- older file, and `migrate` adds `target` and the indexes. Postgres has no
-- twin: its relay applies each op on the shard of the target.
CREATE TABLE IF NOT EXISTS harvest_inbox_applied (
    delivery_id TEXT    PRIMARY KEY,
    outcome     TEXT    NOT NULL,
    applied_at  INTEGER NOT NULL,
    target      TEXT
);

-- The newest ownership epoch under which this file re-applied the DONE rows
-- of the inbox. The first open under a newer epoch re-applies each row that
-- the applied set lacks. The table is new, so `CREATE TABLE IF NOT EXISTS`
-- adds it to an older file. An older file holds no row and reads as 0.
CREATE TABLE IF NOT EXISTS harvest_inbox_reapplied (
    id    INTEGER PRIMARY KEY CHECK (id = 1),
    epoch INTEGER NOT NULL
);

-- The children that a parent of this file placed on another slot file, the
-- twin of the Postgres table of issue #956. The parent cycle writes one row
-- with its `ChildWorkflowStarted` or `ChildWorkflowSpawnedDetached` event,
-- and writes nothing to the target file. The relay of the plugin creates
-- the child in its own file, pulls its terminal back, and moves a cancel
-- and a parent-close cascade over the boundary. Each id is the text of a
-- UUID. `child_spec` holds the resolved run config as a codec column.
-- `created_at` and `last_attempt_at` hold epoch milliseconds. The table is
-- new, so `CREATE TABLE IF NOT EXISTS` adds it to an older file.
CREATE TABLE IF NOT EXISTS harvest_cross_shard_children (
    child_exec_id       TEXT    PRIMARY KEY,
    parent_exec_id      TEXT    NOT NULL,
    target_shard        INTEGER NOT NULL,
    status              TEXT    NOT NULL DEFAULT 'PENDING_START'
        CHECK (status IN ('PENDING_START', 'STARTED')),
    cancel_requested    INTEGER NOT NULL DEFAULT 0,
    parent_close_policy TEXT,
    workflow_name       TEXT    NOT NULL,
    child_spec          TEXT    NOT NULL,
    created_at          INTEGER NOT NULL,
    attempts            INTEGER NOT NULL DEFAULT 0,
    last_error          TEXT,
    last_attempt_at     INTEGER,
    cancel_reason       TEXT
);

-- A race-loser cancel and an erasure find the rows of one parent.
CREATE INDEX IF NOT EXISTS idx_harvest_cross_shard_children_parent
    ON harvest_cross_shard_children (parent_exec_id);

-- The start idempotency claims, the twin of the Postgres table of issue
-- #808. One row holds the run of one (workflow_name, idempotency_key). A
-- second start of the key within the window returns that run. The row has
-- no shard column: one file is one shard. It has no foreign key either, as
-- on Postgres. A start deletes a claim whose run retention deleted. The
-- `created_at` time is in epoch milliseconds. The table is new, so
-- `CREATE TABLE IF NOT EXISTS` adds it to an older file.
CREATE TABLE IF NOT EXISTS harvest_start_idempotency (
    workflow_name   TEXT    NOT NULL,
    idempotency_key TEXT    NOT NULL,
    exec_id         TEXT    NOT NULL,
    created_at      INTEGER NOT NULL,
    PRIMARY KEY (workflow_name, idempotency_key)
);

-- The expiry sweep deletes the oldest claims first.
CREATE INDEX IF NOT EXISTS idx_harvest_start_idempotency_sweep
    ON harvest_start_idempotency (created_at);
"
);

/// The append-only guard on `harvest_events` (issue #2031), the analog of
/// the Postgres trigger of issue #1817.
///
/// Replay reads the log back in order, so a rewritten event changes what a
/// past run means. The guard keeps the Postgres rules for each updated row:
///
/// - `event_json` changes only under a sanction. A sanction is a row in
///   `harvest_event_rewrite_sanction` with the value of a sanctioned writer.
/// - The `type` key inside `event_json` never changes.
/// - No other column changes, the `rowid` included.
///
/// A `SQLite` trigger cannot compare whole rows. So a new column of
/// `harvest_events` needs its own term in the first check.
///
/// A writer adds its sanction row inside its write transaction and deletes
/// it before the commit. Another connection never sees an uncommitted row.
/// [`SqliteRuntime::open`](crate::SqliteRuntime::open) deletes a row that a
/// crash left, so a leaked row cannot open the guard.
///
/// `INSERT OR REPLACE` deletes the old row and fires no `UPDATE` trigger. So
/// a second trigger refuses an `INSERT` over a stored key. `DELETE` stays
/// open, because retention needs it.
///
/// The open applies the guard after [`SCHEMA`]. Each statement is
/// idempotent, so an older file gains the guard on its next open. The guard
/// of an older file refused every `UPDATE` under another trigger name. The
/// open drops that trigger.
pub const APPEND_ONLY_GUARD: &str = r"
CREATE TABLE IF NOT EXISTS harvest_event_rewrite_sanction (
    rewrite TEXT NOT NULL
);
DROP TRIGGER IF EXISTS harvest_events_append_only_upd;
CREATE TRIGGER IF NOT EXISTS harvest_events_append_only_guard
    BEFORE UPDATE ON harvest_events
BEGIN
    SELECT RAISE(ABORT, 'harvest_events is append-only: the update changes a column other than event_json')
     WHERE NEW.rowid IS NOT OLD.rowid
        OR NEW.exec_id IS NOT OLD.exec_id
        OR NEW.seq IS NOT OLD.seq
        OR NEW.recorded_at IS NOT OLD.recorded_at;
    SELECT RAISE(ABORT, 'harvest_events is append-only: the update changes the event type')
     WHERE json_extract(NEW.event_json, '$.type') IS NOT json_extract(OLD.event_json, '$.type');
    SELECT RAISE(ABORT, 'harvest_events is append-only: the update rewrites event_json without a sanction')
     WHERE NEW.event_json IS NOT OLD.event_json
       AND NOT EXISTS (SELECT 1 FROM harvest_event_rewrite_sanction
                       WHERE rewrite IN ('erase', 'codec_rotation'));
END;
CREATE TRIGGER IF NOT EXISTS harvest_events_append_only_ins
    BEFORE INSERT ON harvest_events
    WHEN EXISTS (SELECT 1 FROM harvest_events
                 WHERE exec_id = NEW.exec_id AND seq = NEW.seq)
BEGIN
    SELECT RAISE(ABORT, 'harvest_events is append-only (issue #2031)');
END;
";

/// Drop both triggers of [`APPEND_ONLY_GUARD`]. The sanction table stays.
pub const DROP_APPEND_ONLY_GUARD: &str = "\
    DROP TRIGGER IF EXISTS harvest_events_append_only_guard; \
    DROP TRIGGER IF EXISTS harvest_events_append_only_upd; \
    DROP TRIGGER IF EXISTS harvest_events_append_only_ins;";

use rusqlite::{Connection, OptionalExtension};

use crate::error::SqliteResult;

/// Run the idempotent statements `create`, which create `objects`.
///
/// `objects` holds the kind and the name of each index or trigger. An older
/// file can hold one whose stored SQL lacks `marker`. `CREATE ... IF NOT
/// EXISTS` would keep it, so this function drops it first. The drop and the
/// create share one transaction, so no append of another connection misses a
/// trigger.
///
/// # Errors
///
/// Returns a persistence error if a statement fails.
pub fn create_or_replace(
    conn: &Connection,
    objects: &[(&str, &str)],
    marker: &str,
    create: &[&str],
) -> SqliteResult<()> {
    let mut stale = Vec::new();
    for (kind, name) in objects {
        let old: bool = conn
            .prepare_cached(
                "SELECT EXISTS (SELECT 1 FROM sqlite_schema \
                 WHERE type = ?1 AND name = ?2 AND instr(sql, ?3) = 0)",
            )?
            .query_row([kind, name, &marker], |row| row.get(0))?;
        if old {
            stale.push(format!("DROP {kind} IF EXISTS {name};"));
        }
    }
    if stale.is_empty() {
        for sql in create {
            conn.execute_batch(sql)?;
        }
        return Ok(());
    }
    let tx = conn.unchecked_transaction()?;
    for sql in stale
        .iter()
        .map(String::as_str)
        .chain(create.iter().copied())
    {
        tx.execute_batch(sql)?;
    }
    tx.commit()?;
    Ok(())
}

/// Bring an existing database file up to the current [`SCHEMA`] shape by adding
/// any columns introduced after it was created.
///
/// [`SqliteRuntime::open`](crate::SqliteRuntime::open) runs it right after the
/// idempotent `CREATE TABLE IF NOT EXISTS` batch. That batch leaves an existing
/// table with its *original* column set. A database created before a column was
/// added would lack it. A fresh `INSERT` that lists the new column would then fail
/// with "no such column".
///
/// This step is the backend's minimal, forward-only migration. It is **additive**:
/// it adds columns and indexes, and never drops or renames. It is **idempotent**:
/// each column is added only when absent, so it is safe to run on every open, a
/// fresh database included. It keeps every existing row. The one row update is
/// the issue #2028 back-fill, which only sets a NULL key.
///
/// Current migrations:
/// - **issue #2024** — `harvest_tasks.heartbeat_details` and
///   `harvest_tasks.last_error`. Both are nullable, so an old row is valid.
/// - **worker sessions** — `harvest_tasks.session_id`, `session_worker_id`
///   and `schedule_to_start_at`. Each is nullable, so an old row is an
///   ordinary task. The `harvest_sessions` table is new, so the base
///   [`SCHEMA`] adds it.
/// - **issue #3016** — `harvest_tasks.reclaims`, the count of reclaims of a
///   task. It defaults to 0, so an old row has no counted reclaim.
/// - **activity dispatch options** — `harvest_tasks.heartbeat_timeout_ms`,
///   `schedule_to_start_ms`, `concurrency_key`, `concurrency_cap`,
///   `rate_limit_key`, `required_capabilities`, `parked` and `rate_deferred`.
///   Each is nullable or defaults to 0, so an old row has no dispatch option. The index of the
///   `RUNNING` rows of a concurrency key is built here, after its column. The
///   bucket table is new, so the base [`SCHEMA`] adds it.
/// - **issue #2026** — `harvest_executions.parent_exec_id` and
///   `parent_close_policy` link a child to its parent. `harvest_signals.idempotency_key`
///   holds the dedup key of an external signal. All are nullable. Their indexes
///   are built here, after the columns exist.
/// - **issue #1068** — `harvest_tasks.schedule_to_close_at` (the frozen absolute
///   total-deadline column) and `harvest_tasks.defaults_frozen` (the
///   resolved-defaults flag). Both are nullable/defaulted, so a pre-#1068 row is
///   valid unchanged and is treated as "defaults not yet frozen" (its next claim
///   resolves and freezes them).
/// - **issue #2021** — `harvest_executions.cancel_reason`, the stored cooperative
///   cancel request, and `cancel_from_seq`, the history length at the request.
///   Both are nullable, so an old row has no pending cancel.
/// - **issue #2027** — `harvest_executions.started_at`, `closed_at`,
///   `search_attrs` and `memo`. All four are nullable. An old row has no start
///   time, no close time, no search attributes and no memo.
/// - **issue #2028** — `harvest_signals.idempotency_key` and its partial unique
///   index on `(exec_id, idempotency_key)`. The index is built here, because the
///   base [`SCHEMA`] runs before an old table has the column. When the column is
///   new, each promise settlement takes its name as its key (see
///   [`back_fill_promise_keys`]). One transaction holds the column, the index and
///   the back-fill, so a crash cannot leave the column without the back-fill.
/// - **issue #2029** — `harvest_executions.execution_timeout_ms`, `deadline_at`,
///   `start_at`, `workflow_attempt`, `retry_policy_json`, `retry_of_exec_id` and
///   `local_retry_at`.
///   Each is nullable or has a default, so an old row has no timeout and no
///   retry. The mutex tables are new, so `CREATE TABLE IF NOT EXISTS` adds them.
/// - **issue #2031** — `harvest_executions.schedule_name` and two indexes.
///   One counts the active runs of a schedule. The other holds the close
///   time that retention reads. The column is nullable, so an old row is not
///   a scheduled run. The indexes are built here, because the base
///   [`SCHEMA`] runs before an old table has the columns.
/// - **issue #2951** — `idx_harvest_executions_type_state`. The active-run
///   count of a schedule seeks on it by type and state. It is built with the
///   schedule index.
/// - **issue #796** — `idx_harvest_executions_canary`, the partial index of
///   the canary runs. It is built after the close time column exists.
/// - **issue #2390** — `harvest_schedules.code_json`, the code value of a
///   schedule. It is nullable. The next upsert of an old row fills it, and an
///   override of a row without it is refused. The override table is new, so
///   the base [`SCHEMA`] adds it.
/// - **issue #2275** — the `harvest_llm_ledger` table and its index. Both are
///   new, so the base [`SCHEMA`] adds them to an older file.
/// - **issue #3072** — the three write ledger tables, their indexes and their
///   guards. All are new, so the base [`SCHEMA`] adds them to an older file.
/// - **the `OpenRouter` alias** — the model check of `harvest_llm_ledger` now
///   accepts `~`. `CREATE TABLE IF NOT EXISTS` keeps the old check of an
///   older file, so this step rebuilds that table. The rows and the index
///   come over unchanged.
/// - **workflow pause** — `harvest_executions.paused_at`, `pause_reason` and
///   `pause_actor`. Each is nullable, so an old row is not paused.
/// - **workflow reset** — `harvest_executions.start_source` and
///   `start_source_ref`. Each is nullable, so an old row is an ordinary
///   start.
/// - **schedule origin** — `harvest_executions.schedule_origin` and
///   `scheduled_for`. Each is nullable, so an old row has no origin.
/// - **schedule fields** — the tick state columns of `harvest_schedules`.
///   Each is nullable or has a default, so an old row is a plain schedule.
///   The decision and calendar tables are new, so the base [`SCHEMA`] adds
///   them. The built-in calendars are seeded once.
/// - **workflow rerun** — `idx_harvest_executions_retry_of`, a partial index
///   on `retry_of_exec_id`. The column comes from issue #2029.
/// - **bucket admin** — the override, create, update, baseline and
///   registration columns of `harvest_rate_limit_buckets`, and the last four
///   of them on `harvest_start_throttle_buckets`. Each is nullable, so an old
///   row has no override and no operator baseline.
/// - **admission gates** — the `harvest_admission_gates` table and its
///   index. Both are new, so the base [`SCHEMA`] adds them to an older file.
/// - **triage and legal hold** — `harvest_executions.owner`, `severity`,
///   `triage_note` and the four `legal_hold_*` columns. Each is nullable, so
///   an old row has no tags and no hold.
/// - **payload store** — `harvest_tasks.result_writer`. It defaults to 0, so
///   an old row writes its result inline. The `harvest_payload_refs` table
///   is new, so the base [`SCHEMA`] adds it.
/// - **workflow SLA** — `harvest_executions.sla_ms`, `sla_deadline_at`,
///   `sla_breached` and `sla_breached_at`. Each is nullable or defaults to
///   0, so an old row has no SLA and no breach. The partial index of the
///   breach scan is built here, after the columns.
/// - **start marker** — `harvest_executions.start_pending`. It defaults to
///   0, so an open run of an older file records no second start. The
///   upgrade sets it on each open run whose history holds one event. So a
///   run that the old runtime never drove still records its start.
/// - **issue #1977** — `harvest_executions.tenant`, the verified tenant of a
///   run. It is nullable, so an old row has no tenant. A tenant start then
///   counts the row as a run of another tenant, as on Postgres.
/// - **chain lifetime cap** — `harvest_executions.chain_execution_timeout_ms`
///   and `chain_deadline_at`. Each is nullable, so an old row has no chain
///   cap and no chain deadline.
/// - **completion triggers and callbacks** — `harvest_executions.completion_callbacks`,
///   the per-run callback targets. It is nullable, so an old run has only the
///   builder defaults. The four completion tables are new, so the base
///   [`SCHEMA`] adds them.
/// - **replay-divergence block** — `harvest_executions.nd_blocked_at`,
///   `nd_block_reason` and `nd_block_count`. Each is nullable or defaults to
///   0, so an old row is not blocked.
/// - **context headers** — `harvest_executions.context_headers`. It is
///   nullable, so an old run has no headers.
/// - **inbox applied target** — `harvest_inbox_applied.target`. It is
///   nullable, so an old row has no target, and an erasure leaves it as it
///   is. Retention removes such a row once the inbox of the control
///   database no longer holds it.
/// - **remote tasks** — `harvest_tasks.remote_at`, the publish time of a
///   task that another process runs, and `remote_started_at`, the time
///   that the file admitted its start. Both are nullable, so an old row
///   runs inline. `max_result_bytes` is the frozen result cap of a task. It
///   is nullable, so an old row takes the cap of the registry.
///   `remote_attempt_recorded` marks a remote claim whose attempt metrics a
///   driver recorded. It defaults to 0, so a claim in flight in an old file
///   records once. The partial index `idx_harvest_tasks_remote_running` holds
///   the remote tasks in flight. The claim and the publish seek the run
///   index, so a queue index has no use.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if a column probe,
/// an `ALTER TABLE`, the index build or the back-fill fails.
pub fn migrate(conn: &Connection) -> SqliteResult<()> {
    // issue #1068: freeze resolved activity defaults onto the task row.
    add_column_if_absent(
        conn,
        "harvest_tasks",
        "schedule_to_close_at",
        "ALTER TABLE harvest_tasks ADD COLUMN schedule_to_close_at INTEGER",
    )?;
    add_column_if_absent(
        conn,
        "harvest_tasks",
        "defaults_frozen",
        "ALTER TABLE harvest_tasks ADD COLUMN defaults_frozen INTEGER NOT NULL DEFAULT 0",
    )?;
    // issue #2024: the heartbeat checkpoint and the previous attempt's error.
    add_column_if_absent(
        conn,
        "harvest_tasks",
        "heartbeat_details",
        "ALTER TABLE harvest_tasks ADD COLUMN heartbeat_details TEXT",
    )?;
    add_column_if_absent(
        conn,
        "harvest_tasks",
        "last_error",
        "ALTER TABLE harvest_tasks ADD COLUMN last_error TEXT",
    )?;
    add_session_task_columns(conn)?;
    add_dispatch_task_columns(conn)?;
    // issue #3016: the reclaim count that `earlier_starts` reads.
    add_column_if_absent(
        conn,
        "harvest_tasks",
        "reclaims",
        "ALTER TABLE harvest_tasks ADD COLUMN reclaims INTEGER NOT NULL DEFAULT 0",
    )?;
    // issue #2021: store a cooperative cancel request until the seal.
    for (column, ddl) in [("cancel_reason", "TEXT"), ("cancel_from_seq", "INTEGER")] {
        add_column_if_absent(
            conn,
            "harvest_executions",
            column,
            &format!("ALTER TABLE harvest_executions ADD COLUMN {column} {ddl}"),
        )?;
    }
    // issue #2026: the parent link of a child run.
    for column in ["parent_exec_id", "parent_close_policy"] {
        add_column_if_absent(
            conn,
            "harvest_executions",
            column,
            &format!("ALTER TABLE harvest_executions ADD COLUMN {column} TEXT"),
        )?;
    }
    // issue #2027: the columns that list and describe read.
    for (column, sql) in [
        (
            "started_at",
            "ALTER TABLE harvest_executions ADD COLUMN started_at INTEGER",
        ),
        (
            "closed_at",
            "ALTER TABLE harvest_executions ADD COLUMN closed_at INTEGER",
        ),
        (
            "search_attrs",
            "ALTER TABLE harvest_executions ADD COLUMN search_attrs TEXT",
        ),
        (
            "memo",
            "ALTER TABLE harvest_executions ADD COLUMN memo TEXT",
        ),
    ] {
        add_column_if_absent(conn, "harvest_executions", column, sql)?;
    }
    add_run_config_columns(conn)?;
    // issues #2031 and #2951: the schedule of a run, and the indexes that
    // schedules and retention read.
    add_column_if_absent(
        conn,
        "harvest_executions",
        "schedule_name",
        "ALTER TABLE harvest_executions ADD COLUMN schedule_name TEXT",
    )?;
    conn.execute_batch(SCHEDULE_AND_RETENTION_INDEXES)?;
    conn.execute_batch(CANARY_INDEX)?;
    add_admission_keys(conn)?;
    add_recorded_at(conn)?;
    add_schedule_code(conn)?;
    seed_calendars(conn)?;
    add_signal_key(conn)?;
    add_pause_columns(conn)?;
    add_bucket_admin_columns(conn)?;
    add_start_source_columns(conn)?;
    add_schedule_origin_columns(conn)?;
    add_triage_hold_columns(conn)?;
    add_sla_columns(conn)?;
    add_start_marker(conn)?;
    add_tenant_column(conn)?;
    add_chain_columns(conn)?;
    add_completion_callbacks(conn)?;
    add_nd_block_columns(conn)?;
    add_context_headers(conn)?;
    add_queue_name(conn)?;
    add_assigned_build(conn)?;
    add_inbox_applied_target(conn)?;
    add_remote_tasks(conn)?;
    add_frozen_columns(conn).and_then(|()| add_batch_awaiting_shards(conn))?;
    widen_ledger_model_check(conn).and_then(|()| add_row_marks(conn))
}

/// Add the slots that have not taken a batch job to an older file. An old
/// job waits for no slot, so its merged status reads as before.
fn add_batch_awaiting_shards(conn: &Connection) -> SqliteResult<()> {
    if !table_exists(conn, "harvest_batch_jobs")? {
        return Ok(());
    }
    add_column_if_absent(
        conn,
        "harvest_batch_jobs",
        "awaiting_shards",
        "ALTER TABLE harvest_batch_jobs ADD COLUMN awaiting_shards TEXT",
    )?;
    Ok(())
}

/// Add the row change count and its triggers to a file. See [`ROW_MARKS`].
fn add_row_marks(conn: &Connection) -> SqliteResult<()> {
    conn.execute_batch(ROW_MARKS)?;
    Ok(())
}

/// The count of the run row changes that append no event.
///
/// A triage change and a search attribute upsert append no event. The
/// `TEMP` notes of the writer reach its own process only. So these
/// triggers add one to `harvest_row_marks.seq` at each such change, and a
/// change stream of a sibling process reads the count. The triggers fire on
/// the changes that the `TEMP` notes record, with the same conditions. The
/// table has one row, so a read costs one lookup.
const ROW_MARKS: &str = "\
CREATE TABLE IF NOT EXISTS harvest_row_marks (
    id  INTEGER PRIMARY KEY CHECK (id = 1),
    seq INTEGER NOT NULL
);
INSERT OR IGNORE INTO harvest_row_marks (id, seq) VALUES (1, 0);
CREATE TRIGGER IF NOT EXISTS harvest_row_marks_triage_trg
AFTER UPDATE OF owner, severity, triage_note ON harvest_executions
WHEN OLD.owner IS NOT NEW.owner
    OR OLD.severity IS NOT NEW.severity
    OR OLD.triage_note IS NOT NEW.triage_note
BEGIN
    UPDATE harvest_row_marks SET seq = seq + 1 WHERE id = 1;
END;
CREATE TRIGGER IF NOT EXISTS harvest_row_marks_attrs_trg
AFTER UPDATE OF search_attrs ON harvest_executions
BEGIN
    UPDATE harvest_row_marks SET seq = seq + 1 WHERE id = 1;
END;";

/// Add each column of a frozen remote value to an older file.
fn add_frozen_columns(conn: &Connection) -> SqliteResult<()> {
    add_frozen_quota(conn)?;
    add_claim_order_columns(conn)?;
    add_frozen_target(conn)
}

/// Add the frozen target type of an outbox row to an older file. An old
/// row has none, so its relay reads the registry of the driver. A file with
/// no outbox table gets the column with the table.
fn add_frozen_target(conn: &Connection) -> SqliteResult<()> {
    if !table_exists(conn, "harvest_completion_trigger_outbox")? {
        return Ok(());
    }
    add_column_if_absent(
        conn,
        "harvest_completion_trigger_outbox",
        "frozen_target_json",
        "ALTER TABLE harvest_completion_trigger_outbox ADD COLUMN frozen_target_json TEXT",
    )?;
    // An old row waits for no type, so its relay starts it as before.
    add_column_if_absent(
        conn,
        "harvest_completion_trigger_outbox",
        "awaits_type",
        "ALTER TABLE harvest_completion_trigger_outbox \
         ADD COLUMN awaits_type INTEGER NOT NULL DEFAULT 0",
    )?;
    Ok(())
}

/// Add the frozen quota of a run to an older file. An old row has none, so
/// its remote starts read the registry of the driver.
fn add_frozen_quota(conn: &Connection) -> SqliteResult<()> {
    add_column_if_absent(
        conn,
        "harvest_executions",
        "frozen_quota_json",
        "ALTER TABLE harvest_executions ADD COLUMN frozen_quota_json TEXT",
    )?;
    Ok(())
}

/// Add the priority and the fairness key of a run, and the priority of a
/// task, to an older file. An old row has priority 0 and no key, as a
/// Postgres row from before the columns has.
fn add_claim_order_columns(conn: &Connection) -> SqliteResult<()> {
    add_column_if_absent(
        conn,
        "harvest_executions",
        "priority",
        "ALTER TABLE harvest_executions ADD COLUMN priority INTEGER NOT NULL DEFAULT 0",
    )?;
    add_column_if_absent(
        conn,
        "harvest_executions",
        "fairness_key",
        "ALTER TABLE harvest_executions ADD COLUMN fairness_key TEXT",
    )?;
    add_column_if_absent(
        conn,
        "harvest_tasks",
        "priority",
        "ALTER TABLE harvest_tasks ADD COLUMN priority INTEGER NOT NULL DEFAULT 0",
    )?;
    Ok(())
}

/// Add the remote mark, the remote start, the frozen result cap and the
/// recorded attempt mark of a task to an older file. Then add the partial
/// index of the remote tasks in flight. An old row runs inline, and has no
/// frozen result cap.
fn add_remote_tasks(conn: &Connection) -> SqliteResult<()> {
    add_column_if_absent(
        conn,
        "harvest_tasks",
        "remote_at",
        "ALTER TABLE harvest_tasks ADD COLUMN remote_at INTEGER",
    )?;
    add_column_if_absent(
        conn,
        "harvest_tasks",
        "remote_started_at",
        "ALTER TABLE harvest_tasks ADD COLUMN remote_started_at INTEGER",
    )?;
    add_column_if_absent(
        conn,
        "harvest_tasks",
        "max_result_bytes",
        "ALTER TABLE harvest_tasks ADD COLUMN max_result_bytes INTEGER",
    )?;
    add_column_if_absent(
        conn,
        "harvest_tasks",
        "remote_attempt_recorded",
        "ALTER TABLE harvest_tasks \
         ADD COLUMN remote_attempt_recorded INTEGER NOT NULL DEFAULT 0",
    )?;
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_harvest_tasks_remote_running \
         ON harvest_tasks (seq) WHERE state = 'RUNNING' AND remote_at IS NOT NULL;",
    )?;
    Ok(())
}

/// Add the verified tenant of a run to an older file. An old row has no
/// tenant.
fn add_tenant_column(conn: &Connection) -> SqliteResult<()> {
    add_column_if_absent(
        conn,
        "harvest_executions",
        "tenant",
        "ALTER TABLE harvest_executions ADD COLUMN tenant TEXT",
    )?;
    Ok(())
}

/// Add the target run of an applied inbox row to an older file, and the
/// indexes that erasure and retention read. An old row has no target. A
/// connection with no applied set, as in a migration test, changes nothing.
fn add_inbox_applied_target(conn: &Connection) -> SqliteResult<()> {
    let has_table: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master \
           WHERE type = 'table' AND name = 'harvest_inbox_applied')",
        [],
        |row| row.get(0),
    )?;
    if !has_table {
        return Ok(());
    }
    add_column_if_absent(
        conn,
        "harvest_inbox_applied",
        "target",
        "ALTER TABLE harvest_inbox_applied ADD COLUMN target TEXT",
    )?;
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_harvest_inbox_applied_target \
           ON harvest_inbox_applied (target) WHERE target IS NOT NULL; \
         CREATE INDEX IF NOT EXISTS idx_harvest_inbox_applied_at \
           ON harvest_inbox_applied (applied_at);",
    )?;
    Ok(())
}

/// Add the ambient context headers of a run to an older file. An old run
/// has no headers.
fn add_context_headers(conn: &Connection) -> SqliteResult<()> {
    add_column_if_absent(
        conn,
        "harvest_executions",
        "context_headers",
        "ALTER TABLE harvest_executions ADD COLUMN context_headers TEXT",
    )?;
    Ok(())
}

/// Add the task queue of a run to an older file. An old run reads
/// `default`, the Postgres column default.
fn add_queue_name(conn: &Connection) -> SqliteResult<()> {
    add_column_if_absent(
        conn,
        "harvest_executions",
        "queue_name",
        "ALTER TABLE harvest_executions ADD COLUMN queue_name TEXT NOT NULL DEFAULT 'default'",
    )?;
    Ok(())
}

/// Add the worker build of a run to an older file. An old run reads NULL,
/// so any build runs it, as a Postgres run from before build routing.
///
/// The index serves the step counts of the ramp guard, as the Postgres
/// `idx_harvest_we_ramp_guard_outcome` does. It needs the queue column, so
/// it comes after that column too.
fn add_assigned_build(conn: &Connection) -> SqliteResult<()> {
    add_column_if_absent(
        conn,
        "harvest_executions",
        "assigned_build_id",
        "ALTER TABLE harvest_executions ADD COLUMN assigned_build_id TEXT",
    )?;
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_harvest_executions_ramp_guard \
         ON harvest_executions (queue_name, assigned_build_id, started_at)",
    )?;
    Ok(())
}

/// Add the replay-divergence block of a run to an older file. An old row
/// is not blocked.
fn add_nd_block_columns(conn: &Connection) -> SqliteResult<()> {
    for (column, ddl) in [
        ("nd_blocked_at", "INTEGER"),
        ("nd_block_reason", "TEXT"),
        ("nd_block_count", "INTEGER NOT NULL DEFAULT 0"),
    ] {
        add_column_if_absent(
            conn,
            "harvest_executions",
            column,
            &format!("ALTER TABLE harvest_executions ADD COLUMN {column} {ddl}"),
        )?;
    }
    Ok(())
}

/// Add the per-run callback targets to an older file. An old run has only
/// the builder defaults.
fn add_completion_callbacks(conn: &Connection) -> SqliteResult<()> {
    add_column_if_absent(
        conn,
        "harvest_executions",
        "completion_callbacks",
        "ALTER TABLE harvest_executions ADD COLUMN completion_callbacks TEXT",
    )?;
    Ok(())
}

/// Add the chain lifetime cap of a run to an older file. An old row has no
/// chain cap and no chain deadline.
fn add_chain_columns(conn: &Connection) -> SqliteResult<()> {
    for column in ["chain_execution_timeout_ms", "chain_deadline_at"] {
        add_column_if_absent(
            conn,
            "harvest_executions",
            column,
            &format!("ALTER TABLE harvest_executions ADD COLUMN {column} INTEGER"),
        )?;
    }
    Ok(())
}

/// Add the start marker of the start metric to an older file.
///
/// An old row reads 0, so an open run that the old runtime counted records
/// no second start. The old runtime counted a run at its first drive, while
/// its history held only `WorkflowStarted`. So the upgrade sets the marker
/// on each open run with one event, and that run counts its start once.
///
/// A run with one event that waits for a signal was counted already. It can
/// count once more, as a restart of the old runtime counted it again. The
/// back-fill runs only when this call adds the column, so a reopen never
/// sets the marker again.
fn add_start_marker(conn: &Connection) -> SqliteResult<()> {
    let added = add_column_if_absent(
        conn,
        "harvest_executions",
        "start_pending",
        "ALTER TABLE harvest_executions ADD COLUMN start_pending INTEGER NOT NULL DEFAULT 0",
    )?;
    let has_events: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master \
           WHERE type = 'table' AND name = 'harvest_events')",
        [],
        |row| row.get(0),
    )?;
    if added && has_events {
        conn.execute(
            "UPDATE harvest_executions SET start_pending = 1 \
             WHERE state = 'RUNNING' \
               AND (SELECT count(*) FROM harvest_events e \
                    WHERE e.exec_id = harvest_executions.exec_id) = 1",
            [],
        )?;
    }
    Ok(())
}

/// Add the soft SLA of a run to an older file, and the index that the
/// breach scan reads. An old row has no budget, no deadline and no breach.
/// The index is built here, because the base [`SCHEMA`] runs before an old
/// table has the columns.
fn add_sla_columns(conn: &Connection) -> SqliteResult<()> {
    for (column, ddl) in [
        ("sla_ms", "INTEGER"),
        ("sla_deadline_at", "INTEGER"),
        ("sla_breached", "INTEGER NOT NULL DEFAULT 0"),
        ("sla_breached_at", "INTEGER"),
    ] {
        add_column_if_absent(
            conn,
            "harvest_executions",
            column,
            &format!("ALTER TABLE harvest_executions ADD COLUMN {column} {ddl}"),
        )?;
    }
    conn.execute_batch(crate::sla::SLA_INDEX)?;
    Ok(())
}

/// Add the execution timeout and the workflow retry of issue #2029 to an
/// older file, and the index of the retry of a run.
fn add_run_config_columns(conn: &Connection) -> SqliteResult<()> {
    for (column, ddl) in [
        ("execution_timeout_ms", "INTEGER"),
        ("deadline_at", "INTEGER"),
        ("start_at", "INTEGER"),
        ("workflow_attempt", "INTEGER NOT NULL DEFAULT 1"),
        ("retry_policy_json", "TEXT"),
        ("retry_of_exec_id", "TEXT"),
        ("local_retry_at", "INTEGER"),
    ] {
        add_column_if_absent(
            conn,
            "harvest_executions",
            column,
            &format!("ALTER TABLE harvest_executions ADD COLUMN {column} {ddl}"),
        )?;
    }
    conn.execute_batch(RETRY_OF_INDEX)?;
    Ok(())
}

/// The index of the workflow retry of a run. A rerun reads it to refuse a
/// failed source that a retry continues. It is partial, so a run that is not
/// a retry costs nothing in it.
const RETRY_OF_INDEX: &str = "\
    CREATE INDEX IF NOT EXISTS idx_harvest_executions_retry_of \
        ON harvest_executions (retry_of_exec_id) WHERE retry_of_exec_id IS NOT NULL;";

/// Add the triage tags and the legal hold of a run to an older file. An
/// old row reads NULL in each, so it has no tags and no hold.
fn add_triage_hold_columns(conn: &Connection) -> SqliteResult<()> {
    for (column, ddl) in [
        ("owner", "TEXT"),
        ("severity", "TEXT"),
        ("triage_note", "TEXT"),
        ("legal_hold_set_at", "INTEGER"),
        ("legal_hold_until", "INTEGER"),
        ("legal_hold_reason", "TEXT"),
        ("legal_hold_actor", "TEXT"),
    ] {
        add_column_if_absent(
            conn,
            "harvest_executions",
            column,
            &format!("ALTER TABLE harvest_executions ADD COLUMN {column} {ddl}"),
        )?;
    }
    Ok(())
}

/// Add the three pause columns of a run to an older file. An old row reads
/// NULL in each, so it is not paused.
fn add_pause_columns(conn: &Connection) -> SqliteResult<()> {
    for (column, ddl) in [
        ("paused_at", "INTEGER"),
        ("pause_reason", "TEXT"),
        ("pause_actor", "TEXT"),
    ] {
        add_column_if_absent(
            conn,
            "harvest_executions",
            column,
            &format!("ALTER TABLE harvest_executions ADD COLUMN {column} {ddl}"),
        )?;
    }
    Ok(())
}

/// Add the operator columns of the token buckets to an older file. An old
/// row reads NULL in each column, so it has no override and no baseline.
///
/// A file opened by `SqliteRuntime::open` always has both tables, because
/// the base [`SCHEMA`] creates them first. A bare older file may not.
fn add_bucket_admin_columns(conn: &Connection) -> SqliteResult<()> {
    if !table_exists(conn, "harvest_rate_limit_buckets")?
        || !table_exists(conn, "harvest_start_throttle_buckets")?
    {
        return Ok(());
    }
    for (column, ddl) in [
        ("override_refill_rate", "REAL"),
        ("override_burst", "REAL"),
        ("override_expires_at", "INTEGER"),
        ("created_at", "INTEGER"),
        ("updated_at", "INTEGER"),
        ("baseline_set_at", "INTEGER"),
        ("last_registered_at", "INTEGER"),
    ] {
        add_column_if_absent(
            conn,
            "harvest_rate_limit_buckets",
            column,
            &format!("ALTER TABLE harvest_rate_limit_buckets ADD COLUMN {column} {ddl}"),
        )?;
    }
    for column in [
        "created_at",
        "updated_at",
        "baseline_set_at",
        "last_registered_at",
    ] {
        add_column_if_absent(
            conn,
            "harvest_start_throttle_buckets",
            column,
            &format!("ALTER TABLE harvest_start_throttle_buckets ADD COLUMN {column} INTEGER"),
        )?;
    }
    Ok(())
}

/// True iff the file has the table `name`.
fn table_exists(conn: &Connection, name: &str) -> SqliteResult<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        [name],
        |row| row.get(0),
    )?)
}

/// Add the start provenance of a run to an older file. An old row reads
/// NULL in each column, so it is an ordinary start.
fn add_start_source_columns(conn: &Connection) -> SqliteResult<()> {
    for column in ["start_source", "start_source_ref"] {
        add_column_if_absent(
            conn,
            "harvest_executions",
            column,
            &format!("ALTER TABLE harvest_executions ADD COLUMN {column} TEXT"),
        )?;
    }
    conn.execute_batch(FORK_SOURCE_INDEX)?;
    Ok(())
}

/// The index of the forks of a run. Retention walks it down a fork lineage
/// to keep each run that an open recorded fork reads. It is partial, so a
/// run that is not a fork costs nothing in it.
const FORK_SOURCE_INDEX: &str = "\
    CREATE INDEX IF NOT EXISTS idx_harvest_executions_fork_source \
        ON harvest_executions (start_source_ref) WHERE start_source = 'fork';";

/// Add the schedule origin and slot of a run to an older file. An old row
/// reads NULL in each, as a Postgres row from before the origin column does.
fn add_schedule_origin_columns(conn: &Connection) -> SqliteResult<()> {
    for (column, ddl) in [("schedule_origin", "TEXT"), ("scheduled_for", "INTEGER")] {
        add_column_if_absent(
            conn,
            "harvest_executions",
            column,
            &format!("ALTER TABLE harvest_executions ADD COLUMN {column} {ddl}"),
        )?;
    }
    Ok(())
}

/// Add the admission keys of a run, and their indexes, to an older file.
///
/// A run stores its concurrency and quota keys, so an admission counts the
/// open runs of a key. It stores the concurrency limit of its type too.
fn add_admission_keys(conn: &Connection) -> SqliteResult<()> {
    for column in ["concurrency_key", "quota_key"] {
        add_column_if_absent(
            conn,
            "harvest_executions",
            column,
            &format!("ALTER TABLE harvest_executions ADD COLUMN {column} TEXT"),
        )?;
    }
    add_column_if_absent(
        conn,
        "harvest_executions",
        "concurrency_limit",
        "ALTER TABLE harvest_executions ADD COLUMN concurrency_limit INTEGER",
    )?;
    conn.execute_batch(ADMISSION_KEY_INDEXES)?;
    Ok(())
}

/// The model check that [`SCHEMA`] holds today. A ledger table without it
/// predates the `~` of an `OpenRouter` alias.
const LEDGER_MODEL_CHECK: &str = "'*[^A-Za-z0-9._:/@+~-]*'";

/// Rebuild an older `harvest_llm_ledger` whose model check refuses `~`.
///
/// SQLite cannot change a `CHECK` in place. So the step renames the old
/// table, creates the new one from the same DDL as [`SCHEMA`], copies each
/// row and drops the old table. One transaction holds all of it, so a crash
/// leaves the old table as it was. The new check accepts every id that the
/// old check accepted, so the copy cannot fail on a check.
fn widen_ledger_model_check(conn: &Connection) -> SqliteResult<()> {
    let sql: Option<String> = conn
        .query_row(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'harvest_llm_ledger'",
            [],
            |row| row.get(0),
        )
        .optional()?;
    if sql.is_none_or(|sql| sql.contains(LEDGER_MODEL_CHECK)) {
        return Ok(());
    }
    let tx = conn.unchecked_transaction()?;
    // The index moves with a renamed table and keeps its name. Drop it, so
    // the DDL can build it on the new table.
    tx.execute_batch(
        "DROP INDEX IF EXISTS idx_harvest_llm_ledger_recorded_at; \
         ALTER TABLE harvest_llm_ledger RENAME TO harvest_llm_ledger_narrow;",
    )?;
    tx.execute_batch(llm_ledger_ddl!())?;
    tx.execute_batch(
        "INSERT INTO harvest_llm_ledger (exec_id, event_seq, call_index, activity_name, model, \
           input_tokens, output_tokens, cost_usd_micros, latency_ms, recorded_at) \
         SELECT exec_id, event_seq, call_index, activity_name, model, input_tokens, \
           output_tokens, cost_usd_micros, latency_ms, recorded_at \
         FROM harvest_llm_ledger_narrow; \
         DROP TABLE harvest_llm_ledger_narrow;",
    )?;
    tx.commit()?;
    Ok(())
}

/// Issue #2489: the append time that the history page reports.
///
/// A file opened by `SqliteRuntime::open` always has the table, because the
/// base [`SCHEMA`] creates it first. A bare older file may not.
fn add_recorded_at(conn: &Connection) -> SqliteResult<()> {
    let has_events: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master \
           WHERE type = 'table' AND name = 'harvest_events')",
        [],
        |row| row.get(0),
    )?;
    if has_events {
        add_column_if_absent(
            conn,
            "harvest_events",
            "recorded_at",
            "ALTER TABLE harvest_events ADD COLUMN recorded_at INTEGER",
        )?;
    }
    Ok(())
}

/// The tick state columns of `harvest_schedules`, with their types. Each is
/// nullable or has a default, so an old row is a plain schedule.
const SCHEDULE_STATE_COLUMNS: &[(&str, &str)] = &[
    ("effective_json", "TEXT"),
    ("buffered_runs_json", "TEXT NOT NULL DEFAULT '[]'"),
    ("runs_started", "INTEGER NOT NULL DEFAULT 0"),
    ("exhausted_at", "INTEGER"),
    ("exhausted_reason", "TEXT"),
    ("consecutive_failure_count", "INTEGER NOT NULL DEFAULT 0"),
    ("auto_paused_at", "INTEGER"),
    ("due_at", "INTEGER"),
    ("last_catchup_dropped", "INTEGER NOT NULL DEFAULT 0"),
    ("last_catchup_at", "INTEGER"),
];

/// Seed the built-in calendars and their dates, as the Postgres migration
/// does. `INSERT OR IGNORE` keeps the rows and dates that exist, so an
/// operator edit of a built-in calendar survives each open. A bare older
/// file has no calendar table, so it gets no seed.
fn seed_calendars(conn: &Connection) -> SqliteResult<()> {
    use autumn_harvest::calendar::{NYSE_HOLIDAYS_2025_2026, US_FEDERAL_HOLIDAYS_2025_2026};
    let has_calendars: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master \
           WHERE type = 'table' AND name = 'harvest_calendars')",
        [],
        |row| row.get(0),
    )?;
    if !has_calendars {
        return Ok(());
    }
    let now = jiff::Timestamp::now().as_millisecond();
    let calendars: [(&str, &str, &[&str]); 3] = [
        ("weekends-off", "Excludes Saturdays and Sundays", &[]),
        (
            "us-federal-holidays",
            "US federal public holidays (observed dates, 2025-2026)",
            US_FEDERAL_HOLIDAYS_2025_2026,
        ),
        (
            "nyse",
            "NYSE market holidays (2025-2026)",
            NYSE_HOLIDAYS_2025_2026,
        ),
    ];
    let tx = conn.unchecked_transaction()?;
    for (name, description, dates) in calendars {
        let added = tx
            .prepare_cached(
                "INSERT OR IGNORE INTO harvest_calendars \
                   (name, description, built_in, created_at, updated_at) \
                 VALUES (?1, ?2, 1, ?3, ?3)",
            )?
            .execute(rusqlite::params![name, description, now])?;
        // Only a new calendar takes the seed dates. An operator may have
        // removed a seed date from an existing one.
        if added == 0 {
            continue;
        }
        for date in dates {
            tx.prepare_cached(
                "INSERT OR IGNORE INTO harvest_calendar_exclusions \
                   (calendar_name, excluded_date) VALUES (?1, ?2)",
            )?
            .execute([name, date])?;
        }
    }
    tx.commit()?;
    Ok(())
}

/// Issue #2390: the code value of a schedule, which an override merges over.
///
/// A file opened by `SqliteRuntime::open` always has the table, because the
/// base [`SCHEMA`] creates it first. A bare older file may not.
fn add_schedule_code(conn: &Connection) -> SqliteResult<()> {
    let has_schedules: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master \
           WHERE type = 'table' AND name = 'harvest_schedules')",
        [],
        |row| row.get(0),
    )?;
    if has_schedules {
        add_column_if_absent(
            conn,
            "harvest_schedules",
            "code_json",
            "ALTER TABLE harvest_schedules ADD COLUMN code_json TEXT",
        )?;
        // Issue #2471: the reason of a pause, as on Postgres.
        add_column_if_absent(
            conn,
            "harvest_schedules",
            "pause_reason",
            "ALTER TABLE harvest_schedules ADD COLUMN pause_reason TEXT",
        )?;
        // The schedule fields: the effective value and the tick state.
        for (column, ddl) in SCHEDULE_STATE_COLUMNS {
            add_column_if_absent(
                conn,
                "harvest_schedules",
                column,
                &format!("ALTER TABLE harvest_schedules ADD COLUMN {column} {ddl}"),
            )?;
        }
    }
    Ok(())
}

/// Issue #2028: the signal idempotency key. The back-fill runs only when the
/// column is new. So the column, the index and the back-fill share one
/// transaction: a crash after the column must not skip the back-fill.
fn add_signal_key(conn: &Connection) -> SqliteResult<()> {
    let tx = conn.unchecked_transaction()?;
    let key_added = add_column_if_absent(
        &tx,
        "harvest_signals",
        "idempotency_key",
        "ALTER TABLE harvest_signals ADD COLUMN idempotency_key TEXT",
    )?;
    // An index on a new column must follow its `ADD COLUMN`. In `SCHEMA` it
    // would fail on an old file, which still lacks the column (issue #2026).
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_harvest_executions_parent \
             ON harvest_executions (parent_exec_id);",
    )?;
    tx.execute_batch(SIGNAL_KEY_INDEX)?;
    if key_added {
        back_fill_promise_keys(&tx)?;
    }
    tx.commit()?;
    Ok(())
}

/// The `harvest_executions` indexes of issues #2031 and #2951. The first two
/// count the active runs of a schedule, by schedule name and by type. The
/// third finds the runs that retention can remove, in cursor order. The
/// schedule and the retention indexes are partial, so a row that is not
/// scheduled or not closed costs nothing in them.
const SCHEDULE_AND_RETENTION_INDEXES: &str = "\
    CREATE INDEX IF NOT EXISTS idx_harvest_executions_schedule \
        ON harvest_executions (schedule_name, state) WHERE schedule_name IS NOT NULL; \
    CREATE INDEX IF NOT EXISTS idx_harvest_executions_type_state \
        ON harvest_executions (workflow_name, state); \
    CREATE INDEX IF NOT EXISTS idx_harvest_executions_closed \
        ON harvest_executions (closed_at, exec_id) WHERE closed_at IS NOT NULL;";

/// The partial index that `GET /admin/canary` reads (issue #796). It holds
/// the canary runs only, in close order, so the read never scans user runs.
/// Its predicate names the literal prefix, as the read does. SQLite uses a
/// partial index only when the query names the same term.
const CANARY_INDEX: &str = "\
    CREATE INDEX IF NOT EXISTS idx_harvest_executions_canary \
        ON harvest_executions (closed_at DESC) \
        WHERE substr(workflow_name, 1, 22) = '__harvest_canary_probe';";

/// The indexes of the admission keys. The supersede and the quota reads
/// filter on the type and the key. A run with no key is outside each index.
const ADMISSION_KEY_INDEXES: &str = "\
    CREATE INDEX IF NOT EXISTS idx_harvest_executions_concurrency \
        ON harvest_executions (workflow_name, concurrency_key) \
        WHERE concurrency_key IS NOT NULL; \
    CREATE INDEX IF NOT EXISTS idx_harvest_executions_quota \
        ON harvest_executions (workflow_name, quota_key) WHERE quota_key IS NOT NULL;";

/// The partial unique index that enforces a signal idempotency key (issue
/// #2028). A NULL key is outside the index, so an unkeyed signal always
/// stages. It matches the Postgres `uq_harvest_signals_idem`.
const SIGNAL_KEY_INDEX: &str = "\
    CREATE UNIQUE INDEX IF NOT EXISTS uq_harvest_signals_idem \
        ON harvest_signals (exec_id, idempotency_key) \
        WHERE idempotency_key IS NOT NULL;";

/// Give each stored promise settlement its name as its key (issue #2028).
///
/// Before issue #2028, this backend deduped a settlement by its name. Now the
/// key does it, so an old settlement needs the key too. Only the first row of
/// each `(exec_id, name)` takes the key. A later duplicate keeps NULL, so the
/// unique index stays valid. A row whose run already holds the key also keeps
/// NULL, so a second run of the back-fill cannot break the index.
fn back_fill_promise_keys(conn: &Connection) -> SqliteResult<()> {
    conn.execute(
        "UPDATE harvest_signals SET idempotency_key = name \
         WHERE idempotency_key IS NULL \
           AND substr(name, 1, length(?1)) = ?1 \
           AND signal_seq = (SELECT MIN(first.signal_seq) FROM harvest_signals AS first \
                             WHERE first.exec_id = harvest_signals.exec_id \
                               AND first.name = harvest_signals.name) \
           AND NOT EXISTS (SELECT 1 FROM harvest_signals AS held \
                           WHERE held.exec_id = harvest_signals.exec_id \
                             AND held.idempotency_key = harvest_signals.name)",
        [autumn_harvest::durable_promise::PROMISE_SIGNAL_PREFIX],
    )?;
    Ok(())
}

/// Add the worker-session columns of `harvest_tasks`: the session of a
/// task, its pinned host and its start bound.
fn add_session_task_columns(conn: &Connection) -> SqliteResult<()> {
    for (column, ddl) in [
        ("session_id", "TEXT"),
        ("session_worker_id", "TEXT"),
        ("schedule_to_start_at", "INTEGER"),
    ] {
        add_column_if_absent(
            conn,
            "harvest_tasks",
            column,
            &format!("ALTER TABLE harvest_tasks ADD COLUMN {column} {ddl}"),
        )?;
    }
    Ok(())
}

/// Add the dispatch option columns of `harvest_tasks`, then two partial
/// indexes.
///
/// The first holds the `RUNNING` rows of each concurrency key. A claim counts
/// them, and the finished rows of a long history stay out of the count. The
/// second holds the parked rows, so a label change does not scan the table.
fn add_dispatch_task_columns(conn: &Connection) -> SqliteResult<()> {
    for (column, ddl) in [
        ("heartbeat_timeout_ms", "INTEGER"),
        ("schedule_to_start_ms", "INTEGER"),
        ("concurrency_key", "TEXT"),
        ("concurrency_cap", "INTEGER"),
        ("rate_limit_key", "TEXT"),
        ("required_capabilities", "TEXT"),
        ("parked", "INTEGER NOT NULL DEFAULT 0"),
        ("start_credit_ms", "INTEGER NOT NULL DEFAULT 0"),
        ("close_credit_ms", "INTEGER NOT NULL DEFAULT 0"),
        ("rate_deferred", "INTEGER NOT NULL DEFAULT 0"),
        // The result writer flag of a fan-out task.
        ("result_writer", "INTEGER NOT NULL DEFAULT 0"),
    ] {
        add_column_if_absent(
            conn,
            "harvest_tasks",
            column,
            &format!("ALTER TABLE harvest_tasks ADD COLUMN {column} {ddl}"),
        )?;
    }
    // The first index serves the count of the concurrency gate. The second
    // keeps the unpark of a label change to the parked rows.
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_harvest_tasks_running_key \
         ON harvest_tasks (concurrency_key) WHERE state = 'RUNNING' AND concurrency_key IS NOT NULL; \
         CREATE INDEX IF NOT EXISTS idx_harvest_tasks_parked \
         ON harvest_tasks (task_id) WHERE parked = 1;",
    )?;
    Ok(())
}

/// Run `add_column_sql` iff `table` does not already have a column named `column`.
/// Returns `true` when it added the column.
///
/// `table`/`column` are backend-internal string LITERALS, never caller input. So
/// the `PRAGMA table_info(...)` probe can interpolate them safely. A `PRAGMA` takes
/// its table name as a bare identifier, not a bindable parameter.
pub fn add_column_if_absent(
    conn: &Connection,
    table: &str,
    column: &str,
    add_column_sql: &str,
) -> SqliteResult<bool> {
    if column_exists(conn, table, column)? {
        return Ok(false);
    }
    conn.execute_batch(add_column_sql)?;
    Ok(true)
}

/// True iff `table` has a column named `column`, read from `PRAGMA table_info`
/// (whose result rows are `(cid, name, type, notnull, dflt_value, pk)` — the name
/// is column index 1).
fn column_exists(conn: &Connection, table: &str, column: &str) -> SqliteResult<bool> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let name: String = row.get(1)?;
        if name == column {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;

    use super::{SCHEMA, add_recorded_at, column_exists, migrate};

    /// The stamp-once guard of `harvest_write_ledger` (issue #3072) names
    /// each column but the three stamp columns. So a new column is guarded,
    /// or this test fails.
    #[test]
    fn the_write_ledger_guard_names_each_column() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        let guard: String = conn
            .query_row(
                "SELECT sql FROM sqlite_master WHERE type = 'trigger' \
                 AND name = 'harvest_write_ledger_stamp_once'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let mut stmt = conn
            .prepare("PRAGMA table_info(harvest_write_ledger)")
            .unwrap();
        let columns: Vec<String> = stmt
            .query_map([], |r| r.get(1))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(columns.len(), 29, "the Postgres table has 29 columns too");
        for column in columns {
            if ["export_seq", "chain_prev", "chain_hash"].contains(&column.as_str()) {
                continue;
            }
            let check = format!("NEW.{column} IS NOT OLD.{column}");
            assert!(guard.contains(&check), "the guard must name {column}");
        }
    }

    // The pre-#1068 `harvest_tasks` shape (no freeze columns) — the 14 columns that
    // existed before this change.
    const OLD_HARVEST_TASKS_DDL: &str = "\
        CREATE TABLE harvest_tasks (\
            task_id TEXT PRIMARY KEY, exec_id TEXT NOT NULL, activity_id TEXT NOT NULL, \
            name TEXT NOT NULL, input_json TEXT NOT NULL, queue TEXT NOT NULL, \
            state TEXT NOT NULL, attempt INTEGER NOT NULL, run_at INTEGER NOT NULL, \
            seq INTEGER NOT NULL, max_attempts INTEGER, retry_policy_json TEXT, \
            start_to_close_ms INTEGER, scheduled_at INTEGER NOT NULL)";

    // The pre-#2021 `harvest_executions` shape (no `cancel_reason`).
    const OLD_HARVEST_EXECUTIONS_DDL: &str = "\
        CREATE TABLE harvest_executions (\
            exec_id TEXT PRIMARY KEY, workflow_name TEXT NOT NULL, \
            workflow_id TEXT NOT NULL DEFAULT '', input_json TEXT NOT NULL, \
            state TEXT NOT NULL, output_json TEXT, error TEXT)";

    // The pre-#2028 `harvest_signals` shape (no `idempotency_key`).
    const OLD_HARVEST_SIGNALS_DDL: &str = "\
        CREATE TABLE harvest_signals (\
            signal_seq INTEGER PRIMARY KEY AUTOINCREMENT, exec_id TEXT NOT NULL, \
            name TEXT NOT NULL, payload_json TEXT NOT NULL, \
            delivered INTEGER NOT NULL DEFAULT 0, received_at INTEGER NOT NULL DEFAULT 0)";

    /// The ledger table as `SCHEMA` created it before the `~` of an
    /// `OpenRouter` alias.
    const NARROW_LEDGER_DDL: &str = "\
        CREATE TABLE harvest_llm_ledger (
            exec_id TEXT NOT NULL, event_seq INTEGER NOT NULL,
            call_index INTEGER NOT NULL, activity_name TEXT NOT NULL,
            model TEXT NOT NULL, input_tokens INTEGER NOT NULL,
            output_tokens INTEGER NOT NULL, cost_usd_micros INTEGER,
            latency_ms INTEGER NOT NULL, recorded_at INTEGER NOT NULL,
            PRIMARY KEY (exec_id, event_seq, call_index),
            CHECK (
                length(CAST(model AS BLOB)) BETWEEN 1 AND 200
                AND model NOT GLOB '*[^A-Za-z0-9._:/@+-]*'
            )
        );
        CREATE INDEX idx_harvest_llm_ledger_recorded_at
            ON harvest_llm_ledger (recorded_at);";

    /// A ledger row: seq, model, tokens in and out, cost, latency, time.
    type LedgerRow = (i64, String, i64, i64, Option<i64>, i64, i64);

    fn insert_ledger_row(conn: &Connection, seq: i64, model: &str) -> rusqlite::Result<usize> {
        conn.execute(
            "INSERT INTO harvest_llm_ledger (exec_id, event_seq, call_index, activity_name, \
             model, input_tokens, output_tokens, cost_usd_micros, latency_ms, recorded_at) \
             VALUES ('e', ?1, 0, 'think', ?2, 3, 4, 5, 6, 7)",
            rusqlite::params![seq, model],
        )
    }

    // An older file keeps its narrow check under `CREATE TABLE IF NOT
    // EXISTS`. The migration rebuilds the table, keeps each row and the
    // index, and then accepts an OpenRouter alias.
    #[test]
    fn migrate_widens_an_old_ledger_to_accept_an_openrouter_alias() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(NARROW_LEDGER_DDL).unwrap();
        insert_ledger_row(&conn, 1, "claude-sonnet-5-5").unwrap();
        assert!(
            insert_ledger_row(&conn, 2, "~google/gemini-neon-latest").is_err(),
            "the old check refuses the alias"
        );

        conn.execute_batch(SCHEMA).unwrap();
        migrate(&conn).unwrap();
        migrate(&conn).unwrap();

        insert_ledger_row(&conn, 2, "~google/gemini-neon-latest").unwrap();
        assert!(
            insert_ledger_row(&conn, 3, "a b").is_err(),
            "a space stays out"
        );
        let rows: Vec<LedgerRow> = conn
            .prepare(
                "SELECT event_seq, model, input_tokens, output_tokens, cost_usd_micros, \
                 latency_ms, recorded_at FROM harvest_llm_ledger ORDER BY event_seq",
            )
            .unwrap()
            .query_map([], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                ))
            })
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(
            rows,
            vec![
                (1, "claude-sonnet-5-5".to_string(), 3, 4, Some(5), 6, 7),
                (
                    2,
                    "~google/gemini-neon-latest".to_string(),
                    3,
                    4,
                    Some(5),
                    6,
                    7
                ),
            ]
        );
        let names: Vec<String> = conn
            .prepare(
                "SELECT name FROM sqlite_master WHERE tbl_name LIKE 'harvest_llm_ledger%' \
                 AND type IN ('table', 'index') AND name NOT LIKE 'sqlite_%' ORDER BY name",
            )
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(
            names,
            ["harvest_llm_ledger", "idx_harvest_llm_ledger_recorded_at"],
            "the index is back and the old table is gone"
        );
    }

    // A fresh file has the wide check, so the step changes nothing.
    #[test]
    fn a_fresh_ledger_accepts_an_openrouter_alias_with_no_rebuild() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        insert_ledger_row(&conn, 1, "~google/gemini-neon-latest").unwrap();
        migrate(&conn).unwrap();
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM harvest_llm_ledger", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 1);
    }

    fn old_database() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(OLD_HARVEST_EXECUTIONS_DDL).unwrap();
        conn.execute_batch(OLD_HARVEST_TASKS_DDL).unwrap();
        conn.execute_batch(OLD_HARVEST_SIGNALS_DDL).unwrap();
        conn
    }

    fn signal_keys(conn: &Connection) -> Vec<(String, Option<String>)> {
        let mut stmt = conn
            .prepare("SELECT name, idempotency_key FROM harvest_signals ORDER BY signal_seq")
            .unwrap();
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    // Issue #2028: an old table gains the key column and its unique index. A
    // promise row takes its name as its key. Other rows keep no key.
    #[test]
    fn migrate_adds_the_signal_key_and_back_fills_promises() {
        let conn = old_database();
        conn.execute_batch(
            "INSERT INTO harvest_signals (exec_id, name, payload_json) VALUES \
             ('e1', 'go', '1'), ('e1', 'harvest.promise:p', '{}'), \
             ('e1', 'harvest.promise:p', '{}'), ('e2', 'harvest.promise:p', '{}')",
        )
        .unwrap();

        migrate(&conn).unwrap();
        migrate(&conn).unwrap();

        assert_eq!(
            signal_keys(&conn),
            vec![
                ("go".to_string(), None),
                (
                    "harvest.promise:p".to_string(),
                    Some("harvest.promise:p".to_string())
                ),
                ("harvest.promise:p".to_string(), None),
                (
                    "harvest.promise:p".to_string(),
                    Some("harvest.promise:p".to_string())
                ),
            ],
            "a duplicate legacy settlement keeps no key, so the index builds"
        );
        let dup = conn.execute(
            "INSERT INTO harvest_signals (exec_id, name, payload_json, idempotency_key) \
             VALUES ('e1', 'x', '1', 'harvest.promise:p')",
            [],
        );
        assert!(dup.is_err(), "the unique index holds");
    }

    // Issue #2028: a fresh database has the key column and index at once.
    #[test]
    fn a_fresh_database_enforces_the_signal_key() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        migrate(&conn).unwrap();
        assert!(column_exists(&conn, "harvest_signals", "idempotency_key").unwrap());
        let insert = "INSERT INTO harvest_signals (exec_id, name, payload_json, idempotency_key) \
                      VALUES (?1, 'go', '1', ?2)";
        conn.execute(insert, ["e1", "k"]).unwrap();
        conn.execute(insert, ["e2", "k"]).unwrap();
        conn.execute(insert, rusqlite::params!["e1", None::<String>])
            .unwrap();
        conn.execute(insert, rusqlite::params!["e1", None::<String>])
            .unwrap();
        assert!(conn.execute(insert, ["e1", "k"]).is_err());
    }

    /// The reference trigger reads the blobs of a stored event as the core
    /// `refs_in_event_value` reads them. A field outside the payload keys, a
    /// malformed reference and a look-alike with no checksum add no row.
    #[test]
    fn the_reference_trigger_reads_the_refs_of_the_core() {
        use autumn_harvest::payload_store::{OFFLOAD_ENVELOPE_KEY, refs_in_event_value};
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        let reference = |key: &str| {
            serde_json::json!({
                OFFLOAD_ENVELOPE_KEY: 1,
                "store_id": "mem",
                "key": key,
                "len": 7,
                "checksum": "c",
            })
        };
        let mut data = serde_json::Map::new();
        for key in [
            "input",
            "output",
            "payload",
            "details",
            "value",
            "last_completion_result",
            "other",
        ] {
            data.insert(key.to_owned(), reference(&format!("blob-{key}")));
        }
        data.insert(
            "result".to_owned(),
            serde_json::json!({ OFFLOAD_ENVELOPE_KEY: 1, "store_id": "mem", "key": "x" }),
        );
        let mut no_checksum = reference("no-checksum");
        no_checksum.as_object_mut().unwrap().remove("checksum");
        data.insert("details".to_owned(), no_checksum);
        let mut float_tag = reference("float-tag");
        float_tag[OFFLOAD_ENVELOPE_KEY] = serde_json::json!(1.5);
        data.insert("value".to_owned(), float_tag);
        let event = serde_json::json!({ "type": "Any", "data": data });
        conn.execute(
            "INSERT INTO harvest_events (exec_id, seq, event_json) VALUES ('e', 0, ?1)",
            [event.to_string()],
        )
        .unwrap();
        let mut rows: Vec<(String, String, i64)> = conn
            .prepare("SELECT blob_key, store_id, byte_len FROM harvest_payload_refs")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        rows.sort();
        let mut expected: Vec<(String, String, i64)> = refs_in_event_value(&event)
            .into_iter()
            .map(|blob| {
                (
                    blob.blob_key,
                    blob.store_id,
                    i64::try_from(blob.byte_len).unwrap(),
                )
            })
            .collect();
        expected.sort();
        assert_eq!(expected.len(), 4, "the core reads four references");
        assert_eq!(rows, expected);
    }

    #[test]
    fn migrate_adds_the_event_append_time() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE harvest_events (exec_id TEXT NOT NULL, seq INTEGER NOT NULL, \
             event_json TEXT NOT NULL, PRIMARY KEY (exec_id, seq));",
        )
        .unwrap();
        conn.execute_batch(
            "INSERT INTO harvest_events (exec_id, seq, event_json) VALUES ('e', 0, '{}')",
        )
        .unwrap();
        add_recorded_at(&conn).unwrap();
        add_recorded_at(&conn).unwrap();
        let old_row: Option<i64> = conn
            .query_row("SELECT recorded_at FROM harvest_events", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(old_row, None, "an old event has no append time");
    }

    // A fresh database already has the freeze columns from `SCHEMA`, so `migrate` is
    // a pure no-op (idempotent).
    #[test]
    fn migrate_is_a_noop_on_a_fresh_database() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        assert!(column_exists(&conn, "harvest_tasks", "schedule_to_close_at").unwrap());
        assert!(column_exists(&conn, "harvest_tasks", "defaults_frozen").unwrap());
        // Running it (repeatedly) does not error and does not change the columns.
        migrate(&conn).unwrap();
        migrate(&conn).unwrap();
        assert!(column_exists(&conn, "harvest_tasks", "schedule_to_close_at").unwrap());
        assert!(column_exists(&conn, "harvest_tasks", "defaults_frozen").unwrap());
        assert!(column_exists(&conn, "harvest_executions", "cancel_reason").unwrap());
        assert!(column_exists(&conn, "harvest_executions", "cancel_from_seq").unwrap());
    }

    // An old `harvest_tasks` gets the two credit columns and the rate gate mark.
    #[test]
    fn migrate_adds_the_credit_columns() {
        for column in ["start_credit_ms", "close_credit_ms", "rate_deferred"] {
            let conn = Connection::open_in_memory().unwrap();
            conn.execute_batch(SCHEMA).unwrap();
            conn.execute_batch(&format!("ALTER TABLE harvest_tasks DROP COLUMN {column}"))
                .unwrap();
            assert!(!column_exists(&conn, "harvest_tasks", column).unwrap());
            migrate(&conn).unwrap();
            assert!(column_exists(&conn, "harvest_tasks", column).unwrap());
        }
    }

    // Issue #2390: an old `harvest_schedules` gets `code_json`. The old row
    // keeps its data and has no code value until its next upsert.
    #[test]
    fn migrate_adds_the_schedule_code_column() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE harvest_schedules (workflow_name TEXT PRIMARY KEY, \
               schedule_json TEXT NOT NULL, input_json TEXT NOT NULL, \
               overlap_policy TEXT NOT NULL, max_active_runs INTEGER NOT NULL, \
               paused INTEGER NOT NULL DEFAULT 0, next_run_at INTEGER, last_run_at INTEGER); \
             INSERT INTO harvest_schedules (workflow_name, schedule_json, input_json, \
               overlap_policy, max_active_runs) VALUES ('wf', '{}', '{}', 'skip', 1);",
        )
        .unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        assert!(!column_exists(&conn, "harvest_schedules", "code_json").unwrap());

        migrate(&conn).unwrap();
        migrate(&conn).unwrap();

        let code: Option<String> = conn
            .query_row(
                "SELECT code_json FROM harvest_schedules WHERE workflow_name = 'wf'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(code, None);
    }

    // An old `harvest_batch_jobs` gets `awaiting_shards`. The old job waits
    // for no slot.
    #[test]
    fn migrate_adds_the_batch_awaiting_shards_column() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE harvest_batch_jobs (id TEXT PRIMARY KEY, action TEXT NOT NULL, \
               filter_json TEXT NOT NULL, signal_name TEXT, signal_payload_json TEXT, \
               status TEXT NOT NULL DEFAULT 'Pending', total INTEGER NOT NULL DEFAULT 0, \
               completed INTEGER NOT NULL DEFAULT 0, failed INTEGER NOT NULL DEFAULT 0, \
               errors_json TEXT NOT NULL DEFAULT '[]', \
               processed_ids_json TEXT NOT NULL DEFAULT '[]', created_at INTEGER NOT NULL, \
               updated_at INTEGER NOT NULL, started_at INTEGER, completed_at INTEGER, \
               idempotency_key TEXT, created_by TEXT); \
             INSERT INTO harvest_batch_jobs (id, action, filter_json, created_at, updated_at) \
               VALUES ('job', 'Cancel', '{}', 1, 1);",
        )
        .unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        assert!(!column_exists(&conn, "harvest_batch_jobs", "awaiting_shards").unwrap());

        migrate(&conn).unwrap();
        migrate(&conn).unwrap();

        let awaiting: Option<String> = conn
            .query_row(
                "SELECT awaiting_shards FROM harvest_batch_jobs WHERE id = 'job'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(awaiting, None);
    }

    // Issue #2021: an old `harvest_executions` gets `cancel_reason`. The old row
    // keeps its data and has no pending cancel.
    #[test]
    fn migrate_adds_cancel_reason_to_an_old_executions_table() {
        let conn = old_database();
        conn.execute(
            "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state) \
             VALUES ('e1', 'wf', '{}', 'RUNNING')",
            [],
        )
        .unwrap();
        assert!(!column_exists(&conn, "harvest_executions", "cancel_reason").unwrap());

        migrate(&conn).unwrap();

        let (state, reason, from): (String, Option<String>, Option<i64>) = conn
            .query_row(
                "SELECT state, cancel_reason, cancel_from_seq FROM harvest_executions \
                 WHERE exec_id = 'e1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(state, "RUNNING");
        assert_eq!(reason, None);
        assert_eq!(from, None);
    }

    // An old `harvest_executions` gets the three pause columns. The old row
    // keeps its state and is not paused. A fresh schema has the columns too.
    #[test]
    fn migrate_adds_the_pause_columns() {
        let conn = old_database();
        conn.execute(
            "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state) \
             VALUES ('e1', 'wf', '{}', 'RUNNING')",
            [],
        )
        .unwrap();

        migrate(&conn).unwrap();
        migrate(&conn).unwrap();

        let row: (String, Option<i64>, Option<String>, Option<String>) = conn
            .query_row(
                "SELECT state, paused_at, pause_reason, pause_actor FROM harvest_executions \
                 WHERE exec_id = 'e1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(row, ("RUNNING".to_string(), None, None, None));
        let fresh = Connection::open_in_memory().unwrap();
        fresh.execute_batch(SCHEMA).unwrap();
        for column in ["paused_at", "pause_reason", "pause_actor"] {
            assert!(column_exists(&fresh, "harvest_executions", column).unwrap());
        }
    }

    // An old `harvest_executions` gets the four SLA columns. The old row has
    // no SLA and no breach.
    #[test]
    fn migrate_adds_the_sla_columns() {
        let conn = old_database();
        conn.execute(
            "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state) \
             VALUES ('e1', 'wf', '{}', 'RUNNING')",
            [],
        )
        .unwrap();

        migrate(&conn).unwrap();
        migrate(&conn).unwrap();

        let row: (Option<i64>, Option<i64>, i64, Option<i64>) = conn
            .query_row(
                "SELECT sla_ms, sla_deadline_at, sla_breached, sla_breached_at \
                 FROM harvest_executions WHERE exec_id = 'e1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(row, (None, None, 0, None));
        let fresh = Connection::open_in_memory().unwrap();
        fresh.execute_batch(SCHEMA).unwrap();
        for column in [
            "sla_ms",
            "sla_deadline_at",
            "sla_breached",
            "sla_breached_at",
        ] {
            assert!(column_exists(&fresh, "harvest_executions", column).unwrap());
        }
    }

    // An old `harvest_executions` gets the two chain columns. The old row
    // has no chain cap and no chain deadline.
    #[test]
    fn migrate_adds_the_chain_columns() {
        let conn = old_database();
        conn.execute(
            "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state) \
             VALUES ('e1', 'wf', '{}', 'RUNNING')",
            [],
        )
        .unwrap();

        migrate(&conn).unwrap();
        migrate(&conn).unwrap();

        let row: (Option<i64>, Option<i64>) = conn
            .query_row(
                "SELECT chain_execution_timeout_ms, chain_deadline_at \
                 FROM harvest_executions WHERE exec_id = 'e1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(row, (None, None));
        let fresh = Connection::open_in_memory().unwrap();
        fresh.execute_batch(SCHEMA).unwrap();
        for column in ["chain_execution_timeout_ms", "chain_deadline_at"] {
            assert!(column_exists(&fresh, "harvest_executions", column).unwrap());
        }
    }

    // An old `harvest_executions` gets the three block columns. The old row
    // is not blocked.
    #[test]
    fn migrate_adds_the_nd_block_columns() {
        let conn = old_database();
        conn.execute(
            "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state) \
             VALUES ('e1', 'wf', '{}', 'RUNNING')",
            [],
        )
        .unwrap();

        migrate(&conn).unwrap();
        migrate(&conn).unwrap();

        let row: (Option<i64>, Option<String>, i64) = conn
            .query_row(
                "SELECT nd_blocked_at, nd_block_reason, nd_block_count \
                 FROM harvest_executions WHERE exec_id = 'e1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(row, (None, None, 0));
        let fresh = Connection::open_in_memory().unwrap();
        fresh.execute_batch(SCHEMA).unwrap();
        for column in ["nd_blocked_at", "nd_block_reason", "nd_block_count"] {
            assert!(column_exists(&fresh, "harvest_executions", column).unwrap());
        }
    }

    // An old `harvest_executions` gets the two start provenance columns. The
    // old row reads NULL in both, so it is an ordinary start.
    #[test]
    fn migrate_adds_the_start_source_columns() {
        let conn = old_database();
        conn.execute(
            "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state) \
             VALUES ('e1', 'wf', '{}', 'RUNNING')",
            [],
        )
        .unwrap();

        migrate(&conn).unwrap();
        migrate(&conn).unwrap();

        let row: (Option<String>, Option<String>) = conn
            .query_row(
                "SELECT start_source, start_source_ref FROM harvest_executions \
                 WHERE exec_id = 'e1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(row, (None, None));
        let fresh = Connection::open_in_memory().unwrap();
        fresh.execute_batch(SCHEMA).unwrap();
        for column in ["start_source", "start_source_ref"] {
            assert!(column_exists(&fresh, "harvest_executions", column).unwrap());
        }
    }

    // An old file gains the start marker. The upgrade sets it on an open run
    // with one event, which the old runtime had not counted. A run with more
    // events, or a terminal run, reads 0. A second open sets nothing again.
    #[test]
    fn an_old_file_gains_the_start_marker() {
        let conn = old_database();
        conn.execute_batch(
            "CREATE TABLE harvest_events (exec_id TEXT NOT NULL, seq INTEGER NOT NULL, \
               event_json TEXT NOT NULL, PRIMARY KEY (exec_id, seq)); \
             INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state) VALUES \
               ('fresh', 'wf', '{}', 'RUNNING'), ('driven', 'wf', '{}', 'RUNNING'), \
               ('done', 'wf', '{}', 'COMPLETED'); \
             INSERT INTO harvest_events (exec_id, seq, event_json) VALUES \
               ('fresh', 1, '{}'), ('driven', 1, '{}'), ('driven', 2, '{}'), ('done', 1, '{}');",
        )
        .unwrap();
        assert!(!column_exists(&conn, "harvest_executions", "start_pending").unwrap());
        let pending = |id: &str| -> i64 {
            conn.query_row(
                "SELECT start_pending FROM harvest_executions WHERE exec_id = ?1",
                [id],
                |r| r.get(0),
            )
            .unwrap()
        };

        migrate(&conn).unwrap();

        assert!(column_exists(&conn, "harvest_executions", "start_pending").unwrap());
        assert_eq!(pending("fresh"), 1, "a run that never ran counts its start");
        assert_eq!(pending("driven"), 0, "a driven run records no second start");
        assert_eq!(pending("done"), 0, "a terminal run records no start");

        conn.execute(
            "UPDATE harvest_executions SET start_pending = 0 WHERE exec_id = 'fresh'",
            [],
        )
        .unwrap();
        migrate(&conn).unwrap();
        assert_eq!(pending("fresh"), 0, "a reopen sets no marker again");

        let fresh = Connection::open_in_memory().unwrap();
        fresh.execute_batch(SCHEMA).unwrap();
        assert!(column_exists(&fresh, "harvest_executions", "start_pending").unwrap());
    }

    // The schedule origin columns reach an older file. An old row reads NULL
    // in both, as a Postgres row from before the origin column does.
    #[test]
    fn migrate_adds_the_schedule_origin_columns() {
        let conn = old_database();
        conn.execute(
            "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state) \
             VALUES ('e1', 'wf', '{}', 'RUNNING')",
            [],
        )
        .unwrap();

        migrate(&conn).unwrap();
        migrate(&conn).unwrap();

        let row: (Option<String>, Option<i64>) = conn
            .query_row(
                "SELECT schedule_origin, scheduled_for FROM harvest_executions \
                 WHERE exec_id = 'e1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(row, (None, None));
        let fresh = Connection::open_in_memory().unwrap();
        fresh.execute_batch(SCHEMA).unwrap();
        for column in ["schedule_origin", "scheduled_for"] {
            assert!(column_exists(&fresh, "harvest_executions", column).unwrap());
        }
    }

    // The triage and legal hold columns reach an older file. An old row
    // reads NULL in each, so it has no tags and no hold.
    #[test]
    fn migrate_adds_the_triage_and_hold_columns() {
        const COLUMNS: [&str; 7] = [
            "owner",
            "severity",
            "triage_note",
            "legal_hold_set_at",
            "legal_hold_until",
            "legal_hold_reason",
            "legal_hold_actor",
        ];
        let conn = old_database();
        conn.execute(
            "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state) \
             VALUES ('e1', 'wf', '{}', 'RUNNING')",
            [],
        )
        .unwrap();

        migrate(&conn).unwrap();
        migrate(&conn).unwrap();

        let nulls: i64 = conn
            .query_row(
                "SELECT (owner IS NULL) + (severity IS NULL) + (triage_note IS NULL) \
                      + (legal_hold_set_at IS NULL) + (legal_hold_until IS NULL) \
                      + (legal_hold_reason IS NULL) + (legal_hold_actor IS NULL) \
                 FROM harvest_executions WHERE exec_id = 'e1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(nulls, 7);
        let fresh = Connection::open_in_memory().unwrap();
        fresh.execute_batch(SCHEMA).unwrap();
        for column in COLUMNS {
            assert!(column_exists(&fresh, "harvest_executions", column).unwrap());
        }
    }

    /// The six timeout and retry columns of one row (issue #2029).
    type TimeoutRetryRow = (
        Option<i64>,
        Option<i64>,
        Option<i64>,
        i64,
        Option<String>,
        Option<String>,
    );

    // Issue #2029: an old row gains the timeout and retry columns. It has no
    // deadline, no start delay and no policy, and it is attempt 1.
    #[test]
    fn migrate_adds_the_timeout_and_retry_columns() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(OLD_HARVEST_EXECUTIONS_DDL).unwrap();
        conn.execute_batch(OLD_HARVEST_TASKS_DDL).unwrap();
        conn.execute_batch(OLD_HARVEST_SIGNALS_DDL).unwrap();
        conn.execute(
            "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state) \
             VALUES ('e1', 'wf', '{}', 'RUNNING')",
            [],
        )
        .unwrap();

        migrate(&conn).unwrap();
        migrate(&conn).unwrap();

        let row: TimeoutRetryRow = conn
            .query_row(
                "SELECT execution_timeout_ms, deadline_at, start_at, workflow_attempt, \
                 retry_policy_json, retry_of_exec_id FROM harvest_executions",
                [],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(row, (None, None, None, 1, None, None));
    }

    // Issue #2027: an old `harvest_executions` gains the four visibility
    // columns. The old row keeps its data, and each new column reads NULL.
    #[test]
    fn migrate_adds_the_visibility_columns() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(OLD_HARVEST_EXECUTIONS_DDL).unwrap();
        conn.execute_batch(OLD_HARVEST_TASKS_DDL).unwrap();
        conn.execute_batch(OLD_HARVEST_SIGNALS_DDL).unwrap();
        conn.execute(
            "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state) \
             VALUES ('e1', 'wf', '{}', 'RUNNING')",
            [],
        )
        .unwrap();

        migrate(&conn).unwrap();
        migrate(&conn).unwrap();

        let row: (
            String,
            Option<i64>,
            Option<i64>,
            Option<String>,
            Option<String>,
        ) = conn
            .query_row(
                "SELECT state, started_at, closed_at, search_attrs, memo \
                 FROM harvest_executions WHERE exec_id = 'e1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .unwrap();
        assert_eq!(row, ("RUNNING".to_string(), None, None, None, None));
        let fresh = Connection::open_in_memory().unwrap();
        fresh.execute_batch(SCHEMA).unwrap();
        for column in ["started_at", "closed_at", "search_attrs", "memo"] {
            assert!(column_exists(&fresh, "harvest_executions", column).unwrap());
        }
    }

    // An old-schema `harvest_tasks` (missing the freeze columns) is brought up to
    // date additively — the two columns are added, existing data is preserved.
    #[test]
    fn migrate_adds_freeze_columns_to_an_old_schema_table() {
        let conn = old_database();
        // Seed a pre-existing row to prove data survives the ALTER.
        conn.execute(
            "INSERT INTO harvest_tasks \
             (task_id, exec_id, activity_id, name, input_json, queue, state, attempt, \
              run_at, seq, max_attempts, retry_policy_json, start_to_close_ms, scheduled_at) \
             VALUES ('t1', 'e1', 'a1', 'act', '{}', 'default', 'PENDING', 0, 0, 0, NULL, NULL, NULL, 0)",
            [],
        )
        .unwrap();

        assert!(!column_exists(&conn, "harvest_tasks", "schedule_to_close_at").unwrap());
        assert!(!column_exists(&conn, "harvest_tasks", "defaults_frozen").unwrap());

        // An open applies `SCHEMA` first. It keeps the old `harvest_tasks`.
        conn.execute_batch(SCHEMA).unwrap();
        migrate(&conn).unwrap();

        assert!(column_exists(&conn, "harvest_tasks", "schedule_to_close_at").unwrap());
        assert!(column_exists(&conn, "harvest_tasks", "defaults_frozen").unwrap());

        // The pre-existing row survives; the new columns default correctly (NULL
        // deadline, unresolved defaults so its next claim freezes them).
        let (deadline, frozen): (Option<i64>, i64) = conn
            .query_row(
                "SELECT schedule_to_close_at, defaults_frozen FROM harvest_tasks WHERE task_id = 't1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(deadline, None, "the migrated column defaults to NULL");
        assert_eq!(
            frozen, 0,
            "a migrated row is treated as defaults-not-yet-frozen"
        );
    }

    // Issue #2024: an old table gains the checkpoint and error columns. Both
    // read NULL on an existing row.
    #[test]
    fn migrate_adds_the_heartbeat_and_error_columns() {
        let conn = old_database();
        conn.execute(
            "INSERT INTO harvest_tasks \
             (task_id, exec_id, activity_id, name, input_json, queue, state, attempt, \
              run_at, seq, max_attempts, retry_policy_json, start_to_close_ms, scheduled_at) \
             VALUES ('t1', 'e1', 'a1', 'act', '{}', 'default', 'PENDING', 0, 0, 0, NULL, NULL, NULL, 0)",
            [],
        )
        .unwrap();

        migrate(&conn).unwrap();
        migrate(&conn).unwrap();

        let (details, error): (Option<String>, Option<String>) = conn
            .query_row(
                "SELECT heartbeat_details, last_error FROM harvest_tasks WHERE task_id = 't1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!((details, error), (None, None));
        let fresh = Connection::open_in_memory().unwrap();
        fresh.execute_batch(SCHEMA).unwrap();
        assert!(column_exists(&fresh, "harvest_tasks", "heartbeat_details").unwrap());
        assert!(column_exists(&fresh, "harvest_tasks", "last_error").unwrap());
    }

    // An old table gains the session columns. Each one reads NULL on an
    // existing row, so an old task carries no session.
    #[test]
    fn migrate_adds_the_session_task_columns() {
        let conn = old_database();
        conn.execute(
            "INSERT INTO harvest_tasks \
             (task_id, exec_id, activity_id, name, input_json, queue, state, attempt, \
              run_at, seq, max_attempts, retry_policy_json, start_to_close_ms, scheduled_at) \
             VALUES ('t1', 'e1', 'a1', 'act', '{}', 'default', 'PENDING', 0, 0, 0, NULL, NULL, NULL, 0)",
            [],
        )
        .unwrap();

        migrate(&conn).unwrap();
        migrate(&conn).unwrap();

        let row: (Option<String>, Option<String>, Option<i64>) = conn
            .query_row(
                "SELECT session_id, session_worker_id, schedule_to_start_at \
                 FROM harvest_tasks WHERE task_id = 't1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(row, (None, None, None));
        let fresh = Connection::open_in_memory().unwrap();
        fresh.execute_batch(SCHEMA).unwrap();
        for column in ["session_id", "session_worker_id", "schedule_to_start_at"] {
            assert!(
                column_exists(&fresh, "harvest_tasks", column).unwrap(),
                "{column}"
            );
        }
    }

    // An old file gains the priority and the fairness key of a run, and the
    // priority of a task. An old row reads priority 0 and no key. A fresh
    // schema has the columns.
    #[test]
    fn migrate_adds_the_claim_order_columns() {
        let conn = old_database();
        conn.execute(
            "INSERT INTO harvest_tasks \
             (task_id, exec_id, activity_id, name, input_json, queue, state, attempt, \
              run_at, seq, max_attempts, retry_policy_json, start_to_close_ms, scheduled_at) \
             VALUES ('t1', 'e1', 'a1', 'act', '{}', 'default', 'PENDING', 0, 0, 0, NULL, NULL, NULL, 0)",
            [],
        )
        .unwrap();

        migrate(&conn).unwrap();
        migrate(&conn).unwrap();

        let priority: i64 = conn
            .query_row(
                "SELECT priority FROM harvest_tasks WHERE task_id = 't1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(priority, 0);
        for (table, column) in [
            ("harvest_executions", "priority"),
            ("harvest_executions", "fairness_key"),
            ("harvest_tasks", "priority"),
        ] {
            assert!(
                column_exists(&conn, table, column).unwrap(),
                "{table}.{column}"
            );
        }
        let fresh = Connection::open_in_memory().unwrap();
        fresh.execute_batch(SCHEMA).unwrap();
        for (table, column) in [
            ("harvest_executions", "priority"),
            ("harvest_executions", "fairness_key"),
            ("harvest_tasks", "priority"),
        ] {
            assert!(
                column_exists(&fresh, table, column).unwrap(),
                "{table}.{column}"
            );
        }
    }

    // Issue #3016: an old table gains the reclaim count. An existing row reads
    // 0, because no reclaim of it was counted before the column existed. A
    // fresh table has the column, and `migrate` leaves it as it is.
    #[test]
    fn migrate_adds_the_reclaim_count() {
        let conn = old_database();
        conn.execute(
            "INSERT INTO harvest_tasks \
             (task_id, exec_id, activity_id, name, input_json, queue, state, attempt, \
              run_at, seq, max_attempts, retry_policy_json, start_to_close_ms, scheduled_at) \
             VALUES ('t1', 'e1', 'a1', 'act', '{}', 'default', 'RUNNING', 0, 0, 0, NULL, NULL, NULL, 0)",
            [],
        )
        .unwrap();
        assert!(!column_exists(&conn, "harvest_tasks", "reclaims").unwrap());

        conn.execute_batch(SCHEMA).unwrap();
        migrate(&conn).unwrap();
        migrate(&conn).unwrap();

        assert!(column_exists(&conn, "harvest_tasks", "reclaims").unwrap());
        let reclaims: i64 = conn
            .query_row(
                "SELECT reclaims FROM harvest_tasks WHERE task_id = 't1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(reclaims, 0, "a migrated row has no counted reclaim");
    }

    #[test]
    fn a_fresh_table_has_the_reclaim_count_and_migrate_keeps_it() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        assert!(column_exists(&conn, "harvest_tasks", "reclaims").unwrap());
        let before = task_columns(&conn);
        migrate(&conn).unwrap();
        assert_eq!(
            task_columns(&conn),
            before,
            "migrate is a no-op on a fresh table"
        );
    }

    /// The `(name, type, notnull, default)` of each `harvest_tasks` column.
    fn task_columns(conn: &Connection) -> Vec<(String, String, i64, Option<String>)> {
        let mut stmt = conn.prepare("PRAGMA table_info(harvest_tasks)").unwrap();
        stmt.query_map([], |r| Ok((r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    // The pre-#2026 `harvest_executions` and `harvest_signals` shapes.
    const OLD_COMPOSITION_DDL: &str = "\
        CREATE TABLE harvest_executions (\
            exec_id TEXT PRIMARY KEY, workflow_name TEXT NOT NULL, \
            workflow_id TEXT NOT NULL DEFAULT '', input_json TEXT NOT NULL, \
            state TEXT NOT NULL, output_json TEXT, error TEXT);\
        CREATE TABLE harvest_signals (\
            signal_seq INTEGER PRIMARY KEY AUTOINCREMENT, exec_id TEXT NOT NULL, \
            name TEXT NOT NULL, payload_json TEXT NOT NULL, \
            delivered INTEGER NOT NULL DEFAULT 0, received_at INTEGER NOT NULL DEFAULT 0);\
        INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state) \
            VALUES ('e1', 'wf', '{}', 'RUNNING');";

    // Issue #2026: an old file gains the parent link and the signal key. Its
    // rows survive, and a pre-#2026 run reads as top-level.
    #[test]
    fn migrate_adds_composition_columns_to_an_old_file() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(OLD_COMPOSITION_DDL).unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        assert!(!column_exists(&conn, "harvest_executions", "parent_exec_id").unwrap());

        migrate(&conn).unwrap();
        migrate(&conn).unwrap();

        for (table, column) in [
            ("harvest_executions", "parent_exec_id"),
            ("harvest_executions", "parent_close_policy"),
            ("harvest_signals", "idempotency_key"),
        ] {
            assert!(
                column_exists(&conn, table, column).unwrap(),
                "{table}.{column}"
            );
        }
        let parent: Option<String> = conn
            .query_row(
                "SELECT parent_exec_id FROM harvest_executions WHERE exec_id = 'e1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(parent, None);
    }

    /// The names of the indexes on `harvest_tasks` that the schema made.
    fn task_indexes(conn: &Connection) -> Vec<String> {
        let mut stmt = conn
            .prepare(
                "SELECT name FROM sqlite_master WHERE type = 'index' \
                 AND tbl_name = 'harvest_tasks' AND name LIKE 'idx_%' ORDER BY name",
            )
            .unwrap();
        stmt.query_map([], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    /// An older file has the task index on `exec_id` alone. An open replaces
    /// it with the claim index and keeps each stored task. The migration also
    /// adds the index of the `RUNNING` rows of a concurrency key. The schema
    /// adds the indexes of the `PENDING` rows of a name and of a queue. It
    /// also adds the index of the live rows of a queue.
    #[test]
    fn the_schema_replaces_the_task_index_of_an_older_file() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(OLD_HARVEST_EXECUTIONS_DDL).unwrap();
        conn.execute_batch(OLD_HARVEST_TASKS_DDL).unwrap();
        conn.execute_batch(OLD_HARVEST_SIGNALS_DDL).unwrap();
        conn.execute_batch("CREATE INDEX idx_harvest_tasks_exec ON harvest_tasks (exec_id)")
            .unwrap();
        conn.execute(
            "INSERT INTO harvest_tasks (task_id, exec_id, activity_id, name, input_json, queue, \
             state, attempt, run_at, seq, scheduled_at) \
             VALUES ('t1', 'e1', 'a1', 'act', 'null', 'default', 'PENDING', 0, 0, 0, 0)",
            [],
        )
        .unwrap();

        conn.execute_batch(SCHEMA).unwrap();
        migrate(&conn).unwrap();
        conn.execute_batch(SCHEMA).unwrap();

        assert_eq!(
            task_indexes(&conn),
            [
                "idx_harvest_tasks_exec_state_seq",
                "idx_harvest_tasks_live_queue",
                "idx_harvest_tasks_parked",
                "idx_harvest_tasks_pending_name",
                "idx_harvest_tasks_pending_queue",
                "idx_harvest_tasks_remote_running",
                "idx_harvest_tasks_running_key",
                "idx_harvest_tasks_seq"
            ],
        );
        for column in [
            "heartbeat_timeout_ms",
            "schedule_to_start_ms",
            "concurrency_key",
            "concurrency_cap",
            "rate_limit_key",
            "required_capabilities",
            "parked",
        ] {
            assert!(
                column_exists(&conn, "harvest_tasks", column).unwrap(),
                "the migration adds {column}"
            );
        }
        let parked: i64 = conn
            .query_row(
                "SELECT parked FROM harvest_tasks WHERE task_id = 't1'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(parked, 0, "a stored task is not parked");
        let found: String = conn
            .query_row(
                "SELECT task_id FROM harvest_tasks INDEXED BY idx_harvest_tasks_exec_state_seq \
                 WHERE exec_id = 'e1' AND state = 'PENDING' ORDER BY seq LIMIT 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(found, "t1", "the new index holds the stored task");
    }
}
