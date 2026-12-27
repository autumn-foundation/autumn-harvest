//! Retention: remove old terminal runs (issues #2031 and #2471).
//!
//! A run is a candidate when it is in a terminal state and its `closed_at`
//! is before the cutoff. This is the Postgres rule. A `RUNNING` run is never
//! a candidate, because it has no `closed_at`.
//!
//! A run closed before issue #2027 has no `closed_at`. Its age is unknown,
//! so it stays.
//!
//! A run under an active legal hold stays too, as on Postgres. A hold is
//! active when it is set and its end, if any, is after the purge time.
//!
//! A [`PurgePolicy`] gives each workflow type its own age, as the Postgres
//! `RetentionConfig::overrides` does. One scoped pass runs per age.
//!
//! A tenant age wins over a type age and over the global age, as the
//! Postgres `RetentionConfig::tenant_overrides` does (issue #1977). Each
//! tenant age runs its own pass first. The type and global passes leave the
//! runs of each such tenant alone. A run with no tenant takes the type and
//! global ages.

use std::collections::BTreeMap;
use std::time::Duration;

use autumn_harvest::retention::SummaryPolicy;
use rusqlite::types::Value;
use rusqlite::{Connection, TransactionBehavior, params};

use crate::error::SqliteResult;

/// The runs that one transaction removes by default. A batch keeps each
/// write short, so a large purge does not hold the write lock for long.
/// [`PurgePolicy::batch_size()`] sets another size.
pub const PURGE_BATCH: u32 = 256;

/// The tables that hold rows of a run. Each has an index that leads with
/// `exec_id`. The execution row goes last.
const RUN_TABLES: [&str; 15] = [
    "harvest_events",
    // The pending external requests of a run go with it, as the Postgres
    // foreign key removes them.
    "harvest_external_outbox_pending",
    // The projection row of a key goes with its run, as the Postgres
    // foreign key removes it (issue #2259).
    "harvest_entity_state",
    "harvest_tasks",
    "harvest_timers",
    "harvest_signals",
    "harvest_activity_attempts",
    "harvest_llm_ledger",
    // The write ledger digest key of a run goes with it, as on Postgres
    // (issue #3075). Each ledger row stays: the keyed chain covers it.
    "harvest_write_ledger_keys",
    "harvest_workflow_logs",
    // The durable stream chunks of a run go with it, as the Postgres foreign
    // key removes them.
    "harvest_stream_chunks",
    "harvest_external_tasks",
    "harvest_sessions",
    // The blob references of a run go with it, as the Postgres foreign key
    // removes them. The purge reads them first, to release the blobs.
    "harvest_payload_refs",
    "harvest_executions",
];

/// The tables that keep some rows of a removed run, as on Postgres. Each
/// entry is a table and the filter of the rows that go. Each table has an
/// index that leads with `exec_id`.
///
/// A filter must not steer the planner off that index. The unary `+` on
/// `state` keeps the due index out of the plan. That index would read each
/// `DELIVERED` row of the file for each batch.
const FILTERED_RUN_TABLES: [(&str, &str); 2] = [
    // A `CALLBACK` dead letter stays. Its `FAILED` delivery stays for a
    // redrive, and the dead letter list must still show it. A redrive
    // deletes the dead letter when it succeeds. The other dead letters go.
    ("harvest_dead_letters", "task_type <> 'CALLBACK'"),
    // A `DELIVERED` delivery has nothing left to do, so it goes. A pending,
    // claimed or failed delivery stays for its retry or its redrive. Its
    // payload is frozen, so its delivery does not need the run row.
    ("harvest_completion_deliveries", "+state = 'DELIVERED'"),
];

/// One batch of the `DELIVERED` deliveries whose run is gone, after the
/// keyset cursor `(?1, ?2)`, as the Postgres tick reclaims them.
///
/// A delivery can resolve after retention removed its run. No later pass
/// reads that run again, so the reclaim finds the row by its own state. A
/// row that is not `DELIVERED` stays for its retry or its redrive.
///
/// The query names the due index. It seeks the `DELIVERED` rows, and probes
/// the run of each one by key. The cursor moves past each reclaimed row, so
/// each batch reads the kept rows of live runs once.
const ORPHANED_DELIVERIES: &str = "\
    SELECT d.next_attempt_at, d.rowid FROM harvest_completion_deliveries d \
    INDEXED BY idx_harvest_completion_deliveries_due \
     WHERE d.state = 'DELIVERED' \
       AND (d.next_attempt_at, d.rowid) > (?1, ?2) \
       AND NOT EXISTS ( \
           SELECT 1 FROM harvest_executions e WHERE e.exec_id = d.exec_id) \
     ORDER BY d.next_attempt_at, d.rowid \
     LIMIT ?3";

/// Delete one delivery row by its `rowid`.
const DELETE_DELIVERY: &str = "DELETE FROM harvest_completion_deliveries WHERE rowid = ?1";

/// One batch of candidates, oldest first, after the keyset cursor `(?2,
/// ?3)`. The index on `(closed_at, exec_id)` serves both the filter and the
/// order. The cursor moves past a row that the purge cannot delete, so each
/// batch makes progress.
///
/// The query names that index. SQLite 3.54 can prefer the workflow name
/// index for a pass of one type. Each batch then sorts every closed run of
/// that type.
///
/// `?5` names the one type of the pass, or is `NULL` for every type. `?6`
/// is a JSON array of the types that the pass leaves to their own pass.
/// `?7` is the purge time. A run with a hold that is active at `?7` stays.
///
/// `?8` names the one tenant of the pass, or is `NULL` for every tenant.
/// `?9` is a JSON array of the tenants that the pass leaves to their own
/// pass. A run with no tenant is never in that list.
const CANDIDATES: &str = "\
    SELECT closed_at, exec_id, workflow_name FROM harvest_executions \
    INDEXED BY idx_harvest_executions_closed \
    WHERE closed_at IS NOT NULL AND closed_at < ?1 \
      AND (closed_at, exec_id) > (?2, ?3) \
      AND state IN ('COMPLETED', 'FAILED', 'CANCELLED', 'TERMINATED', \
                    'TIMED_OUT', 'CONTINUED_AS_NEW') \
      AND (?5 IS NULL OR workflow_name = ?5) \
      AND workflow_name NOT IN (SELECT value FROM json_each(?6)) \
      AND (?8 IS NULL OR tenant = ?8) \
      AND (tenant IS NULL OR tenant NOT IN (SELECT value FROM json_each(?9))) \
      AND NOT (legal_hold_set_at IS NOT NULL \
               AND (legal_hold_until IS NULL OR legal_hold_until > ?7)) \
    ORDER BY closed_at, exec_id \
    LIMIT ?4";

/// Whether an open recorded fork has the run `?1` in its fork lineage, as
/// on Postgres.
///
/// A recorded fork reads its record source while it runs. A reset or a new
/// fork of it walks its whole lineage and refuses a gap. So retention keeps
/// each run in the lineage until each such fork is closed.
///
/// The walk goes down from `?1` through fork rows in any state, because a
/// closed fork can have open forks below it. Each step probes the partial
/// index `idx_harvest_executions_fork_source`. The bound is one link past
/// the lineage walk, as on Postgres.
///
/// A fork is open while it runs or is paused. A `FAILED` fork with a dead
/// letter is open too, as on Postgres. A redrive deletes the dead letter
/// and reopens the run in one commit, so each snapshot sees one of the two
/// open shapes. A `CALLBACK` dead letter redrives only a delivery.
///
/// The last `WorkflowForked` marker of a fork sets its mode. A fork with no
/// marker, or a marker with no `effects` key, fails safe as recorded. A live
/// fork and a quiet live fork read no source, so they keep nothing.
const PINNED_BY_RECORDED_FORK: &str = "\
    WITH RECURSIVE descendant(id, depth) AS ( \
        SELECT f.exec_id, 1 FROM harvest_executions f \
         WHERE f.start_source = 'fork' AND f.start_source_ref = ?1 \
        UNION \
        SELECT f.exec_id, d.depth + 1 FROM descendant d \
          JOIN harvest_executions f \
            ON f.start_source = 'fork' AND f.start_source_ref = d.id \
         WHERE d.depth < 65 \
    ) \
    SELECT EXISTS ( \
        SELECT 1 FROM descendant d JOIN harvest_executions f ON f.exec_id = d.id \
         WHERE (f.state IN ('RUNNING', 'PAUSED') \
                OR (f.state = 'FAILED' AND EXISTS ( \
                    SELECT 1 FROM harvest_dead_letters dl \
                     WHERE dl.exec_id = f.exec_id \
                       AND upper(dl.task_type) <> 'CALLBACK'))) \
           AND COALESCE((SELECT json_extract(m.event_json, '$.data.effects') \
                 FROM harvest_events m \
                 WHERE m.exec_id = f.exec_id \
                   AND json_extract(m.event_json, '$.type') = 'WorkflowForked' \
                 ORDER BY m.seq DESC LIMIT 1), 'recorded') NOT IN ('live', 'live_quiet') \
    )";

/// The ages of one retention pass (issue #2471).
///
/// It mirrors the history part of the Postgres `RetentionConfig`. A tenant
/// override wins over a type override, which wins over `max_age`. A run with
/// none of them stays.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct PurgePolicy {
    /// The age of each type that has no override. `None` keeps them.
    pub max_age: Option<Duration>,
    /// The age of each named workflow type.
    pub overrides: BTreeMap<String, Duration>,
    /// The age of each run of a named tenant (issue #1977). It wins over a
    /// type override and over `max_age`.
    pub tenant_overrides: BTreeMap<String, Duration>,
    /// `true` counts the runs and removes none.
    pub dry_run: bool,
    /// The most batches of one call. `None` has no bound. A bound keeps one
    /// call short, so a caller can yield between calls.
    pub max_batches: Option<u32>,
    /// The summary tier. `None` removes a run with no trace.
    pub summary: Option<SummaryPolicy>,
    /// Where a call starts. `None` starts at the oldest run of the first
    /// scope.
    pub resume_from: Option<PurgeCursor>,
    /// The runs of one write transaction. `None` takes [`PURGE_BATCH`].
    pub batch_size: Option<u32>,
    /// The most candidate runs of one call. `None` has no bound. The
    /// Postgres tick reads at most `RetentionConfig::batch_size` candidates
    /// on each shard. The SQLite plugin sets this bound from that size.
    pub max_runs: Option<u64>,
}

impl PurgePolicy {
    /// A policy that removes nothing.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the age of each type that has no override.
    #[must_use]
    pub const fn max_age(mut self, age: Duration) -> Self {
        self.max_age = Some(age);
        self
    }

    /// Set the age of the workflow type `workflow_name`.
    #[must_use]
    pub fn override_age(mut self, workflow_name: impl Into<String>, age: Duration) -> Self {
        self.overrides.insert(workflow_name.into(), age);
        self
    }

    /// Set the age of each run of the tenant `tenant`.
    #[must_use]
    pub fn tenant_age(mut self, tenant: impl Into<String>, age: Duration) -> Self {
        self.tenant_overrides.insert(tenant.into(), age);
        self
    }

    /// Count the runs, and remove none.
    #[must_use]
    pub const fn dry_run(mut self, dry_run: bool) -> Self {
        self.dry_run = dry_run;
        self
    }

    /// Demote each removed run into a summary row under `policy`.
    #[must_use]
    pub const fn summary(mut self, policy: SummaryPolicy) -> Self {
        self.summary = Some(policy);
        self
    }

    /// Remove at most `rows` runs in one write transaction. A size of zero
    /// counts as one. A size past `u32::MAX` counts as `u32::MAX`.
    ///
    /// The size bounds the time that one transaction holds the write lock.
    /// It does not bound a call. [`run_limit`](Self::run_limit) does that.
    #[must_use]
    pub fn batch_size(mut self, rows: usize) -> Self {
        self.batch_size = Some(u32::try_from(rows).unwrap_or(u32::MAX).max(1));
        self
    }

    /// The runs of one write transaction: [`batch_size`](Self::batch_size()),
    /// or [`PURGE_BATCH`] when it is not set.
    #[must_use]
    pub const fn rows_per_batch(&self) -> u32 {
        match self.batch_size {
            Some(0) => 1,
            Some(rows) => rows,
            None => PURGE_BATCH,
        }
    }

    /// Stop each call after `batches` batches of
    /// [`rows_per_batch`](Self::rows_per_batch) runs.
    ///
    /// A call that stops early names its position in
    /// [`PurgeReport::next_cursor`]. Pass it to
    /// [`resume_from`](Self::resume_from), and the next call starts there.
    ///
    /// A call with no cursor starts at the oldest run. A real purge still
    /// resumes, because a removed run does not come back. A kept run comes
    /// back, though. Runs that an open recorded fork reads can fill each
    /// call, so a caller that loops must pass the cursor. A dry run with no
    /// cursor counts from the oldest run again, so its count is a lower
    /// bound when [`PurgeReport::complete`] is `false`.
    #[must_use]
    pub const fn batch_limit(mut self, batches: u32) -> Self {
        self.max_batches = Some(batches);
        self
    }

    /// Stop each call after it reads `runs` candidate runs, kept or removed.
    /// A bound of zero counts as one.
    ///
    /// The Postgres tick reads at most `RetentionConfig::batch_size`
    /// candidates on each shard, and this bound does the same for one call.
    /// A write transaction then reads at most the runs that are left. A call
    /// that stops early names its position in [`PurgeReport::next_cursor`],
    /// as [`batch_limit`](Self::batch_limit) does.
    #[must_use]
    pub const fn run_limit(mut self, runs: u64) -> Self {
        self.max_runs = Some(if runs == 0 { 1 } else { runs });
        self
    }

    /// Start the call at `cursor`, the [`PurgeReport::next_cursor`] of the
    /// call before. `None` starts at the oldest run.
    ///
    /// A run can become a candidate behind the cursor, for example when its
    /// fork closes. The next pass with no cursor removes it, as the next
    /// Postgres scan from the start does.
    #[must_use]
    pub fn resume_from(mut self, cursor: Option<PurgeCursor>) -> Self {
        self.resume_from = cursor;
        self
    }
}

/// Where a bounded call stopped: one scope of the pass and one position in
/// it.
#[derive(Debug, Clone, PartialEq)]
pub struct PurgeCursor {
    /// The scope of the pass that stopped.
    scope: ScopeKey,
    /// The close time of the last run read, in epoch microseconds.
    closed_at: i64,
    /// The id of the last run read.
    exec_id: Value,
}

// SQLite stores no NaN, so no stored id breaks the equality.
impl Eq for PurgeCursor {}

impl PurgeCursor {
    /// The cursor at `position` in the scope `scope`.
    #[must_use]
    pub(crate) fn at(scope: ScopeKey, (closed_at, exec_id): Position) -> Self {
        Self {
            scope,
            closed_at,
            exec_id,
        }
    }
}

/// What one retention pass removed, or would remove in a dry run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct PurgeReport {
    /// The runs removed. A dry run counts the runs it would remove.
    pub removed: u64,
    /// The same count by workflow type.
    pub by_workflow: BTreeMap<String, u64>,
    /// The summary rows that the pass wrote. A dry run writes none.
    pub summarized: u64,
    /// `true` when the pass removed nothing on purpose.
    pub dry_run: bool,
    /// `false` when the batch limit stopped the call before its end.
    pub complete: bool,
    /// The candidate runs that the call read, kept or removed.
    /// [`PurgePolicy::run_limit`] bounds this count.
    pub scanned: u64,
    /// The payload blobs that no run references after the purge.
    /// [`SqliteRuntime::release_blobs`](crate::SqliteRuntime::release_blobs)
    /// deletes them from the store. A dry run names none.
    pub released_blobs: Vec<String>,
    /// Where the next call starts, when [`complete`](Self::complete) is
    /// `false`.
    pub next_cursor: Option<PurgeCursor>,
    /// `true` when an archive failed or timed out. The pass stops at that
    /// run and keeps it.
    pub archive_failed: bool,
    /// The `DELIVERED` completion deliveries whose run was gone. A dry run
    /// reclaims none.
    pub reclaimed_deliveries: u64,
}

/// The scope of one pass, in the order of [`purge_with`].
///
/// The derived order is that order: each tenant pass by name, then each type
/// pass by name, then the global pass.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum ScopeKey {
    /// The runs of one tenant, of every type.
    Tenant(String),
    /// The runs of one type, apart from the runs of a tenant pass.
    Type(String),
    /// Every other run.
    Global,
}

/// The runs of one scoped pass.
pub struct Scope<'a> {
    /// The purge time in epoch microseconds. A hold active at it keeps a run.
    pub now_micros: i64,
    /// The one type of the pass, or `None` for every type.
    pub only: Option<&'a str>,
    /// The types that the pass leaves alone, as a JSON array.
    pub except: String,
    /// The one tenant of the pass, or `None` for every tenant.
    pub tenant: Option<&'a str>,
    /// The tenants that the pass leaves alone, as a JSON array.
    pub except_tenants: String,
    pub dry_run: bool,
    /// The summary tier. `None` removes a run with no trace.
    pub summary: Option<SummaryPolicy>,
    /// The most runs of one write transaction.
    pub batch: u32,
}

/// A position in one scope: the close time and the id of the last run
/// read.
pub type Position = (i64, Value);

/// The position before the oldest run.
pub const fn origin() -> Position {
    (i64::MIN, Value::Text(String::new()))
}

/// Remove each terminal run closed before `cutoff_micros`, with all its
/// rows. Returns the number of runs removed. A run with a hold that is
/// active at `now_micros` stays.
///
/// A candidate whose `exec_id` is not text is damaged. The purge skips it,
/// so one bad row cannot stop retention.
///
/// The purge first reclaims each orphaned `DELIVERED` delivery, as
/// [`purge_with`] does.
pub fn purge_terminal(
    conn: &mut Connection,
    now_micros: i64,
    cutoff_micros: i64,
) -> SqliteResult<u64> {
    let scope = Scope {
        now_micros,
        only: None,
        except: "[]".to_owned(),
        tenant: None,
        except_tenants: "[]".to_owned(),
        dry_run: false,
        summary: None,
        batch: PURGE_BATCH,
    };
    reclaim_orphaned_deliveries(conn)?;
    // No caller releases the blobs here. The orphan sweep deletes them.
    let mut report = PurgeReport::default();
    purge_scope(
        conn,
        cutoff_micros,
        &scope,
        origin(),
        &mut Budget {
            batches: None,
            runs: None,
        },
        &mut report,
    )?;
    Ok(report.removed)
}

/// Apply `policy` with each window counted back from `now_micros`.
///
/// Each tenant override runs its own pass on its own tenant, in name order.
/// Each type override then runs its own pass on its own type, in name order.
/// The global pass then runs on every other run. A call starts at
/// [`PurgePolicy::resume_from`], and skips each scope before it.
///
/// A real call first reclaims each orphaned `DELIVERED` delivery, as each
/// Postgres tick does. A dry run reclaims none.
pub fn purge_with(
    conn: &mut Connection,
    now_micros: i64,
    policy: &PurgePolicy,
) -> SqliteResult<PurgeReport> {
    let mut report = PurgeReport {
        dry_run: policy.dry_run,
        complete: true,
        ..PurgeReport::default()
    };
    if !policy.dry_run {
        report.reclaimed_deliveries = reclaim_orphaned_deliveries(conn)?;
    }
    let mut budget = Budget {
        batches: policy.max_batches,
        runs: policy.max_runs,
    };
    for pass in scopes(now_micros, policy)? {
        let stop = purge_scope(
            conn,
            pass.cutoff,
            &pass.scope,
            pass.from,
            &mut budget,
            &mut report,
        )?;
        if let Some((closed_at, exec_id)) = stop {
            report.complete = false;
            report.next_cursor = Some(PurgeCursor {
                scope: pass.key,
                closed_at,
                exec_id,
            });
            return Ok(report);
        }
    }
    Ok(report)
}

/// One scoped pass of a policy: its key, its cutoff, its runs and where it
/// starts.
pub struct ScopedPass<'a> {
    pub key: ScopeKey,
    /// The cutoff of the pass, in epoch microseconds.
    pub cutoff: i64,
    pub scope: Scope<'a>,
    pub from: Position,
}

/// The scoped passes of `policy`, in the order of [`purge_with`].
///
/// A pass before the cursor of [`PurgePolicy::resume_from`] is left out.
pub fn scopes(now_micros: i64, policy: &PurgePolicy) -> SqliteResult<Vec<ScopedPass<'_>>> {
    let cutoff = |age: Duration| {
        let window = i64::try_from(age.as_micros()).unwrap_or(i64::MAX);
        now_micros.saturating_sub(window)
    };
    let names: Vec<&str> = policy.overrides.keys().map(String::as_str).collect();
    let names = serde_json::to_string(&names)?;
    let tenants: Vec<&str> = policy.tenant_overrides.keys().map(String::as_str).collect();
    let tenants = serde_json::to_string(&tenants)?;
    // Each entry is the key, the one type, the one tenant and the age.
    let keys = policy
        .tenant_overrides
        .iter()
        .map(|(tenant, age)| {
            let key = ScopeKey::Tenant(tenant.clone());
            (key, None, Some(tenant.as_str()), *age)
        })
        .chain(policy.overrides.iter().map(|(name, age)| {
            let key = ScopeKey::Type(name.clone());
            (key, Some(name.as_str()), None, *age)
        }))
        .chain(
            policy
                .max_age
                .map(|age| (ScopeKey::Global, None, None, age)),
        );
    let mut passes = Vec::new();
    for (key, only, tenant, age) in keys {
        let Some(from) = start_of(policy.resume_from.as_ref(), &key) else {
            continue;
        };
        // A tenant pass takes each type. The other passes leave the runs of
        // each tenant pass alone, so a tenant age wins.
        let (except, except_tenants) = match &key {
            ScopeKey::Tenant(_) => ("[]".to_owned(), "[]".to_owned()),
            ScopeKey::Type(_) => ("[]".to_owned(), tenants.clone()),
            ScopeKey::Global => (names.clone(), tenants.clone()),
        };
        let scope = Scope {
            now_micros,
            only,
            except,
            tenant,
            except_tenants,
            dry_run: policy.dry_run,
            summary: policy.summary,
            batch: policy.rows_per_batch(),
        };
        passes.push(ScopedPass {
            key,
            cutoff: cutoff(age),
            scope,
            from,
        });
    }
    Ok(passes)
}

/// Where the scope `key` starts under the cursor `resume`. `None` skips the
/// scope, because the cursor is past it.
///
/// The scopes go in the order of [`purge_with`], which is the order of
/// [`ScopeKey`]. A scope after the cursor starts at its oldest run.
fn start_of(resume: Option<&PurgeCursor>, key: &ScopeKey) -> Option<Position> {
    let Some(cursor) = resume else {
        return Some(origin());
    };
    match key.cmp(&cursor.scope) {
        std::cmp::Ordering::Less => None,
        std::cmp::Ordering::Equal => Some((cursor.closed_at, cursor.exec_id.clone())),
        std::cmp::Ordering::Greater => Some(origin()),
    }
}

/// One scoped pass in batches, from the position `from`. It adds each
/// removed run to `report`, by type.
///
/// Each blob that no run references after a batch goes to
/// `report.released_blobs`. Each summary row that the pass writes adds one
/// to `report.summarized`.
///
/// `budget` counts down one batch per full batch, and one run per read
/// candidate. When either count is zero, the pass stops and returns its
/// position, because more may remain. It returns `None` when
/// the pass reaches the end of its scope. A run that the pass keeps still
/// moves the position, so the next call starts past it. The Postgres tick
/// moves its scan cursor the same way.
fn purge_scope(
    conn: &mut Connection,
    cutoff_micros: i64,
    scope: &Scope<'_>,
    from: Position,
    budget: &mut Budget,
    report: &mut PurgeReport,
) -> SqliteResult<Option<Position>> {
    let mut cursor = from;
    loop {
        if budget.spent() {
            return Ok(Some(cursor));
        }
        let limit = budget.cap(scope.batch);
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let rows = candidates(&tx, cutoff_micros, scope, &cursor, limit)?;
        let Some(last) = rows.last().map(|(at, id, _)| (*at, id.clone())) else {
            return Ok(None);
        };
        let mut batch = named(&rows);
        // A run that an open recorded fork reads stays. The cursor still
        // moves past it, so the pass makes progress.
        batch = unpinned(&tx, batch)?;
        let count = if scope.dry_run {
            batch.len()
        } else {
            // One bound JSON array names the batch, so each table is one
            // seek per id.
            let ids: Vec<&str> = batch.iter().map(|(id, _)| *id).collect();
            let ids = serde_json::to_string(&ids)?;
            // The summary goes in before the run goes, in one transaction.
            // So a run is never removed without its summary.
            if let Some(policy) = &scope.summary {
                report.summarized += crate::summaries::demote(&tx, &ids, policy, scope.now_micros)?;
            }
            let (count, blobs) = delete_runs(&tx, &ids)?;
            report.released_blobs.extend(blobs);
            count
        };
        tx.commit()?;
        if count == batch.len() {
            for (_, name) in &batch {
                *report.by_workflow.entry((*name).to_owned()).or_default() += 1;
            }
        }
        report.removed += count as u64;
        report.scanned += rows.len() as u64;
        budget.read(rows.len() as u64);
        if rows.len() < limit as usize {
            return Ok(None);
        }
        if let Some(left) = &mut budget.batches {
            *left -= 1;
        }
        cursor = last;
    }
}

/// What is left of the bounds of one call.
struct Budget {
    /// The full batches that are left. `None` has no bound.
    batches: Option<u32>,
    /// The candidate runs that are left. `None` has no bound.
    runs: Option<u64>,
}

impl Budget {
    /// Whether either bound is at zero.
    const fn spent(&self) -> bool {
        matches!(self.batches, Some(0)) || matches!(self.runs, Some(0))
    }

    /// `batch`, cut to the runs that are left.
    fn cap(&self, batch: u32) -> u32 {
        cap_runs(batch, self.runs)
    }

    /// Take `rows` read candidates off the runs that are left.
    const fn read(&mut self, rows: u64) {
        if let Some(left) = &mut self.runs {
            *left = left.saturating_sub(rows);
        }
    }
}

/// `batch`, cut to the `runs` that are left. `None` keeps `batch`.
#[must_use]
pub fn cap_runs(batch: u32, runs: Option<u64>) -> u32 {
    runs.map_or(batch, |left| {
        batch.min(u32::try_from(left).unwrap_or(u32::MAX))
    })
}

/// One candidate row: its close time, its id and its workflow name.
pub type CandidateRow = (i64, Value, Value);

/// At most `limit` candidates of `scope` after `cursor`, oldest first.
pub fn candidates(
    conn: &Connection,
    cutoff_micros: i64,
    scope: &Scope<'_>,
    cursor: &Position,
    limit: u32,
) -> SqliteResult<Vec<CandidateRow>> {
    Ok(conn
        .prepare_cached(CANDIDATES)?
        .query_map(
            params![
                cutoff_micros,
                cursor.0,
                cursor.1,
                limit,
                scope.only,
                scope.except,
                scope.now_micros,
                scope.tenant,
                scope.except_tenants
            ],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?
        .collect::<Result<_, _>>()?)
}

/// The id and the workflow name of each row of `rows`.
///
/// A row whose `exec_id` is not text is damaged. It is left out, so one bad
/// row cannot stop retention.
pub fn named(rows: &[CandidateRow]) -> Vec<(&str, &str)> {
    rows.iter()
        .filter_map(|(_, id, name)| match (id, name) {
            (Value::Text(id), Value::Text(name)) => Some((id.as_str(), name.as_str())),
            (Value::Text(id), _) => Some((id.as_str(), "")),
            _ => None,
        })
        .collect()
}

/// The runs of `batch` that no open recorded fork reads.
pub fn unpinned<'a>(
    tx: &Connection,
    batch: Vec<(&'a str, &'a str)>,
) -> SqliteResult<Vec<(&'a str, &'a str)>> {
    let mut pinned = tx.prepare_cached(PINNED_BY_RECORDED_FORK)?;
    let mut kept = Vec::with_capacity(batch.len());
    for run in batch {
        if !pinned.query_row([run.0], |row| row.get::<_, bool>(0))? {
            kept.push(run);
        }
    }
    Ok(kept)
}

/// Delete every row of each run in `ids`, a JSON array of run ids.
///
/// Returns the runs removed and the blobs that no run references after the
/// delete. A blob that another run still references stays, as a blob of a
/// continue-as-new successor or of a fork does.
pub fn delete_runs(tx: &Connection, ids: &str) -> SqliteResult<(usize, Vec<String>)> {
    let blobs = crate::payload_refs::keys_of_runs(tx, ids)?;
    for (table, filter) in FILTERED_RUN_TABLES {
        tx.execute(
            &format!(
                "DELETE FROM {table} \
                 WHERE exec_id IN (SELECT value FROM json_each(?1)) AND {filter}"
            ),
            [ids],
        )?;
    }
    let mut deleted = 0;
    for table in RUN_TABLES {
        deleted = tx.execute(
            &format!("DELETE FROM {table} WHERE exec_id IN (SELECT value FROM json_each(?1))"),
            [ids],
        )?;
    }
    let still_referenced = crate::payload_refs::referenced_keys(tx, &blobs)?;
    let released = blobs
        .into_iter()
        .filter(|key| !still_referenced.contains(key))
        .collect();
    // The last delete is the execution rows, so it counts the runs.
    Ok((deleted, released))
}

/// Delete each `DELIVERED` completion delivery whose run is gone. Returns
/// the rows deleted.
///
/// The Postgres tick runs the same reclaim once per pass, before its
/// candidates. Each batch of at most [`PURGE_BATCH`] rows is one short write
/// transaction. The read and the delete of a batch are in one transaction,
/// so no run comes back between them.
///
/// # Errors
///
/// Returns a persistence error.
pub fn reclaim_orphaned_deliveries(conn: &mut Connection) -> SqliteResult<u64> {
    let mut cursor = (i64::MIN, i64::MIN);
    let mut total = 0;
    loop {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let rows: Vec<(i64, i64)> = tx
            .prepare_cached(ORPHANED_DELIVERIES)?
            .query_map(params![cursor.0, cursor.1, PURGE_BATCH], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .collect::<Result<_, _>>()?;
        let mut delete = tx.prepare_cached(DELETE_DELIVERY)?;
        for (_, rowid) in &rows {
            total += delete.execute([rowid])? as u64;
        }
        drop(delete);
        tx.commit()?;
        match rows.last() {
            Some(last) if rows.len() == PURGE_BATCH as usize => cursor = *last,
            _ => return Ok(total),
        }
    }
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;

    use autumn_harvest::event::ForkEffects;

    use rusqlite::types::Value;

    use super::{
        CANDIDATES, FILTERED_RUN_TABLES, ORPHANED_DELIVERIES, PINNED_BY_RECORDED_FORK, PurgeCursor,
        RUN_TABLES, ScopeKey, origin, start_of,
    };
    use crate::schema;

    fn plan(conn: &Connection, sql: &str) -> String {
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(3))
            .unwrap()
            .map(Result::unwrap)
            .collect::<Vec<_>>();
        rows.join("\n")
    }

    // Each batch is a set of index seeks. A full scan of a run table would
    // make a large purge quadratic.
    #[test]
    fn the_purge_uses_an_index_for_every_table() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(schema::SCHEMA).unwrap();
        schema::migrate(&conn).unwrap();
        conn.execute_batch(crate::entity_state::PROJECTION).unwrap();
        crate::outbox::install(&conn).unwrap();

        let candidates = plan(
            &conn,
            &CANDIDATES
                .replace("?1", "0")
                .replace("?2", "0")
                .replace("?3", "''")
                .replace("?4", "256")
                .replace("?5", "'w'")
                .replace("?6", "'[]'")
                .replace("?7", "0")
                .replace("?8", "'acme'")
                .replace("?9", "'[]'"),
        );
        assert!(
            candidates.contains("idx_harvest_executions_closed")
                && !candidates.contains("TEMP B-TREE"),
            "{candidates}"
        );
        for table in RUN_TABLES {
            let delete = plan(
                &conn,
                &format!(
                    "DELETE FROM {table} WHERE exec_id IN (SELECT value FROM json_each('[]'))"
                ),
            );
            assert!(
                !delete.contains(&format!("SCAN {table}")),
                "{table}: {delete}"
            );
        }
        for (table, filter) in FILTERED_RUN_TABLES {
            let delete = plan(
                &conn,
                &format!(
                    "DELETE FROM {table} \
                     WHERE exec_id IN (SELECT value FROM json_each('[]')) AND {filter}"
                ),
            );
            assert!(
                delete.contains(&format!("SEARCH {table} USING INDEX"))
                    && delete.contains("(exec_id=?)"),
                "{table}: {delete}"
            );
        }
    }

    // The reclaim seeks the `DELIVERED` rows in index order, and probes the
    // run of each one by key. A sort or a scan would grow with every
    // delivery of the file.
    #[test]
    fn the_reclaim_seeks_the_delivered_rows() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(schema::SCHEMA).unwrap();
        schema::migrate(&conn).unwrap();

        let reclaim = plan(
            &conn,
            &ORPHANED_DELIVERIES
                .replace("?1", "0")
                .replace("?2", "0")
                .replace("?3", "256"),
        );
        assert!(
            reclaim.contains("idx_harvest_completion_deliveries_due")
                && !reclaim.contains("TEMP B-TREE")
                && !reclaim.contains("SCAN harvest_executions"),
            "{reclaim}"
        );
    }

    // The fork pin walks the fork rows below a candidate. Each step probes
    // the partial index of fork sources, so a run with no fork costs one seek.
    #[test]
    fn the_fork_pin_uses_the_fork_source_index() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(schema::SCHEMA).unwrap();
        schema::migrate(&conn).unwrap();

        let pin = plan(&conn, &PINNED_BY_RECORDED_FORK.replace("?1", "'e1'"));
        assert!(pin.contains("idx_harvest_executions_fork_source"), "{pin}");
        assert!(!pin.contains("SCAN harvest_executions"), "{pin}");
    }

    /// The labels in the `NOT IN` list of a pin query.
    fn skipped_labels(sql: &str) -> Vec<&str> {
        let list = sql
            .split("NOT IN (")
            .nth(1)
            .and_then(|rest| rest.split(')').next());
        list.unwrap_or_default()
            .split(',')
            .map(|label| label.trim().trim_matches('\''))
            .collect()
    }

    // Each live mode reads no source, so the pin skips it. The match fails to
    // compile when a new mode comes, so the list cannot drift.
    #[test]
    fn the_fork_pin_skips_each_live_mode() {
        let modes = |effects: ForkEffects| match effects {
            ForkEffects::Recorded | ForkEffects::Live | ForkEffects::LiveQuiet => effects,
        };
        let skipped = skipped_labels(PINNED_BY_RECORDED_FORK);
        for effects in [
            ForkEffects::Recorded,
            ForkEffects::Live,
            ForkEffects::LiveQuiet,
        ]
        .map(modes)
        {
            assert_eq!(
                skipped.contains(&effects.as_str()),
                effects.is_live(),
                "{effects:?}"
            );
        }
    }

    // A call resumes in the scope of its cursor. It skips each scope before
    // it, and starts each scope after it at the oldest run.
    #[test]
    fn a_cursor_resumes_in_its_own_scope() {
        let ty = |name: &str| ScopeKey::Type(name.to_owned());
        let tenant = |name: &str| ScopeKey::Tenant(name.to_owned());
        let at = |scope: ScopeKey| PurgeCursor {
            scope,
            closed_at: 7,
            exec_id: Value::Text("e7".to_owned()),
        };
        let position = Some((7, Value::Text("e7".to_owned())));

        let mid = at(ty("b"));
        assert_eq!(start_of(Some(&mid), &tenant("z")), None);
        assert_eq!(start_of(Some(&mid), &ty("a")), None);
        assert_eq!(start_of(Some(&mid), &ty("b")), position);
        assert_eq!(start_of(Some(&mid), &ty("c")), Some(origin()));
        assert_eq!(start_of(Some(&mid), &ScopeKey::Global), Some(origin()));

        let in_tenant = at(tenant("m"));
        assert_eq!(start_of(Some(&in_tenant), &tenant("a")), None);
        assert_eq!(start_of(Some(&in_tenant), &tenant("m")), position);
        assert_eq!(start_of(Some(&in_tenant), &ty("a")), Some(origin()));

        let global = at(ScopeKey::Global);
        assert_eq!(start_of(Some(&global), &ty("z")), None);
        assert_eq!(start_of(Some(&global), &ScopeKey::Global), position);

        assert_eq!(start_of(None, &tenant("a")), Some(origin()));
        assert_eq!(start_of(None, &ScopeKey::Global), Some(origin()));
    }
}
