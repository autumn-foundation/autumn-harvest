//! The inbox of the control database, for a write to a slot file that
//! another process or host drives.
//!
//! Only the driver of a file writes it. A relay that must signal, cancel or
//! await a run in a file that it cannot open posts the op here instead. The
//! driver of the target file applies the op, and the relay reads the
//! outcome.
//!
//! ```text
//! relay: no driver here ──► post (delivery id, file key, op): PENDING
//! owner sweep, each tick and at each commit on the control database:
//!   the files of the owned slots with PENDING rows
//!   open the file ──► apply_inbox: the op and the applied set, one tx
//!   mark the row DONE with the outcome and the epoch of the open
//! relay: next try ──► read the DONE outcome ──► record it in the caller
//! ```
//!
//! - The delivery id comes from the caller history and the target run. So
//!   a retry posts the same row, and a second post changes nothing.
//! - The applied set of the target file commits with the apply. A crash
//!   before the DONE write then never applies the row twice.
//! - A DONE write under an older epoch than the row changes nothing. So a
//!   host that lost its range never overwrites the outcome of the new
//!   owner.
//! - DONE rows stay for `rpo_secs + lease_secs`. A takeover can restore a
//!   copy of the file that lacks some applies. The first open under a new
//!   epoch re-applies each DONE row that the applied set of the file lacks.
//! - An await of a live run is not final. Its row stays PENDING, and each
//!   sweep reads the run again.
//! - A miss inside the grace window of the request is not final either.
//!   The relay puts the row back to PENDING, so a run that appears late
//!   still gets the op.
//! - A drain reads a bounded number of rows. The next drain of the file
//!   resumes after the last row, and wraps to the oldest row at the end. So
//!   pending awaits of live runs never hide a later row. The sweep keeps a
//!   cursor over the files in the same way.
//! - A front process posts its writes here too, with a `front` op. The
//!   driver claims each one before it applies it through its own handle. A
//!   withdraw leaves a claimed row. See [`super::front`].
//! - A front read answer can hold payloads of many runs, so no run names
//!   its row. An erasure of any run tombstones each DONE read answer, and a
//!   read DONE write after an erasure tombstones its own answer.
//! - A drain answers a front read on its own task. So a slow replay never
//!   holds a later row of the file.
//! - Each commit on the control database wakes the sweep, the relay and
//!   each waiting front of every process. See [`super::control_watch`].
//!   The tick stays the floor.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::ExecutionId;
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest_sqlite::{InboxOp, InboxOutcome, open_field, seal_field};
use autumn_web::db::RuntimeConnection;
use autumn_web::db::fleet::FleetError;
use autumn_web::fleet_layout::FleetDbKey;
use diesel::sql_types::{BigInt, Nullable, Text};
use diesel_async::pooled_connection::deadpool::Pool;
use diesel_async::{RunQueryDsl as _, SimpleAsyncConnection as _};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::control_watch::{ControlWake, ControlWatch};
use super::fleet::HarvestFleet;
use super::front::{CONTROL_KEY, FrontOp};
use super::handle::{HarvestSqlite, HarvestSqliteError};

/// DDL of the inbox table on the control database.
///
/// Times are epoch milliseconds. `target_key` names the file of the target,
/// and `routing_slot` lets a host read the rows of its own slot ranges only.
/// `op` and `outcome` hold JSON. `epoch` is the ownership epoch of the DONE
/// write, or 0. `target_exec` names the run whose data the row holds, so an
/// erasure of that run finds the row. A post sets it when the op names a
/// run, and the DONE write sets it from the answer. `claimed_at` is the
/// time at which a drain took a front row to apply it. A withdraw leaves
/// such a row. [`Inbox::open`] adds both columns to an older table, and
/// builds the index of `target_exec` after it.
///
/// `harvest_fleet_inbox_erased` records each run that the erase route
/// erased, with the time in epoch milliseconds. A DONE write reads it, so a
/// drain that applied an op before the erasure writes no payload back. The
/// prune removes a record after the keep window.
///
/// `harvest_fleet_change_marks` holds one change count for each owner host.
/// A host adds the changes of the files that it drives to its own row. A
/// change stream on another host reads the rows, so it hears a run on a
/// slot that is not on its volume. See [`super::change_feed`].
pub const SCHEMA_SQL: &str = "\
CREATE TABLE IF NOT EXISTS harvest_fleet_inbox (
    delivery_id  TEXT   PRIMARY KEY,
    target_key   TEXT   NOT NULL,
    routing_slot BIGINT NOT NULL,
    op           TEXT   NOT NULL,
    state        TEXT   NOT NULL DEFAULT 'PENDING' CHECK (state IN ('PENDING', 'DONE')),
    outcome      TEXT,
    epoch        BIGINT NOT NULL DEFAULT 0,
    posted_at    BIGINT NOT NULL,
    done_at      BIGINT,
    target_exec  TEXT,
    claimed_at   BIGINT
);
CREATE INDEX IF NOT EXISTS idx_harvest_fleet_inbox_pending
    ON harvest_fleet_inbox (target_key, posted_at, delivery_id)
    WHERE state = 'PENDING';
CREATE INDEX IF NOT EXISTS idx_harvest_fleet_inbox_done
    ON harvest_fleet_inbox (target_key, done_at)
    WHERE state = 'DONE';
CREATE TABLE IF NOT EXISTS harvest_fleet_inbox_erased (
    target_exec  TEXT   PRIMARY KEY,
    erased_at    BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS harvest_fleet_change_marks (
    owner_id     TEXT   PRIMARY KEY,
    seq          BIGINT NOT NULL,
    marked_at    BIGINT NOT NULL
);";

/// Whether the inbox table has a column. A table of an older build lacks
/// the newer columns.
const HAS_COLUMN_SQL: &str = "SELECT COUNT(*) AS n FROM pragma_table_info('harvest_fleet_inbox') \
     WHERE name = ?";

/// A column that a table of an older build lacks, and its add.
struct Column {
    name: &'static str,
    add: &'static str,
}

/// The columns that [`Inbox::open`] adds to a table of an older build.
const ADDED_COLUMNS: [Column; 2] = [
    Column {
        name: "target_exec",
        add: "ALTER TABLE harvest_fleet_inbox ADD COLUMN target_exec TEXT",
    },
    Column {
        name: "claimed_at",
        add: "ALTER TABLE harvest_fleet_inbox ADD COLUMN claimed_at BIGINT",
    },
];

/// The index that an erasure reads. It needs the column, so it comes after
/// the column add.
const TARGET_INDEX_SQL: &str = "CREATE INDEX IF NOT EXISTS idx_harvest_fleet_inbox_target \
     ON harvest_fleet_inbox (target_exec) WHERE target_exec IS NOT NULL";

/// The rows that hold data of a run, in either state.
const OF_TARGET_SQL: &str = "SELECT delivery_id, op, outcome FROM harvest_fleet_inbox \
     WHERE target_exec = ?";

/// Record that the erase route erased a run. A DONE write for the run
/// after this tombstones its row in the same transaction.
const ERASED_SQL: &str = "INSERT INTO harvest_fleet_inbox_erased (target_exec, erased_at) \
     VALUES (?, ?) \
     ON CONFLICT (target_exec) DO UPDATE SET erased_at = excluded.erased_at";

/// The row `delivery_id` when it names a run that the erase route erased.
const OF_ERASED_SQL: &str = "SELECT delivery_id, op, outcome FROM harvest_fleet_inbox \
     WHERE delivery_id = ? \
     AND target_exec IN (SELECT target_exec FROM harvest_fleet_inbox_erased)";

/// The DONE rows of front reads. A read answer can hold data of many runs,
/// so no run names the row. An erasure tombstones each such answer.
const READ_ROWS_SQL: &str = "SELECT delivery_id, op, outcome FROM harvest_fleet_inbox \
     WHERE state = 'DONE' AND json_extract(op, '$.write.kind') = 'read_file'";

/// The row `delivery_id` when it is a front read that an erasure can race.
/// A read that the driver applied before an erasure can write its DONE
/// answer after it. So an erasure at or after the post tombstones it.
const OF_ERASED_READ_SQL: &str = "SELECT delivery_id, op, outcome FROM harvest_fleet_inbox \
     WHERE delivery_id = ? AND json_extract(op, '$.write.kind') = 'read_file' \
     AND EXISTS (SELECT 1 FROM harvest_fleet_inbox_erased AS erased \
                 WHERE erased.erased_at >= harvest_fleet_inbox.posted_at)";

/// Remove the erasure records older than a time.
const PRUNE_ERASED_SQL: &str = "DELETE FROM harvest_fleet_inbox_erased WHERE erased_at < ?";

/// Replace the op and the outcome of a row with their tombstoned forms.
const ERASE_SQL: &str = "UPDATE harvest_fleet_inbox SET op = ?, outcome = ? WHERE delivery_id = ?";

/// Post a row. A second post of the same delivery id changes nothing.
const POST_SQL: &str = "INSERT INTO harvest_fleet_inbox \
     (delivery_id, target_key, routing_slot, op, posted_at, target_exec) \
     VALUES (?, ?, ?, ?, ?, ?) \
     ON CONFLICT (delivery_id) DO NOTHING";

/// The outcome of a DONE row.
const OUTCOME_SQL: &str =
    "SELECT outcome FROM harvest_fleet_inbox WHERE delivery_id = ? AND state = 'DONE'";

/// Mark a row DONE, under the epoch rule. An ownership epoch only grows.
/// A write under an older epoch than the row changes nothing. A write that
/// names no run keeps the run of the post.
const DONE_SQL: &str = "UPDATE harvest_fleet_inbox \
     SET state = 'DONE', outcome = ?, target_exec = COALESCE(?, target_exec), epoch = ?, \
     done_at = ? \
     WHERE delivery_id = ? AND epoch <= ?";

/// Put a DONE miss back to PENDING. The row keeps its post time, so the
/// drain cursor reaches it in its old place. It keeps the run of the post
/// too. The outcome check makes the write lose to any other DONE write.
const REARM_SQL: &str = "UPDATE harvest_fleet_inbox \
     SET state = 'PENDING', outcome = NULL, done_at = NULL \
     WHERE delivery_id = ? AND state = 'DONE' AND outcome = ?";

/// One page of the PENDING rows of a file, after a cursor, oldest first.
/// An await of a live run stays PENDING, so the cursor pages past it.
const PENDING_SQL: &str = "SELECT delivery_id, op, posted_at FROM harvest_fleet_inbox \
     WHERE target_key = ? AND state = 'PENDING' \
     AND (posted_at > ? OR (posted_at = ? AND delivery_id > ?)) \
     ORDER BY posted_at, delivery_id LIMIT ?";

/// The DONE rows of a file since a time, for a re-apply.
const DONE_SINCE_SQL: &str = "SELECT delivery_id, op, done_at AS posted_at \
     FROM harvest_fleet_inbox \
     WHERE target_key = ? AND state = 'DONE' AND done_at >= ? \
     ORDER BY done_at, delivery_id";

/// Withdraw a PENDING row that no drain claimed. A DONE row stays, and so
/// does a claimed row.
const WITHDRAW_SQL: &str = "DELETE FROM harvest_fleet_inbox \
     WHERE delivery_id = ? AND state = 'PENDING' AND claimed_at IS NULL";

/// Claim a PENDING row for an apply. A second claim keeps the first time.
/// A withdrawn row has no row to claim.
const CLAIM_SQL: &str = "UPDATE harvest_fleet_inbox \
     SET claimed_at = COALESCE(claimed_at, ?) \
     WHERE delivery_id = ? AND state = 'PENDING'";

/// Remove a DONE row. A front removes the row of a read once it holds the
/// answer.
const DISCARD_SQL: &str =
    "DELETE FROM harvest_fleet_inbox WHERE delivery_id = ? AND state = 'DONE'";

/// Remove the DONE rows older than a time.
/// Add changes to the change count of one owner host.
const MARK_CHANGES_SQL: &str = "INSERT INTO harvest_fleet_change_marks (owner_id, seq, marked_at) \
     VALUES (?, ?, ?) \
     ON CONFLICT (owner_id) DO UPDATE SET seq = seq + excluded.seq, marked_at = excluded.marked_at";

/// The change count of each owner host.
const CHANGE_MARKS_SQL: &str = "SELECT owner_id, seq FROM harvest_fleet_change_marks";

const PRUNE_SQL: &str = "DELETE FROM harvest_fleet_inbox WHERE state = 'DONE' AND done_at < ?";

/// The files with PENDING rows after a cursor, in key order. With `ranges`
/// slot ranges, the read keeps the rows of those ranges only.
fn keys_sql(ranges: usize) -> String {
    let mut sql = String::from(
        "SELECT DISTINCT target_key FROM harvest_fleet_inbox \
         WHERE state = 'PENDING' AND target_key > ?",
    );
    if ranges > 0 {
        let any = vec!["routing_slot BETWEEN ? AND ?"; ranges].join(" OR ");
        sql.push_str(" AND (");
        sql.push_str(&any);
        sql.push(')');
    }
    sql.push_str(" ORDER BY target_key LIMIT ?");
    sql
}

/// The rows of one page.
const PAGE: i64 = 64;

/// The most pages that one drain or one sweep reads.
const PAGES: usize = 64;

/// The page bounds of each pass over the inbox.
#[derive(Debug, Clone, Copy)]
pub struct Paging {
    /// The rows of one page.
    page: i64,
    /// The most pages that one pass reads.
    pages: usize,
}

impl Paging {
    /// The bounds of a deployment: [`PAGES`] pages of [`PAGE`] rows.
    pub(crate) const DEFAULT: Self = Self {
        page: PAGE,
        pages: PAGES,
    };

    /// Bounds of `pages` pages of `page` rows each.
    #[cfg(test)]
    pub(crate) const fn new(page: i64, pages: usize) -> Self {
        Self { page, pages }
    }

    /// Whether a page of `rows` rows is short, so the pass reached the end.
    fn is_short(self, rows: usize) -> bool {
        rows < usize::try_from(self.page).unwrap_or(usize::MAX)
    }
}

/// The op of a row: a relay op, or the write of a front process.
///
/// A relay op carries the tag `op`, and a front op the tag `front`. So a
/// row parses as one kind only.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum Posted {
    /// A signal, a cancel or an await of the relay.
    Relay(InboxOp),
    /// A write of a front process. It is boxed, as the larger variant.
    Front(Box<FrontOp>),
}

/// What the relay reads of an inbox row.
#[derive(Debug)]
pub enum Settled {
    /// No owner applied the row yet, or no row has the id.
    Open,
    /// The row held a miss inside the grace window. It is PENDING again.
    Rearmed,
    /// The final outcome of the row.
    Final(InboxOutcome),
}

/// One PENDING row.
#[derive(diesel::QueryableByName)]
struct Stored {
    #[diesel(sql_type = Text)]
    delivery_id: String,
    #[diesel(sql_type = Text)]
    op: String,
    #[diesel(sql_type = BigInt)]
    posted_at: i64,
}

/// The inbox on the control database.
pub struct Inbox {
    pool: Pool<RuntimeConnection>,
    /// How long a DONE row stays: `rpo_secs + lease_secs`.
    keep: Duration,
    /// One apply of a front row at a time for each file. The applied set
    /// and the apply are two calls, so two drains of one file must not
    /// meet between them.
    fronts: std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// The watcher of the control database, or `None` for an in-memory
    /// one. Its wake ends the wait of a drain, a relay and a front.
    watch: Option<ControlWatch>,
    /// The page bounds of each pass.
    paging: Paging,
    /// The position of the pass over the PENDING rows of each file, after
    /// the last row that a bounded pass read. A file with no entry starts
    /// at its oldest row.
    cursors: std::sync::Mutex<HashMap<String, Cursor>>,
    /// The front reads that a task of this process answers now. A later
    /// pass skips them, so one read runs one replay at a time.
    reading: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    /// When a front row of each routing slot last went unclaimed until its
    /// deadline. A fan-out reads it to skip the other slots of a silent
    /// owner host.
    silent: std::sync::Mutex<HashMap<i64, std::time::Instant>>,
    /// The inbox key of the control file of this volume. See
    /// [`CONTROL_KEY`].
    control_key: String,
    /// The codecs that seal and open the payload fields of each row, as the
    /// task market seals its rows. See [`Inbox::with_codecs`].
    codecs: PayloadCodecs,
}

/// A position in the PENDING rows of a file: the post time and the id of
/// the last row read.
type Cursor = (i64, String);

/// The position before the oldest row.
const START: Cursor = (i64::MIN, String::new());

impl std::fmt::Debug for Inbox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Inbox")
            .field("keep", &self.keep)
            .finish_non_exhaustive()
    }
}

impl Inbox {
    /// Create the inbox table on the control database, and return the
    /// inbox. A DONE row stays for `keep`.
    ///
    /// # Errors
    ///
    /// Returns a message when no connection is available or the DDL fails.
    pub async fn open(pool: Pool<RuntimeConnection>, keep: Duration) -> Result<Self, String> {
        Self::open_paged(pool, keep, Paging::DEFAULT).await
    }

    /// As [`open`](Self::open), with the page bounds `paging` for each
    /// pass.
    ///
    /// # Errors
    ///
    /// As [`open`](Self::open).
    pub(crate) async fn open_paged(
        pool: Pool<RuntimeConnection>,
        keep: Duration,
        paging: Paging,
    ) -> Result<Self, String> {
        let mut conn = pool
            .get()
            .await
            .map_err(|error| format!("inbox table: no connection: {error}"))?;
        conn.batch_execute(SCHEMA_SQL)
            .await
            .map_err(|error| format!("inbox table: {error}"))?;
        add_columns(&mut conn).await?;
        drop(conn);
        // A watcher that fails to start costs latency only: each reader
        // still wakes on its tick.
        let watch = ControlWatch::of_pool(&pool).await.unwrap_or_else(|error| {
            tracing::warn!(%error, "no watcher of the control database: the inbox wakes on its tick");
            None
        });
        Ok(Self {
            pool,
            keep,
            fronts: std::sync::Mutex::default(),
            watch,
            paging,
            cursors: std::sync::Mutex::default(),
            reading: Arc::default(),
            silent: std::sync::Mutex::default(),
            control_key: CONTROL_KEY.to_owned(),
            codecs: PayloadCodecs::default(),
        })
    }

    /// The inbox with `key` as the key of the control file of this volume.
    #[must_use]
    pub fn for_control(mut self, key: String) -> Self {
        self.control_key = key;
        self
    }

    /// The inbox key of the control file of this volume.
    pub fn control_key(&self) -> &str {
        &self.control_key
    }

    /// This inbox, with the payload codecs `codecs` of the app.
    ///
    /// Each payload field of a row takes the rule that the file of its run
    /// uses for it. A signal payload, the input of a start or an update and
    /// each output take the event rule. A memo and the context headers
    /// take the column rule. So the control database holds no payload that
    /// the file encodes, as for a row of the task market. Every process of
    /// the fleet must hold the same codecs, as for the market. A row of an
    /// older build holds clear fields, and a read takes them as they are.
    #[must_use]
    pub fn with_codecs(mut self, codecs: PayloadCodecs) -> Self {
        self.codecs = codecs;
        self
    }

    /// Note that no driver claimed a front row of the routing slot `slot`
    /// before its deadline.
    pub(crate) fn note_silent(&self, slot: i64) {
        self.silent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(slot, std::time::Instant::now());
    }

    /// Whether a front row of the routing slot `slot` went unclaimed until
    /// its deadline at `since` or later.
    pub(crate) fn silent_since(&self, slot: i64, since: std::time::Instant) -> bool {
        self.silent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&slot)
            .is_some_and(|noted| *noted >= since)
    }

    /// A wake that fires at each commit on the control database after this
    /// call. With no watcher, it never fires.
    pub(crate) fn wake(&self) -> ControlWake {
        self.watch
            .as_ref()
            .map_or_else(ControlWake::never, ControlWatch::subscribe)
    }

    /// Post `op` for the file `key` under the delivery id `id`. A row of
    /// the id that exists stays as it is. The tests post through it.
    ///
    /// # Errors
    ///
    /// Returns a message when the write fails.
    #[cfg(test)]
    pub async fn post(&self, id: &str, key: &FleetDbKey, op: &InboxOp) -> Result<(), String> {
        self.post_to(id, &key.name(), i64::from(key.routing_slot()), op)
            .await
    }

    /// Post `op` for the file of the inbox key `name`, whose routing slot is
    /// `slot`, under the delivery id `id`. A row of the id that exists stays
    /// as it is. The relay posts an op for the control file with
    /// [`Inbox::control_key`] and the slot -1.
    ///
    /// # Errors
    ///
    /// Returns a message when the write fails.
    pub(crate) async fn post_to(
        &self,
        id: &str,
        name: &str,
        slot: i64,
        op: &InboxOp,
    ) -> Result<(), String> {
        let target = op.target();
        let op = sealed_text(&self.codecs, op).map_err(|error| format!("inbox post: {error}"))?;
        self.post_json(id, (name, slot), op, Some(target)).await
    }

    /// Post the front op `op` for the file `name`, whose routing slot is
    /// `slot`, under the id `id`.
    ///
    /// # Errors
    ///
    /// Returns a message when the write fails.
    pub(crate) async fn post_front(
        &self,
        id: &str,
        name: &str,
        slot: i64,
        op: &FrontOp,
    ) -> Result<(), String> {
        let target = op.exec();
        let op = sealed_text(&self.codecs, op).map_err(|error| format!("inbox post: {error}"))?;
        self.post_json(id, (name, slot), op, target).await
    }

    /// Withdraw the PENDING row `id`. Returns `false` when the row is DONE,
    /// claimed or gone. The driver then applies a claimed row.
    ///
    /// # Errors
    ///
    /// Returns a message when the write fails.
    pub(crate) async fn withdraw(&self, id: &str) -> Result<bool, String> {
        self.write(
            diesel::sql_query(WITHDRAW_SQL)
                .into_boxed::<autumn_web::db::RuntimeBackend>()
                .bind::<Text, _>(id.to_owned()),
        )
        .await
        .map(|changed| changed > 0)
    }

    /// Claim the PENDING row `id` for an apply. Returns `false` when the
    /// row is DONE or gone, so a withdrawn row never applies.
    ///
    /// # Errors
    ///
    /// Returns a message when the write fails.
    pub(crate) async fn claim(&self, id: &str) -> Result<bool, String> {
        self.write(
            diesel::sql_query(CLAIM_SQL)
                .into_boxed::<autumn_web::db::RuntimeBackend>()
                .bind::<BigInt, _>(now_ms())
                .bind::<Text, _>(id.to_owned()),
        )
        .await
        .map(|changed| changed > 0)
    }

    /// Remove the DONE row `id`. A front calls it for a read once it holds
    /// the answer, so the row of a read keeps no answer.
    ///
    /// # Errors
    ///
    /// Returns a message when the write fails.
    pub(crate) async fn discard(&self, id: &str) -> Result<(), String> {
        self.write(
            diesel::sql_query(DISCARD_SQL)
                .into_boxed::<autumn_web::db::RuntimeBackend>()
                .bind::<Text, _>(id.to_owned()),
        )
        .await
        .map(|_| ())
    }

    /// Post the op JSON `op` for the file and routing slot `file`. `target`
    /// names the run of the op, if any. A row of the id that exists stays
    /// as it is.
    async fn post_json(
        &self,
        id: &str,
        (name, slot): (&str, i64),
        op: String,
        target: Option<ExecutionId>,
    ) -> Result<(), String> {
        let (id, name) = (id.to_owned(), name.to_owned());
        let now = now_ms();
        self.write(
            diesel::sql_query(POST_SQL)
                .into_boxed::<autumn_web::db::RuntimeBackend>()
                .bind::<Text, _>(id)
                .bind::<Text, _>(name)
                .bind::<BigInt, _>(slot)
                .bind::<Text, _>(op)
                .bind::<BigInt, _>(now)
                .bind::<Nullable<Text>, _>(target.map(|target| target.to_string())),
        )
        .await
        .map(|_| ())
    }

    /// The outcome of the row `id` once it is DONE, else `None`.
    ///
    /// # Errors
    ///
    /// Returns a message when the read fails or the outcome is corrupt.
    pub async fn outcome(&self, id: &str) -> Result<Option<InboxOutcome>, String> {
        #[derive(diesel::QueryableByName)]
        struct Row {
            #[diesel(sql_type = diesel::sql_types::Nullable<Text>)]
            outcome: Option<String>,
        }
        let mut conn = self
            .pool
            .get()
            .await
            .map_err(|error| format!("inbox read: no connection: {error}"))?;
        let rows: Vec<Row> = diesel::sql_query(OUTCOME_SQL)
            .bind::<Text, _>(id)
            .load(&mut *conn)
            .await
            .map_err(|error| format!("inbox read: {error}"))?;
        rows.into_iter()
            .find_map(|row| row.outcome)
            .map(|json| {
                InboxOutcome::open_json(&self.codecs, &json)
                    .map_err(|error| format!("inbox outcome: {}", unopened(&error)))
            })
            .transpose()
    }

    /// What the relay reads of the row `id`.
    ///
    /// With `rearm`, a miss is not final, because the run can still
    /// appear. The row goes back to PENDING, so the next drain reads its
    /// file again. The relay sets `rearm` only inside the grace window of
    /// the request. So a target that never appears still fails after the
    /// window, and a miss never cycles past it.
    ///
    /// # Errors
    ///
    /// Returns a message when a read or a write fails, or the outcome is
    /// corrupt.
    pub(crate) async fn settled(&self, id: &str, rearm: bool) -> Result<Settled, String> {
        let Some(outcome) = self.outcome(id).await? else {
            return Ok(Settled::Open);
        };
        if !(rearm && outcome.is_miss()) {
            return Ok(Settled::Final(outcome));
        }
        if self.rearm(id, &outcome).await? {
            return Ok(Settled::Rearmed);
        }
        Ok(self
            .outcome(id)
            .await?
            .map_or(Settled::Open, Settled::Final))
    }

    /// Put the DONE row `id` back to PENDING when it still holds the miss
    /// `outcome`. Returns `false` when the row changed in between.
    async fn rearm(&self, id: &str, outcome: &InboxOutcome) -> Result<bool, String> {
        // A miss holds no payload, so its sealed text is the stored text.
        let outcome = outcome
            .sealed_json(&self.codecs)
            .map_err(|error| format!("inbox rearm: {error}"))?;
        self.write(
            diesel::sql_query(REARM_SQL)
                .into_boxed::<autumn_web::db::RuntimeBackend>()
                .bind::<Text, _>(id.to_owned())
                .bind::<Text, _>(outcome),
        )
        .await
        .map(|changed| changed > 0)
    }

    /// Mark the row `id` DONE with `outcome`, under the ownership epoch
    /// `epoch`. `target` names the run whose data the outcome holds, if
    /// any. With no `target`, the row keeps the run of its post. Returns
    /// `false` when a newer epoch holds the row, or no row has the id.
    ///
    /// A drain holds the outcome between its apply and this write. The
    /// erase route can erase the run in between, while the row is still
    /// PENDING. So the write and a check of the erasure records run in one
    /// immediate transaction. A row of an erased run gets its tombstones
    /// before the commit. The erase route writes its record and its
    /// tombstones in one immediate transaction too. SQLite runs the two in
    /// turn, so either order leaves no payload of the run in the row.
    ///
    /// # Errors
    ///
    /// Returns a message when a read or a write fails, or the row is
    /// corrupt.
    pub async fn mark_done(
        &self,
        id: &str,
        outcome: &InboxOutcome,
        target: Option<ExecutionId>,
        epoch: u64,
    ) -> Result<bool, String> {
        mark_done_in((&self.pool, &self.codecs), id, outcome, target, epoch).await
    }

    /// Apply the rows of the file `key` through its driver `file`. Returns
    /// how many rows the drain marked DONE or re-applied.
    ///
    /// The first drain under a new epoch re-applies the DONE rows of the
    /// last `keep` that the applied set of the file lacks. The drain then
    /// applies each PENDING row once, and marks it DONE under the epoch of
    /// the open. It reads a bounded number of rows, after the last row of
    /// the drain before. A short page ends the pass, and the next drain
    /// starts at the oldest row again.
    ///
    /// # Errors
    ///
    /// Returns a message when the control database or the driver fails.
    pub async fn drain(&self, file: &HarvestSqlite, key: &FleetDbKey) -> Result<usize, String> {
        self.drain_named(file, &key.name()).await
    }

    /// As [`drain`](Self::drain), for the file of the inbox key `name`.
    ///
    /// # Errors
    ///
    /// Returns a message when the control database or the driver fails.
    pub(crate) async fn drain_named(
        &self,
        file: &HarvestSqlite,
        name: &str,
    ) -> Result<usize, String> {
        let name = name.to_owned();
        let mut changed = 0;
        let owed = file
            .run(|runtime| runtime.inbox_reapply_epoch())
            .await
            .map_err(|error| error.to_string())?
            .map_err(|error| error.to_string())?;
        if let Some(epoch) = owed {
            let keep = i64::try_from(self.keep.as_millis()).unwrap_or(i64::MAX);
            let rows = self
                .done_since(&name, now_ms().saturating_sub(keep))
                .await?;
            changed += file
                .run(move |runtime| runtime.reapply_inbox(epoch, &rows))
                .await
                .map_err(|error| error.to_string())?
                .map_err(|error| error.to_string())?;
        }
        let epoch = file
            .run(|runtime| runtime.open_epoch())
            .await
            .map_err(|error| error.to_string())?
            .unwrap_or(0);
        let mut cursor = self.cursor_of(&name);
        for _ in 0..self.paging.pages {
            let page = self.pending_page(&name, &cursor).await?;
            let last = self.paging.is_short(page.len());
            for (id, op, posted_at) in page {
                cursor = (posted_at, id.clone());
                let (outcome, target) = match op {
                    Pending::Unreadable => continue,
                    Pending::UnknownFront(front) => refuse_unknown(&front)?,
                    Pending::UnopenedFront(front) => refuse_unopened(&front)?,
                    Pending::Front(op) if op.is_read() => {
                        self.answer_read(file, &id, *op, epoch).await?;
                        continue;
                    }
                    Pending::Front(op) => match self.apply_front(file, &name, &id, *op).await? {
                        Some(answer) => answer,
                        None => continue,
                    },
                    Pending::Relay(op) => {
                        let row = id.clone();
                        file.run(move |runtime| runtime.apply_inbox_traced(&row, &op))
                            .await
                            .map_err(|error| error.to_string())?
                            .map_err(|error| error.to_string())?
                    }
                };
                if outcome.is_final() && self.mark_done(&id, &outcome, target, epoch).await? {
                    changed += 1;
                }
            }
            if last {
                cursor = START;
                break;
            }
        }
        self.keep_cursor(&name, cursor);
        if let Err(error) = self.forget_applied(file).await {
            tracing::warn!(%error, "cannot forget the old applied rows of a file");
        }
        Ok(changed)
    }

    /// Apply the front write `id` of the file `name` once, through the
    /// driver handle `file`. Returns its outcome and the run that the answer
    /// names, or `None` when the front withdrew the row.
    ///
    /// The page read and the apply are apart in time, so the claim comes
    /// first. A front that withdrew the row has answered that the write
    /// never applies. The applied set of the file goes next. A row that it
    /// holds returns the stored outcome. Otherwise the op runs, and its
    /// answer goes to the applied set before the DONE write. Each copy
    /// names the run, so an erasure of the run finds it.
    async fn apply_front(
        &self,
        file: &HarvestSqlite,
        name: &str,
        id: &str,
        op: FrontOp,
    ) -> Result<Option<(InboxOutcome, Option<ExecutionId>)>, String> {
        let turn = self.front_turn(name);
        let _turn = turn.lock().await;
        if !self.claim(id).await? {
            return Ok(None);
        }
        let row = id.to_owned();
        let stored = file
            .run(move |runtime| runtime.inbox_applied(&row))
            .await
            .map_err(|error| error.to_string())?
            .map_err(|error| error.to_string())?;
        if let Some(stored) = stored {
            let target = front_target(&stored);
            return Ok(Some((stored, target)));
        }
        let (outcome, target) = front_outcome(super::front::apply(file, op).await)?;
        let (row, record) = (id.to_owned(), outcome.clone());
        file.run(move |runtime| runtime.record_inbox_applied(&row, &record, target))
            .await
            .map_err(|error| error.to_string())?
            .map_err(|error| error.to_string())?;
        Ok(Some((outcome, target)))
    }

    /// Answer the front read `id` through the driver handle `file`, on a
    /// task of its own. The task marks the row DONE under `epoch`.
    ///
    /// A replay can run up to the query timeout. A drain that waits for it
    /// holds each later row of the file, writes included. A query on the
    /// driver process runs on its own request task too. A read that a task
    /// answers now gets no second task. A withdrawn read runs no replay.
    async fn answer_read(
        &self,
        file: &HarvestSqlite,
        id: &str,
        op: FrontOp,
        epoch: u64,
    ) -> Result<(), String> {
        let Some(slot) = ReadSlot::take(&self.reading, id) else {
            return Ok(());
        };
        if !self.claim(id).await? {
            return Ok(());
        }
        let (pool, codecs, file) = (self.pool.clone(), self.codecs.clone(), file.clone());
        tokio::spawn(async move {
            let answer = front_outcome(super::front::apply(&file, op).await);
            let done = match answer {
                Ok((outcome, target)) => {
                    mark_done_in((&pool, &codecs), &slot.id, &outcome, target, epoch).await
                }
                Err(error) => Err(error),
            };
            if let Err(error) = done {
                tracing::warn!(%error, delivery_id = %slot.id, "cannot answer a front read");
            }
        });
        Ok(())
    }

    /// The lock of the front applies of the file `name`.
    fn front_turn(&self, name: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut fronts = self
            .fronts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Arc::clone(fronts.entry(name.to_owned()).or_default())
    }

    /// Answer each PENDING row of the file `key` as a file that holds no
    /// run, under the epoch `epoch`. The owner of a slot with no file calls
    /// it. Returns how many rows it marked DONE, and whether a front start
    /// or a child start waits for the file.
    async fn answer_absent(&self, key: &FleetDbKey, epoch: u64) -> Result<(usize, bool), String> {
        let name = key.name();
        let mut changed = 0;
        let mut start = false;
        let mut cursor = self.cursor_of(&name);
        for _ in 0..self.paging.pages {
            let page = self.pending_page(&name, &cursor).await?;
            let last = self.paging.is_short(page.len());
            for (id, op, posted_at) in page {
                cursor = (posted_at, id.clone());
                let outcome = match op {
                    Pending::Unreadable => continue,
                    Pending::UnknownFront(front) => refuse_unknown(&front)?.0,
                    Pending::UnopenedFront(front) => refuse_unopened(&front)?.0,
                    // A child start creates the file of its child.
                    Pending::Relay(op) if op.creates_file() => {
                        start = true;
                        continue;
                    }
                    Pending::Relay(op) => op.not_found(),
                    Pending::Front(op) if op.creates_file() => {
                        start = true;
                        continue;
                    }
                    Pending::Front(op) => {
                        let value = serde_json::to_value(op.absent())
                            .map_err(|error| format!("front answer: {error}"))?;
                        InboxOutcome::Front(value)
                    }
                };
                if self.mark_done(&id, &outcome, None, epoch).await? {
                    changed += 1;
                }
            }
            if last {
                cursor = START;
                break;
            }
        }
        self.keep_cursor(&name, cursor);
        Ok((changed, start))
    }

    /// The position where the next pass over the file `name` starts.
    fn cursor_of(&self, name: &str) -> Cursor {
        self.cursors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(name)
            .cloned()
            .unwrap_or(START)
    }

    /// Keep `cursor` as the start of the next pass over the file `name`. A
    /// pass that reached the end keeps no entry, so the next one starts at
    /// the oldest row.
    fn keep_cursor(&self, name: &str, cursor: Cursor) {
        let mut cursors = self
            .cursors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if cursor == START {
            cursors.remove(name);
        } else {
            cursors.insert(name.to_owned(), cursor);
        }
    }

    /// One page of the PENDING rows of the file `name` after `cursor`. A
    /// row whose op does not parse is not an op, so the cursor passes it.
    async fn pending_page(
        &self,
        name: &str,
        cursor: &Cursor,
    ) -> Result<Vec<(String, Pending, i64)>, String> {
        let mut conn = self
            .pool
            .get()
            .await
            .map_err(|error| format!("inbox read: no connection: {error}"))?;
        let rows: Vec<Stored> = diesel::sql_query(PENDING_SQL)
            .bind::<Text, _>(name)
            .bind::<BigInt, _>(cursor.0)
            .bind::<BigInt, _>(cursor.0)
            .bind::<Text, _>(cursor.1.clone())
            .bind::<BigInt, _>(self.paging.page)
            .load(&mut *conn)
            .await
            .map_err(|error| format!("inbox read: {error}"))?;
        Ok(rows
            .into_iter()
            .map(|row| {
                let op = pending_of(&self.codecs, &row.delivery_id, &row.op);
                (row.delivery_id, op, row.posted_at)
            })
            .collect())
    }

    /// The DONE rows of the file `name` since `since`.
    async fn done_since(&self, name: &str, since: i64) -> Result<Vec<(String, InboxOp)>, String> {
        let mut conn = self
            .pool
            .get()
            .await
            .map_err(|error| format!("inbox read: no connection: {error}"))?;
        let rows: Vec<Stored> = diesel::sql_query(DONE_SINCE_SQL)
            .bind::<Text, _>(name)
            .bind::<BigInt, _>(since)
            .load(&mut *conn)
            .await
            .map_err(|error| format!("inbox read: {error}"))?;
        // A front row is not re-applied: its op ran through a driver handle,
        // and a start would mint a new id.
        Ok(rows
            .into_iter()
            .filter_map(
                |row| match parse_op(&self.codecs, &row.delivery_id, &row.op)? {
                    Posted::Relay(op) => Some((row.delivery_id, op)),
                    Posted::Front(_) => None,
                },
            )
            .collect())
    }

    /// One page of the files with PENDING rows after `cursor`, in the slot
    /// ranges `ranges`. `None` keeps every row.
    async fn keys_page(
        &self,
        cursor: &str,
        ranges: Option<&[(u16, u16)]>,
    ) -> Result<Vec<String>, String> {
        #[derive(diesel::QueryableByName)]
        struct Row {
            #[diesel(sql_type = Text)]
            target_key: String,
        }
        let ranges = ranges.unwrap_or_default();
        let mut query = diesel::sql_query(keys_sql(ranges.len()))
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<Text, _>(cursor.to_owned());
        for (start, end) in ranges {
            query = query
                .bind::<BigInt, _>(i64::from(*start))
                .bind::<BigInt, _>(i64::from(*end));
        }
        let mut conn = self
            .pool
            .get()
            .await
            .map_err(|error| format!("inbox read: no connection: {error}"))?;
        let rows: Vec<Row> = query
            .bind::<BigInt, _>(self.paging.page)
            .load(&mut *conn)
            .await
            .map_err(|error| format!("inbox read: {error}"))?;
        Ok(rows.into_iter().map(|row| row.target_key).collect())
    }

    /// Delete the task market rows of the runs `runs` on the control
    /// database, and return the count. A row holds the sealed payloads of
    /// its run, so an erasure deletes it with the inbox outcomes.
    ///
    /// # Errors
    ///
    /// Returns the error of the control database.
    pub async fn erase_market_rows(&self, runs: &[String]) -> Result<usize, String> {
        super::market::forget_runs(&self.pool, runs).await
    }

    /// Tombstone each payload copy of a run of `runs`. A copy is in the op
    /// or the outcome of a row of the run, in either state. Returns how
    /// many rows changed.
    ///
    /// The erase route calls it after the erasure of the files. Each row
    /// stays with its delivery id. So a second post still changes nothing,
    /// and a later read of the relay or of a front still finds a final
    /// outcome. One immediate transaction records each run as erased, and
    /// reads and writes each row. A later DONE write reads the record, so
    /// it never writes a payload of the run back. See
    /// [`mark_done`](Self::mark_done).
    ///
    /// # Errors
    ///
    /// Returns a message when a read or a write fails, or a row is corrupt.
    pub async fn erase_outcomes(&self, runs: &[String]) -> Result<usize, String> {
        let runs = runs.to_vec();
        let now = now_ms();
        let mut conn = self
            .pool
            .get()
            .await
            .map_err(|error| format!("inbox erase: no connection: {error}"))?;
        conn.spawn_blocking(move |conn| {
            conn.immediate_transaction(|conn| {
                let mut changed = 0;
                for run in &runs {
                    diesel::RunQueryDsl::execute(
                        diesel::sql_query(ERASED_SQL)
                            .bind::<Text, _>(run)
                            .bind::<BigInt, _>(now),
                        conn,
                    )?;
                    let rows: Vec<Held> = diesel::RunQueryDsl::load(
                        diesel::sql_query(OF_TARGET_SQL).bind::<Text, _>(run),
                        conn,
                    )?;
                    for row in rows {
                        changed += erase_held(conn, row)?;
                    }
                }
                if !runs.is_empty() {
                    let reads: Vec<Held> =
                        diesel::RunQueryDsl::load(diesel::sql_query(READ_ROWS_SQL), conn)?;
                    for row in reads {
                        changed += erase_held(conn, row)?;
                    }
                }
                Ok(changed)
            })
        })
        .await
        .map_err(|error| format!("inbox erase: {error}"))
    }

    /// The ids of `ids` that the inbox still holds.
    async fn held(&self, ids: &[String]) -> Result<std::collections::HashSet<String>, String> {
        #[derive(diesel::QueryableByName)]
        struct Row {
            #[diesel(sql_type = Text)]
            delivery_id: String,
        }
        if ids.is_empty() {
            return Ok(std::collections::HashSet::new());
        }
        let marks = vec!["?"; ids.len()].join(", ");
        let mut query = diesel::sql_query(format!(
            "SELECT delivery_id FROM harvest_fleet_inbox WHERE delivery_id IN ({marks})"
        ))
        .into_boxed::<autumn_web::db::RuntimeBackend>();
        for id in ids {
            query = query.bind::<Text, _>(id.clone());
        }
        let mut conn = self
            .pool
            .get()
            .await
            .map_err(|error| format!("inbox read: no connection: {error}"))?;
        let rows: Vec<Row> = query
            .load(&mut *conn)
            .await
            .map_err(|error| format!("inbox read: {error}"))?;
        Ok(rows.into_iter().map(|row| row.delivery_id).collect())
    }

    /// Forget the applied rows of the file `file` that can never apply
    /// again. Returns how many went.
    ///
    /// A row older than `keep` whose inbox row is gone is such a row. The
    /// prune removed the DONE row, or a front withdrew it. A takeover
    /// re-applies only the DONE rows that the inbox still holds, so the
    /// applied set needs the row no more. One call reads one page, oldest
    /// first. Each drain calls it, and each apply comes from a drain.
    async fn forget_applied(&self, file: &HarvestSqlite) -> Result<usize, String> {
        let keep = i64::try_from(self.keep.as_millis()).unwrap_or(i64::MAX);
        let before = now_ms().saturating_sub(keep);
        let limit = usize::try_from(self.paging.page).unwrap_or(usize::MAX);
        let old = file
            .run(move |runtime| runtime.inbox_applied_before(before, limit))
            .await
            .map_err(|error| error.to_string())?
            .map_err(|error| error.to_string())?;
        let held = self.held(&old).await?;
        let gone: Vec<String> = old.into_iter().filter(|id| !held.contains(id)).collect();
        if gone.is_empty() {
            return Ok(0);
        }
        file.run(move |runtime| runtime.forget_inbox_applied(&gone))
            .await
            .map_err(|error| error.to_string())?
            .map_err(|error| error.to_string())
    }

    /// Remove the DONE rows older than `keep`. Returns how many went.
    ///
    /// The erasure records older than `keep` go too. A row of an erased
    /// run is DONE within a drain or two, so the record outlives it.
    ///
    /// # Errors
    ///
    /// Returns a message when a write fails.
    pub async fn prune(&self) -> Result<usize, String> {
        let keep = i64::try_from(self.keep.as_millis()).unwrap_or(i64::MAX);
        let before = now_ms().saturating_sub(keep);
        let pruned = self
            .write(
                diesel::sql_query(PRUNE_SQL)
                    .into_boxed::<autumn_web::db::RuntimeBackend>()
                    .bind::<BigInt, _>(before),
            )
            .await?;
        self.write(
            diesel::sql_query(PRUNE_ERASED_SQL)
                .into_boxed::<autumn_web::db::RuntimeBackend>()
                .bind::<BigInt, _>(before),
        )
        .await?;
        Ok(pruned)
    }

    /// Add `count` changes to the change count of the owner host `owner`.
    ///
    /// # Errors
    ///
    /// Returns a message when the write fails.
    pub(crate) async fn mark_changes(&self, owner: &str, count: u64) -> Result<(), String> {
        let count = i64::try_from(count).unwrap_or(i64::MAX);
        self.write(
            diesel::sql_query(MARK_CHANGES_SQL)
                .into_boxed::<autumn_web::db::RuntimeBackend>()
                .bind::<Text, _>(owner.to_owned())
                .bind::<BigInt, _>(count)
                .bind::<BigInt, _>(now_ms()),
        )
        .await
        .map(|_| ())
    }

    /// The change count of each owner host.
    ///
    /// # Errors
    ///
    /// Returns a message when the read fails.
    pub(crate) async fn change_marks(&self) -> Result<HashMap<String, i64>, String> {
        #[derive(diesel::QueryableByName)]
        struct Row {
            #[diesel(sql_type = Text)]
            owner_id: String,
            #[diesel(sql_type = BigInt)]
            seq: i64,
        }
        let mut conn = self
            .pool
            .get()
            .await
            .map_err(|error| format!("change marks: no connection: {error}"))?;
        let rows: Vec<Row> = diesel::sql_query(CHANGE_MARKS_SQL)
            .load(&mut *conn)
            .await
            .map_err(|error| format!("change marks: {error}"))?;
        Ok(rows
            .into_iter()
            .map(|row| (row.owner_id, row.seq))
            .collect())
    }

    /// Prune the DONE rows older than `keep`, and log a failure.
    ///
    /// Each loop that drains the inbox calls it at the head of each pass.
    /// So the slot sweep and the control loop share one cadence and one
    /// keep window. The drain of the pass then forgets the applied rows
    /// whose inbox rows went.
    pub(crate) async fn prune_logged(&self) {
        if let Err(error) = self.prune().await {
            tracing::warn!(%error, "cannot prune the inbox");
        }
    }

    /// Run one write statement. Returns how many rows it changed.
    async fn write(
        &self,
        statement: diesel::query_builder::BoxedSqlQuery<
            'static,
            autumn_web::db::RuntimeBackend,
            diesel::query_builder::SqlQuery,
        >,
    ) -> Result<usize, String> {
        let mut conn = self
            .pool
            .get()
            .await
            .map_err(|error| format!("inbox write: no connection: {error}"))?;
        statement
            .execute(&mut *conn)
            .await
            .map_err(|error| format!("inbox write: {error}"))
    }
}

/// As [`Inbox::mark_done`], on the control pool `pool` with the codecs
/// `codecs`. A front read answers on its own task, and that task holds no
/// inbox.
async fn mark_done_in(
    (pool, codecs): (&Pool<RuntimeConnection>, &PayloadCodecs),
    id: &str,
    outcome: &InboxOutcome,
    target: Option<ExecutionId>,
    epoch: u64,
) -> Result<bool, String> {
    let outcome = outcome
        .sealed_json(codecs)
        .map_err(|error| format!("inbox done: {error}"))?;
    let id = id.to_owned();
    let target = target.map(|target| target.to_string());
    let epoch = i64::try_from(epoch).unwrap_or(i64::MAX);
    let now = now_ms();
    let mut conn = pool
        .get()
        .await
        .map_err(|error| format!("inbox done: no connection: {error}"))?;
    conn.spawn_blocking(move |conn| {
        conn.immediate_transaction(|conn| {
            let changed = diesel::RunQueryDsl::execute(
                diesel::sql_query(DONE_SQL)
                    .bind::<Text, _>(outcome)
                    .bind::<Nullable<Text>, _>(target)
                    .bind::<BigInt, _>(epoch)
                    .bind::<BigInt, _>(now)
                    .bind::<Text, _>(&id)
                    .bind::<BigInt, _>(epoch),
                conn,
            )?;
            if changed == 0 {
                return Ok(false);
            }
            let erased: Vec<Held> = diesel::RunQueryDsl::load(
                diesel::sql_query(OF_ERASED_SQL).bind::<Text, _>(&id),
                conn,
            )?;
            let raced: Vec<Held> = diesel::RunQueryDsl::load(
                diesel::sql_query(OF_ERASED_READ_SQL).bind::<Text, _>(&id),
                conn,
            )?;
            for row in erased.into_iter().chain(raced) {
                erase_held(conn, row)?;
            }
            Ok(true)
        })
    })
    .await
    .map_err(|error| format!("inbox done: {error}"))
}

/// A PENDING row as this build reads it.
#[derive(Debug)]
enum Pending {
    /// A relay op.
    Relay(InboxOp),
    /// A front op that this build reads.
    Front(Box<FrontOp>),
    /// A front op of a newer build: its tag names an op that this build
    /// does not know. The drain answers it with a refusal.
    UnknownFront(String),
    /// A front op whose payload does not open under the codecs of this
    /// process, such as a field sealed under a retired key. The drain
    /// answers it with a refusal, so the front does not wait out its
    /// deadline.
    UnopenedFront(String),
    /// A row that holds no op. The drain passes it.
    Unreadable,
}

/// The op of the PENDING row `id`.
///
/// A row with a `front` tag that this build cannot read is the op of a
/// newer front. It gets a refusal, so the front never waits for an answer
/// that this build cannot give. The refusal names the op, and the kind of
/// a generic write. Any other row that does not parse stays
/// with a warning, as before.
fn pending_of(codecs: &PayloadCodecs, id: &str, json: &str) -> Pending {
    let Ok(mut value) = serde_json::from_str::<serde_json::Value>(json) else {
        tracing::warn!(delivery_id = %id, "an inbox row holds no JSON");
        return Pending::Unreadable;
    };
    if let Err(error) = visit_posted(&mut value, &mut |kind, field| {
        open_field(codecs, kind, field)
    }) {
        let kind = unopened(&error);
        tracing::warn!(delivery_id = %id, error_kind = kind, "an inbox row does not open");
        return super::front::op_name(&value).map_or(Pending::Unreadable, Pending::UnopenedFront);
    }
    match posted_of(id, value.clone()) {
        Some(Posted::Relay(op)) => Pending::Relay(op),
        Some(Posted::Front(op)) => Pending::Front(op),
        None => super::front::op_name(&value).map_or(Pending::Unreadable, Pending::UnknownFront),
    }
}

/// The outcome of the refusal of a front op `front` whose payload does not
/// open, with no run.
fn refuse_unopened(front: &str) -> Result<(InboxOutcome, Option<ExecutionId>), String> {
    front_outcome(super::front::FrontAnswer::unopened_op(front))
}

/// Call `visit` on each payload field of the JSON form `value` of a relay
/// op or a front op. Each kind reads its own tag, so one of the two calls
/// finds no field.
fn visit_posted(
    value: &mut serde_json::Value,
    visit: &mut autumn_harvest_sqlite::FieldVisit<'_>,
) -> autumn_harvest::error::HarvestResult<usize> {
    Ok(InboxOp::visit_json(value, visit)? + FrontOp::visit_json(value, visit)?)
}

/// The JSON text of the relay op or the front op `op`, each payload field
/// sealed under `codecs`.
fn sealed_text(
    codecs: &PayloadCodecs,
    op: &impl serde::Serialize,
) -> autumn_harvest::error::HarvestResult<String> {
    let mut value = serde_json::to_value(op)?;
    visit_posted(&mut value, &mut |kind, field| {
        seal_field(codecs, kind, field)
    })?;
    Ok(serde_json::to_string(&value)?)
}

/// The kind of a codec error, for a log line or a refusal. A codec message
/// can hold any text, so it never leaves the process.
const fn unopened(error: &autumn_harvest::HarvestError) -> &'static str {
    autumn_harvest::codec_rotation::sweep_error_kind(error)
}

/// The outcome of the refusal of a front op `front` that this build does
/// not know, with no run.
fn refuse_unknown(front: &str) -> Result<(InboxOutcome, Option<ExecutionId>), String> {
    front_outcome(super::front::FrontAnswer::unknown_op(front))
}

/// The outcome of the front answer `answer`, and the run that it names.
fn front_outcome(
    answer: super::front::FrontAnswer,
) -> Result<(InboxOutcome, Option<ExecutionId>), String> {
    let target = answer.exec();
    let value = serde_json::to_value(answer).map_err(|error| format!("front answer: {error}"))?;
    Ok((InboxOutcome::Front(value), target))
}

/// The op of the row `id`, each sealed field opened under `codecs`, or
/// `None` with a warning when it does not open or parse.
fn parse_op(codecs: &PayloadCodecs, id: &str, json: &str) -> Option<Posted> {
    let mut value = serde_json::from_str::<serde_json::Value>(json)
        .inspect_err(|error| {
            tracing::warn!(delivery_id = %id, %error, "an inbox row holds no JSON");
        })
        .ok()?;
    if let Err(error) = visit_posted(&mut value, &mut |kind, field| {
        open_field(codecs, kind, field)
    }) {
        let kind = unopened(&error);
        tracing::warn!(delivery_id = %id, error_kind = kind, "an inbox row does not open");
        return None;
    }
    posted_of(id, value)
}

/// The op of the opened JSON form `value` of the row `id`, or `None` with a
/// warning when it does not parse.
fn posted_of(id: &str, value: serde_json::Value) -> Option<Posted> {
    serde_json::from_value(value)
        .inspect_err(|error| {
            tracing::warn!(delivery_id = %id, %error, "an inbox row holds no op that this build reads");
        })
        .ok()
}

/// The op and the outcome of one row, as JSON text.
#[derive(diesel::QueryableByName)]
struct Held {
    #[diesel(sql_type = Text)]
    delivery_id: String,
    #[diesel(sql_type = Text)]
    op: String,
    #[diesel(sql_type = Nullable<Text>)]
    outcome: Option<String>,
}

/// Tombstone the payload fields of the row `row`, on the connection `conn`
/// of an open transaction. Returns 1 when the row changed, else 0.
///
/// The op of a relay holds the payload of a signal. The op of a front holds
/// the input of a start or an update, or the payload of a signal. The
/// outcome holds the output of an await, or of an update of a front.
fn erase_held(
    conn: &mut diesel::SqliteConnection,
    row: Held,
) -> Result<usize, diesel::result::Error> {
    let corrupt =
        |error: serde_json::Error| diesel::result::Error::DeserializationError(Box::new(error));
    let mut op: serde_json::Value = serde_json::from_str(&row.op).map_err(corrupt)?;
    let mut outcome: Option<serde_json::Value> = row
        .outcome
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(corrupt)?;
    let mut changed = InboxOp::erase_json(&mut op) + FrontOp::erase_json(&mut op);
    if let Some(outcome) = outcome.as_mut() {
        changed += InboxOutcome::erase_json(outcome);
    }
    if changed == 0 {
        return Ok(0);
    }
    diesel::RunQueryDsl::execute(
        diesel::sql_query(ERASE_SQL)
            .bind::<Text, _>(op.to_string())
            .bind::<Nullable<Text>, _>(outcome.map(|outcome| outcome.to_string()))
            .bind::<Text, _>(row.delivery_id),
        conn,
    )
}

/// The run that the front answer `outcome` names, if any.
fn front_target(outcome: &InboxOutcome) -> Option<ExecutionId> {
    let InboxOutcome::Front(value) = outcome else {
        return None;
    };
    serde_json::from_value::<super::front::FrontAnswer>(value.clone())
        .ok()
        .and_then(|answer| answer.exec())
}

/// The wall clock in epoch milliseconds.
fn now_ms() -> i64 {
    jiff::Timestamp::now().as_millisecond()
}

/// A front read that a task of this process answers now. The drop removes
/// it from the set, so a failed task leaves the row to a later pass.
struct ReadSlot {
    reading: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    id: String,
}

impl ReadSlot {
    /// Take the read `id`, or `None` when a task answers it now.
    fn take(
        reading: &Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
        id: &str,
    ) -> Option<Self> {
        let taken = reading
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id.to_owned());
        taken.then(|| Self {
            reading: Arc::clone(reading),
            id: id.to_owned(),
        })
    }
}

impl Drop for ReadSlot {
    fn drop(&mut self) {
        self.reading
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.id);
    }
}

/// Add each column of [`ADDED_COLUMNS`] that an inbox table of an older
/// build lacks, then build the index of `target_exec`.
async fn add_columns(conn: &mut RuntimeConnection) -> Result<(), String> {
    for column in &ADDED_COLUMNS {
        if !has_column(conn, column.name).await? {
            add_missing_column(conn, column).await?;
        }
    }
    conn.batch_execute(TARGET_INDEX_SQL)
        .await
        .map_err(|error| format!("inbox table: {error}"))
}

/// Whether the inbox table has the column `name`.
async fn has_column(conn: &mut RuntimeConnection, name: &str) -> Result<bool, String> {
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = BigInt)]
        n: i64,
    }
    let found: Vec<Count> = diesel::sql_query(HAS_COLUMN_SQL)
        .bind::<Text, _>(name)
        .load(conn)
        .await
        .map_err(|error| format!("inbox table: {error}"))?;
    Ok(found.first().is_some_and(|count| count.n > 0))
}

/// Add the column `column` that a check found missing.
///
/// Each process of a fleet opens the shared control database. Another
/// process can add the column between the check and this add. So a failed
/// add is a success when the column is then in place. Without this, the
/// process that loses the race does not start.
async fn add_missing_column(conn: &mut RuntimeConnection, column: &Column) -> Result<(), String> {
    let Err(error) = conn.batch_execute(column.add).await else {
        return Ok(());
    };
    if has_column(conn, column.name).await? {
        Ok(())
    } else {
        Err(format!("inbox table: {error}"))
    }
}

/// The sweep that applies the inbox rows of the slots of this host.
pub struct InboxSweep {
    fleet: HarvestFleet,
    inbox: std::sync::Arc<Inbox>,
    /// The last file key that a bounded sweep read. The next sweep resumes
    /// after it. An empty key starts at the first file.
    cursor: std::sync::Mutex<String>,
}

impl InboxSweep {
    pub const fn new(fleet: HarvestFleet, inbox: std::sync::Arc<Inbox>) -> Self {
        Self {
            fleet,
            inbox,
            cursor: std::sync::Mutex::new(String::new()),
        }
    }

    /// Run a sweep each `every`, and at each commit on the control
    /// database, until `stop`.
    pub fn spawn(self, every: Duration, stop: CancellationToken) -> JoinHandle<()> {
        tokio::spawn(async move {
            let marks = super::change_feed::ChangeMarks::spawn(&self.fleet, &self.inbox);
            let mut wake = self.inbox.wake();
            loop {
                self.sweep_once().await;
                tokio::select! {
                    () = stop.cancelled() => break,
                    () = tokio::time::sleep(every) => {}
                    () = wake.changed() => {}
                }
            }
            if let Some(marks) = marks {
                marks.abort();
            }
        })
    }

    /// Prune the old DONE rows, then drain each file of the owned slots
    /// that has PENDING rows. Returns how many rows changed.
    ///
    /// A sweep reads a bounded number of files, after the last file of the
    /// sweep before. A short page ends the pass, and the next sweep starts
    /// at the first file again.
    pub async fn sweep_once(&self) -> usize {
        self.inbox.prune_logged().await;
        let ranges = self.owned_ranges();
        if ranges.as_ref().is_some_and(Vec::is_empty) {
            return 0;
        }
        let mut changed = 0;
        let mut cursor = self
            .cursor
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let paging = self.inbox.paging;
        for _ in 0..paging.pages {
            let page = match self.inbox.keys_page(&cursor, ranges.as_deref()).await {
                Ok(page) => page,
                Err(error) => {
                    tracing::warn!(%error, "cannot read the inbox");
                    break;
                }
            };
            let last = paging.is_short(page.len());
            for name in page {
                changed += self.drain_key(&name).await;
                cursor = name;
            }
            if last {
                cursor.clear();
                break;
            }
        }
        *self
            .cursor
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = cursor;
        changed
    }

    /// The inclusive slot ranges that this host holds, or `None` when the
    /// fleet has no ownership: the host then serves every slot.
    fn owned_ranges(&self) -> Option<Vec<(u16, u16)>> {
        let ownership = self.fleet.database_fleet().ownership()?;
        Some(
            ownership
                .held()
                .into_iter()
                .map(|(range, _)| (range.start(), range.end()))
                .collect(),
        )
    }

    /// Drain the file `name` when this process may drive it now.
    ///
    /// A file that a sibling process drives is left to that sibling. A
    /// file that this host owns but does not hold has no run, so each row
    /// gets the answer of a missing run.
    async fn drain_key(&self, name: &str) -> usize {
        let fleet = self.fleet.database_fleet();
        let Ok(key) = fleet.key_for_name(name) else {
            return 0;
        };
        if !fleet.owns(&key) || self.fleet.sibling_driven(&key) {
            return 0;
        }
        let drained = match self.fleet.open_existing_tracked(&key).await {
            Ok(Some((file, opened))) => {
                let drained = self.inbox.drain(&file, &key).await;
                drop(file);
                if opened {
                    let _ = fleet.close_if_unused(&key);
                }
                drained
            }
            Ok(None) | Err(HarvestSqliteError::DrivenElsewhere { .. }) => Ok(0),
            Err(HarvestSqliteError::Fleet(FleetError::NotFound { .. })) => {
                let epoch = fleet
                    .ownership()
                    .and_then(|ownership| ownership.epoch_for(key.routing_slot()))
                    .map_or(0, autumn_web::lock::FencingToken::get);
                match self.inbox.answer_absent(&key, epoch).await {
                    Ok((changed, true)) => self.drain_created(&key).await.map(|n| n + changed),
                    other => other.map(|(changed, _)| changed),
                }
            }
            Err(error) => Err(error.to_string()),
        };
        drained.unwrap_or_else(|error| {
            tracing::warn!(slot = %key, %error, "cannot apply the inbox of the slot");
            0
        })
    }

    /// Open the missing file `key` with a request open, which creates it,
    /// and drain its rows. A front start waits for it.
    async fn drain_created(&self, key: &FleetDbKey) -> Result<usize, String> {
        let file = self
            .fleet
            .open_driven(key)
            .await
            .map_err(|error| error.to_string())?;
        self.inbox.drain(&file, key).await
    }
}

/// The drain of the inbox rows of the control file, while this process
/// drives it.
pub struct ControlInbox {
    control: HarvestSqlite,
    inbox: Arc<Inbox>,
}

impl ControlInbox {
    pub const fn new(control: HarvestSqlite, inbox: Arc<Inbox>) -> Self {
        Self { control, inbox }
    }

    /// Prune the old DONE rows, then drain the rows of the control file,
    /// each `every` and at each commit on the control database, until
    /// `stop`.
    ///
    /// A single-file deployment runs no slot sweep. So this loop prunes
    /// too, or its DONE rows and their applied rows stay for good.
    pub fn spawn(self, every: Duration, stop: CancellationToken) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut wake = self.inbox.wake();
            loop {
                self.inbox.prune_logged().await;
                let key = self.inbox.control_key().to_owned();
                if let Err(error) = self.inbox.drain_named(&self.control, &key).await {
                    tracing::warn!(%error, "cannot apply the inbox of the control file");
                }
                // A process of an older build posts with the shared key.
                if key != CONTROL_KEY
                    && let Err(error) = self.inbox.drain_named(&self.control, CONTROL_KEY).await
                {
                    tracing::warn!(%error, "cannot apply the older inbox rows of the control file");
                }
                tokio::select! {
                    () = stop.cancelled() => break,
                    () = tokio::time::sleep(every) => {}
                    () = wake.changed() => {}
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    // The `#[workflow]` macro needs an `async fn`, and it reads an unused,
    // underscore-named input.
    #![allow(clippy::unused_async, clippy::used_underscore_binding)]

    use std::path::Path;
    use std::sync::Arc;

    use autumn_harvest::prelude::*;
    use autumn_harvest_sqlite::{SignalAnswer, SqliteRuntime};
    use serde_json::{Value, json};

    use super::super::driver::{Driver, Registry, Retention};
    use super::super::handle::Catalog;
    use super::*;

    #[workflow]
    async fn waits_for_go(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
        ctx.wait_for_signal("go")
            .await
            .map_err(|error| error.to_string())
    }

    fn control(dir: &Path) -> Pool<RuntimeConnection> {
        autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
            url: Some(format!("sqlite://{}", dir.join("control.db").display())),
            ..autumn_web::config::DatabaseConfig::default()
        })
        .expect("pool")
        .expect("a url gives a pool")
    }

    async fn inbox(dir: &Path) -> Inbox {
        Inbox::open(control(dir), Duration::from_secs(40))
            .await
            .expect("the inbox table")
    }

    /// How long the query `slow` of `slow_queried` takes.
    const SLOW_QUERY: Duration = Duration::from_secs(3);

    /// The answer of the query `slow`, after [`SLOW_QUERY`]. A query
    /// handler records no event, so a wait here changes no history.
    fn slow_answer() -> Value {
        std::thread::sleep(SLOW_QUERY);
        json!("slow")
    }

    /// Answers `ready` at once and `slow` after [`SLOW_QUERY`], and parks.
    #[workflow]
    async fn slow_queried(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
        ctx.register_query("ready", || json!(true));
        ctx.register_query("slow", slow_answer);
        ctx.wait_for_signal("go")
            .await
            .map_err(|error| error.to_string())
    }

    fn registry() -> Registry {
        Registry {
            workflows: vec![waits_for_go_info(), slow_queried_info()],
            ..Registry::empty()
        }
    }

    /// An ownership epoch for a fenced open. It admits each commit.
    struct EpochFence(u64);

    impl autumn_harvest_sqlite::fence::WriteFence for EpochFence {
        fn admits(&self) -> bool {
            true
        }

        fn epoch(&self) -> Option<u64> {
            Some(self.0)
        }
    }

    /// A handle and its driver on the file `path`, opened under `epoch`.
    fn file(path: &Path, epoch: u64) -> (HarvestSqlite, Driver) {
        let registry = registry();
        let runtime =
            Driver::open_fenced(path, &registry, false, Arc::new(EpochFence(epoch))).expect("open");
        let retention = Arc::new(Retention::new(&registry.retention));
        let driver = Driver::start(
            runtime,
            Duration::from_millis(20),
            Arc::clone(&retention),
            None,
        );
        let reader = autumn_harvest_sqlite::SqliteReader::open(path).expect("a reader");
        let harvest = HarvestSqlite::new(
            driver.sender.clone(),
            reader,
            path.to_path_buf(),
            Arc::new(Catalog::of(&registry)),
            retention,
            Arc::clone(&driver.hub),
        );
        (harvest, driver)
    }

    /// Start a run of `waits_for_go` and wait for its signal wait.
    async fn target(harvest: &HarvestSqlite) -> ExecutionId {
        harvest
            .run(|runtime: &mut SqliteRuntime| runtime.start_workflow("waits_for_go", json!(0)))
            .await
            .expect("the driver")
            .expect("a start")
    }

    /// The count of `SignalReceived` events of `exec`.
    async fn signals_of(harvest: &HarvestSqlite, exec: ExecutionId) -> usize {
        harvest
            .history(exec)
            .await
            .expect("history")
            .iter()
            .filter(|event| event.type_name() == "SignalReceived")
            .count()
    }

    /// Wait until `exec` holds a signal, or fail.
    async fn signalled(harvest: &HarvestSqlite, exec: ExecutionId) -> usize {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let count = signals_of(harvest, exec).await;
            if count > 0 {
                return count;
            }
            assert!(std::time::Instant::now() < deadline, "no signal");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn signal(target: ExecutionId) -> InboxOp {
        InboxOp::Signal {
            target,
            by_id: false,
            signal_name: "go".to_owned(),
            payload: json!("inbox"),
            key: "relay:caller:1".to_owned(),
        }
    }

    fn slot_key() -> FleetDbKey {
        FleetDbKey::slot(8192).expect("a slot")
    }

    /// The inbox table of an older build, with no `target_exec` and no
    /// `claimed_at` column.
    const OLDER_SCHEMA_SQL: &str = "CREATE TABLE harvest_fleet_inbox (
        delivery_id  TEXT   PRIMARY KEY,
        target_key   TEXT   NOT NULL,
        routing_slot BIGINT NOT NULL,
        op           TEXT   NOT NULL,
        state        TEXT   NOT NULL DEFAULT 'PENDING',
        outcome      TEXT,
        epoch        BIGINT NOT NULL DEFAULT 0,
        posted_at    BIGINT NOT NULL,
        done_at      BIGINT
    )";

    /// A newer front posts an op that this build does not know. The drain
    /// answers it with a refusal at once, so the front never waits to its
    /// deadline. A row that holds no op at all stays as it is.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_drain_refuses_a_front_op_of_a_newer_build() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = inbox(dir.path()).await;
        let (harvest, driver) = file(&dir.path().join("control.harvest.db"), 1);
        let newer = json!({ "front": "from_a_newer_build", "exec": ExecutionId::new() });
        inbox
            .post_json("newer", (CONTROL_KEY, -1), newer.to_string(), None)
            .await
            .expect("post");
        inbox
            .post_json("junk", (CONTROL_KEY, -1), "not json".to_owned(), None)
            .await
            .expect("post");
        assert_eq!(inbox.drain_named(&harvest, CONTROL_KEY).await.unwrap(), 1);
        let Some(InboxOutcome::Front(value)) = inbox.outcome("newer").await.unwrap() else {
            panic!("the row of the newer op is not DONE");
        };
        let answer: super::super::front::FrontAnswer = serde_json::from_value(value).unwrap();
        let super::super::front::FrontAnswer::Refused(refusal) = answer else {
            panic!("not a refusal: {answer:?}");
        };
        let text = format!("{refusal:?}");
        assert!(text.contains("from_a_newer_build"), "{text}");
        assert!(inbox.outcome("junk").await.unwrap().is_none(), "junk stays");
        driver.shutdown().await;
    }

    /// Each process of a fleet opens the shared control database. Two
    /// opens can both find the column missing, and then only one add
    /// succeeds. The open that loses the race must still start, so an
    /// add after a stale check succeeds when the column is in place.
    #[tokio::test]
    async fn a_column_add_after_a_stale_check_still_opens_the_inbox() {
        let dir = tempfile::tempdir().unwrap();
        let pool = control(dir.path());
        let mut conn = pool.get().await.expect("a connection");
        conn.batch_execute(OLDER_SCHEMA_SQL)
            .await
            .expect("the older table");
        for column in &ADDED_COLUMNS {
            assert!(!has_column(&mut conn, column.name).await.unwrap());

            // The first open adds the column.
            add_missing_column(&mut conn, column)
                .await
                .expect("the first add");
            // The second open checked before the first add, so it adds again.
            add_missing_column(&mut conn, column)
                .await
                .expect("an add that finds the column in place succeeds");
            assert!(has_column(&mut conn, column.name).await.unwrap());
        }
        drop(conn);

        // A later open of the upgraded table starts too.
        let inbox = Inbox::open(pool, Duration::from_secs(40))
            .await
            .expect("the inbox table");
        let op = InboxOp::Cancel {
            target: ExecutionId::new(),
        };
        inbox.post("row", &slot_key(), &op).await.expect("post");
    }

    /// A DONE write under an older epoch than the row changes nothing. A
    /// write under the same or a newer epoch wins. Twin of the wake rows,
    /// `an_older_epoch_never_overwrites_a_newer_one`.
    #[tokio::test]
    async fn an_older_epoch_never_overwrites_a_done_outcome() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = inbox(dir.path()).await;
        let op = InboxOp::Cancel {
            target: ExecutionId::new(),
        };
        inbox.post("row", &slot_key(), &op).await.expect("post");
        assert!(inbox.outcome("row").await.unwrap().is_none(), "pending");

        let delivered = InboxOutcome::Signal(SignalAnswer::Delivered);
        let failed = InboxOutcome::Signal(SignalAnswer::Failed("late".to_owned()));
        assert!(inbox.mark_done("row", &delivered, None, 5).await.unwrap());
        assert!(
            !inbox.mark_done("row", &failed, None, 3).await.unwrap(),
            "the old owner writes late, under epoch 3"
        );
        assert!(matches!(
            inbox.outcome("row").await.unwrap(),
            Some(InboxOutcome::Signal(SignalAnswer::Delivered))
        ));
        // A second post of the same row changes nothing.
        inbox.post("row", &slot_key(), &op).await.expect("post");
        assert!(matches!(
            inbox.outcome("row").await.unwrap(),
            Some(InboxOutcome::Signal(SignalAnswer::Delivered))
        ));
        assert!(inbox.mark_done("row", &failed, None, 6).await.unwrap());
        assert!(matches!(
            inbox.outcome("row").await.unwrap(),
            Some(InboxOutcome::Signal(SignalAnswer::Failed(_)))
        ));
    }

    /// More pending awaits of a live run than one drain reads never starve
    /// a later row of the same file. Each drain resumes after the last row
    /// of the drain before, and wraps to the oldest row at the end.
    #[tokio::test(flavor = "multi_thread")]
    async fn pending_awaits_beyond_one_drain_never_starve_a_later_signal() {
        const AWAITS: usize = 6;
        let dir = tempfile::tempdir().unwrap();
        let inbox = Inbox::open_paged(
            control(dir.path()),
            Duration::from_secs(40),
            Paging::new(2, 2),
        )
        .await
        .expect("the inbox table");
        let (harvest, driver) = file(&dir.path().join("slot.harvest.db"), 1);
        let live = target(&harvest).await;
        for n in 0..AWAITS {
            let op = InboxOp::Await {
                await_id: autumn_harvest::ExternalAwaitId::new(),
                target: live,
            };
            inbox
                .post(&format!("await-{n}"), &slot_key(), &op)
                .await
                .expect("post");
        }
        let signalled_run = target(&harvest).await;
        inbox
            .post("signal", &slot_key(), &signal(signalled_run))
            .await
            .expect("post");

        // One drain reads two pages of two rows. The rows before the signal
        // fill three such pages.
        for _ in 0..3 {
            inbox.drain(&harvest, &slot_key()).await.expect("drain");
        }
        assert!(
            matches!(
                inbox.outcome("signal").await.unwrap(),
                Some(InboxOutcome::Signal(SignalAnswer::Delivered))
            ),
            "the signal after the awaits applies within a bounded number of drains"
        );
        assert_eq!(signalled(&harvest, signalled_run).await, 1);
        assert_eq!(signals_of(&harvest, live).await, 0, "the live run waits");
        driver.shutdown().await;
    }

    /// A drain forgets an applied row older than the keep window once the
    /// inbox no longer holds it. A row that the inbox still holds stays, so
    /// a re-apply after a takeover still finds it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_drain_forgets_an_old_applied_row_that_the_inbox_no_longer_holds() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = Inbox::open(control(dir.path()), Duration::ZERO)
            .await
            .expect("the inbox table");
        let (harvest, driver) = file(&dir.path().join("slot.harvest.db"), 1);
        let exec = target(&harvest).await;
        inbox
            .post("kept", &slot_key(), &signal(exec))
            .await
            .expect("post");
        assert_eq!(inbox.drain(&harvest, &slot_key()).await.expect("drain"), 1);
        // A row that the inbox never held, as after a prune.
        let gone = InboxOp::Cancel {
            target: ExecutionId::new(),
        };
        harvest
            .run(move |runtime: &mut SqliteRuntime| runtime.apply_inbox("gone", &gone))
            .await
            .expect("the driver")
            .expect("the apply");
        let applied = |id: &'static str| {
            let harvest = harvest.clone();
            async move {
                harvest
                    .run(move |runtime: &mut SqliteRuntime| runtime.inbox_applied(id))
                    .await
                    .expect("the driver")
                    .expect("the read")
                    .is_some()
            }
        };
        tokio::time::sleep(Duration::from_millis(5)).await;
        inbox.drain(&harvest, &slot_key()).await.expect("drain");
        assert!(!applied("gone").await, "the inbox holds no row of the id");
        assert!(applied("kept").await, "the inbox still holds the DONE row");

        assert_eq!(inbox.prune().await.expect("prune"), 1);
        inbox.drain(&harvest, &slot_key()).await.expect("drain");
        assert!(!applied("kept").await, "the prune removed the DONE row");
        driver.shutdown().await;
    }

    /// A single-file deployment drains the control file only, through its
    /// control loop. That loop prunes too. Once the keep window passes, a
    /// DONE front row and its applied row go. A PENDING row stays.
    ///
    /// The window outlasts the wait of the front for its answer. A shorter
    /// window could prune the DONE row before the front reads it.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_control_loop_prunes_done_rows_and_their_applied_rows() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = Arc::new(
            Inbox::open(control(dir.path()), Duration::from_secs(2))
                .await
                .expect("the inbox table"),
        );
        let (harvest, driver) = file(&dir.path().join("control.harvest.db"), 1);
        let live = target(&harvest).await;
        let waiting = InboxOp::Await {
            await_id: autumn_harvest::ExternalAwaitId::new(),
            target: live,
        };
        inbox
            .post_to("waiting", CONTROL_KEY, -1, &waiting)
            .await
            .expect("post");
        let stop = CancellationToken::new();
        let task = ControlInbox::new(harvest.clone(), Arc::clone(&inbox))
            .spawn(Duration::from_millis(20), stop.clone());

        let signalled_run = target(&harvest).await;
        let front = super::super::front::Front::new(Arc::clone(&inbox), CONTROL_KEY.to_owned(), -1);
        let routed = front
            .signal(signalled_run, "go".to_owned(), json!("front"), None)
            .await
            .expect("the front signal");
        assert!(routed.delivered);

        let rows = |state: &'static str| {
            let path = dir.path().join("control.db");
            move || {
                rusqlite::Connection::open(&path)
                    .unwrap()
                    .query_row(
                        "SELECT COUNT(*) FROM harvest_fleet_inbox WHERE state = ?1",
                        [state],
                        |row| row.get::<_, i64>(0),
                    )
                    .unwrap()
            }
        };
        let applied = || {
            let harvest = harvest.clone();
            async move {
                harvest
                    .run(|runtime: &mut SqliteRuntime| runtime.inbox_applied_before(i64::MAX, 100))
                    .await
                    .expect("the driver")
                    .expect("the read")
            }
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while rows("DONE")() > 0 || applied().await.iter().any(|id| id.starts_with("front:")) {
            assert!(
                std::time::Instant::now() < deadline,
                "the control loop never pruned the DONE row: {} DONE, applied {:?}",
                rows("DONE")(),
                applied().await,
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(rows("PENDING")(), 1, "the waiting row stays");
        assert!(inbox.outcome("waiting").await.unwrap().is_none());
        stop.cancel();
        task.await.expect("the control loop");
        driver.shutdown().await;
    }

    /// The driver applies a row, and its process dies before the row is
    /// DONE. The next drain reads the applied set of the file. It marks the
    /// row DONE with the stored outcome and applies nothing again.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_crash_between_target_apply_and_source_record_delivers_once() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = inbox(dir.path()).await;
        let (harvest, driver) = file(&dir.path().join("slot.harvest.db"), 1);
        let exec = target(&harvest).await;
        let op = signal(exec);
        inbox.post("row", &slot_key(), &op).await.expect("post");
        // The apply commits, and the process dies before the DONE write.
        let applied = op.clone();
        let first = harvest
            .run(move |runtime: &mut SqliteRuntime| runtime.apply_inbox("row", &applied))
            .await
            .expect("the driver")
            .expect("the apply");
        assert!(matches!(
            first,
            InboxOutcome::Signal(SignalAnswer::Delivered)
        ));
        assert!(inbox.outcome("row").await.unwrap().is_none(), "not DONE");
        assert_eq!(signalled(&harvest, exec).await, 1);

        // The run ended, so a second delivery would fail. The drain reads
        // the stored outcome.
        assert_eq!(inbox.drain(&harvest, &slot_key()).await.expect("drain"), 1);
        assert!(matches!(
            inbox.outcome("row").await.unwrap(),
            Some(InboxOutcome::Signal(SignalAnswer::Delivered))
        ));
        assert_eq!(inbox.drain(&harvest, &slot_key()).await.expect("drain"), 0);
        assert_eq!(
            signals_of(&harvest, exec).await,
            1,
            "the signal landed once"
        );
        driver.shutdown().await;
    }

    /// A takeover restores a copy of the file that lacks an apply. The
    /// first drain under the new epoch re-applies the DONE row once. A
    /// second drain under that epoch re-applies nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_lost_apply_is_reapplied_by_the_next_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = inbox(dir.path()).await;
        let path = dir.path().join("slot.harvest.db");
        let copy = dir.path().join("copy.harvest.db");
        let (harvest, driver) = file(&path, 1);
        let exec = target(&harvest).await;
        let snapshot = rusqlite::Connection::open(&path).unwrap();
        snapshot
            .execute("VACUUM INTO ?1", [copy.display().to_string()])
            .unwrap();
        drop(snapshot);
        inbox
            .post("row", &slot_key(), &signal(exec))
            .await
            .expect("post");
        assert_eq!(inbox.drain(&harvest, &slot_key()).await.expect("drain"), 1);
        assert!(matches!(
            inbox.outcome("row").await.unwrap(),
            Some(InboxOutcome::Signal(SignalAnswer::Delivered))
        ));
        assert_eq!(signalled(&harvest, exec).await, 1);
        drop(harvest);
        driver.shutdown().await;

        // The new owner restores the older copy under epoch 2.
        std::fs::remove_file(&path).unwrap();
        std::fs::rename(&copy, &path).unwrap();
        let (harvest, driver) = file(&path, 2);
        assert_eq!(
            signals_of(&harvest, exec).await,
            0,
            "the copy lost the apply"
        );
        assert_eq!(inbox.drain(&harvest, &slot_key()).await.expect("drain"), 1);
        assert_eq!(signalled(&harvest, exec).await, 1);
        assert_eq!(inbox.drain(&harvest, &slot_key()).await.expect("drain"), 0);
        assert_eq!(
            signals_of(&harvest, exec).await,
            1,
            "the signal landed once"
        );
        driver.shutdown().await;
    }

    /// A miss inside the grace window of the caller is not final. The run
    /// can still appear, for example a run that starts just after the
    /// request. The relay re-arms the row, and the next drain reads the
    /// file again. So the late run gets the request once.
    ///
    /// Two handles of one key stand for the file before and after the
    /// start of the run.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_miss_inside_the_grace_window_reaches_a_late_run() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = inbox(dir.path()).await;
        let (before, first) = file(&dir.path().join("before.harvest.db"), 1);
        let (after, second) = file(&dir.path().join("after.harvest.db"), 1);
        assert_eq!(inbox.drain(&after, &slot_key()).await.expect("drain"), 0);
        let exec = target(&after).await;
        inbox
            .post("row", &slot_key(), &signal(exec))
            .await
            .expect("post");

        assert_eq!(inbox.drain(&before, &slot_key()).await.expect("drain"), 1);
        assert!(
            matches!(inbox.settled("row", true).await.unwrap(), Settled::Rearmed),
            "a miss inside the window re-arms the row"
        );
        assert!(matches!(
            inbox.settled("row", true).await.unwrap(),
            Settled::Open
        ));

        assert_eq!(inbox.drain(&after, &slot_key()).await.expect("drain"), 1);
        assert!(matches!(
            inbox.settled("row", true).await.unwrap(),
            Settled::Final(InboxOutcome::Signal(SignalAnswer::Delivered))
        ));
        assert_eq!(signalled(&after, exec).await, 1);
        assert_eq!(inbox.drain(&after, &slot_key()).await.expect("drain"), 0);
        assert_eq!(signals_of(&after, exec).await, 1, "the signal landed once");
        first.shutdown().await;
        second.shutdown().await;
    }

    /// After the grace window, a miss is final. The relay reads it, and the
    /// caller fails the request `target_unknown`. The row stays DONE.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_miss_after_the_grace_window_is_final() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = inbox(dir.path()).await;
        let (empty, driver) = file(&dir.path().join("empty.harvest.db"), 1);
        inbox
            .post("row", &slot_key(), &signal(ExecutionId::new()))
            .await
            .expect("post");

        assert_eq!(inbox.drain(&empty, &slot_key()).await.expect("drain"), 1);
        for _ in 0..2 {
            assert!(matches!(
                inbox.settled("row", false).await.unwrap(),
                Settled::Final(InboxOutcome::Signal(SignalAnswer::NotFound))
            ));
        }
        assert_eq!(
            inbox.drain(&empty, &slot_key()).await.expect("drain"),
            0,
            "the row stays DONE"
        );
        driver.shutdown().await;
    }

    /// The output that the race test looks for.
    const AWAIT_MARKER: &str = "await-output-marker";

    /// A drain applies an await of an ended run and holds the outcome.
    /// The erase route then erases the run, while the row is still
    /// PENDING. The DONE write of the drain comes last. The control row
    /// must still hold no output of the erased run.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_done_write_after_an_erasure_holds_no_output_of_the_erased_run() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = inbox(dir.path()).await;
        let (harvest, driver) = file(&dir.path().join("slot.harvest.db"), 1);
        let exec = target(&harvest).await;
        let go = InboxOp::Signal {
            target: exec,
            by_id: false,
            signal_name: "go".to_owned(),
            payload: json!({ "secret": AWAIT_MARKER }),
            key: "relay:caller:go".to_owned(),
        };
        harvest
            .run(move |runtime: &mut SqliteRuntime| runtime.run_inbox_op(&go))
            .await
            .expect("the driver")
            .expect("the signal");
        let op = InboxOp::Await {
            await_id: autumn_harvest::ExternalAwaitId::new(),
            target: exec,
        };
        inbox.post("await", &slot_key(), &op).await.expect("post");

        // The apply of the drain: the run ends, and the outcome holds its
        // output.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let (outcome, source) = loop {
            let applied = op.clone();
            let (outcome, source) = harvest
                .run(move |runtime: &mut SqliteRuntime| {
                    runtime.apply_inbox_traced("await", &applied)
                })
                .await
                .expect("the driver")
                .expect("the apply");
            if outcome.is_final() {
                break (outcome, source);
            }
            assert!(std::time::Instant::now() < deadline, "the run never ends");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let held = serde_json::to_string(&outcome).unwrap();
        assert!(held.contains(AWAIT_MARKER), "the outcome holds the output");

        // The erase route: the file, then the control database.
        harvest
            .run(move |runtime: &mut SqliteRuntime| runtime.erase_workflow_payloads(exec, "gdpr"))
            .await
            .expect("the driver")
            .expect("the erasure");
        inbox
            .erase_outcomes(&[exec.to_string()])
            .await
            .expect("the inbox erasure");

        // The DONE write of the drain comes last.
        assert!(inbox.mark_done("await", &outcome, source, 1).await.unwrap());
        let stored = serde_json::to_string(&inbox.outcome("await").await.unwrap()).unwrap();
        assert!(
            !stored.contains(AWAIT_MARKER),
            "the control row holds the output of the erased run: {stored}"
        );
        assert!(stored.contains("_harvest_erased"), "{stored}");
        driver.shutdown().await;
    }

    /// A test cipher: it reverses the bytes. So a sealed field holds no
    /// plain text, and the open gives the value back.
    #[derive(Debug)]
    struct Reverse;

    impl autumn_harvest::payload_codec::PayloadCodec for Reverse {
        fn codec_id(&self) -> &'static str {
            "reverse"
        }

        fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
            Ok(raw.iter().rev().copied().collect())
        }

        fn decode(
            &self,
            encoded: &[u8],
        ) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
            Ok(encoded.iter().rev().copied().collect())
        }
    }

    /// The codecs of [`Reverse`].
    fn reverse_codecs() -> PayloadCodecs {
        let mut codecs = PayloadCodecs::default();
        codecs.set_default(Arc::new(Reverse));
        codecs
    }

    /// The text that the sealed rows must not hold in clear.
    const SEALED_MARKER: &str = "inbox-sealed-marker";

    /// The control database holds a relayed signal payload and the output
    /// of an await only as codec envelopes. The drain opens them, so the
    /// signal lands and the relay reads the output. An erasure still
    /// tombstones the sealed fields, with no codec.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_inbox_seals_each_payload_with_the_codecs_of_the_app() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = inbox(dir.path()).await.with_codecs(reverse_codecs());
        let (harvest, driver) = file(&dir.path().join("slot.harvest.db"), 1);
        let exec = target(&harvest).await;
        let go = InboxOp::Signal {
            target: exec,
            by_id: false,
            signal_name: "go".to_owned(),
            payload: json!({ "secret": SEALED_MARKER }),
            key: "relay:caller:sealed".to_owned(),
        };
        inbox.post("signal", &slot_key(), &go).await.expect("post");
        let (op, _) = row_of(&inbox, "signal").await;
        assert!(
            !op.contains(SEALED_MARKER),
            "the op holds the payload: {op}"
        );
        assert!(
            op.contains(autumn_harvest::payload_codec::CODEC_ENVELOPE_KEY),
            "{op}"
        );

        let await_op = InboxOp::Await {
            await_id: autumn_harvest::ExternalAwaitId::new(),
            target: exec,
        };
        inbox
            .post("await", &slot_key(), &await_op)
            .await
            .expect("post");
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let outcome = loop {
            inbox.drain(&harvest, &slot_key()).await.expect("drain");
            if let Some(outcome) = inbox.outcome("await").await.expect("the outcome") {
                break outcome;
            }
            assert!(std::time::Instant::now() < deadline, "the await never ends");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert_eq!(signals_of(&harvest, exec).await, 1, "the signal landed");
        let opened = serde_json::to_string(&outcome).unwrap();
        assert!(
            opened.contains(SEALED_MARKER),
            "the relay reads the output: {opened}"
        );
        let (_, stored) = row_of(&inbox, "await").await;
        let stored = stored.expect("a DONE outcome");
        assert!(
            !stored.contains(SEALED_MARKER),
            "the outcome holds the output: {stored}"
        );
        assert!(
            stored.contains(autumn_harvest::payload_codec::CODEC_ENVELOPE_KEY),
            "{stored}"
        );

        inbox
            .erase_outcomes(&[exec.to_string()])
            .await
            .expect("the inbox erasure");
        for id in ["signal", "await"] {
            let (op, outcome) = row_of(&inbox, id).await;
            let row = format!("{op} {}", outcome.unwrap_or_default());
            assert!(
                !row.contains(autumn_harvest::payload_codec::CODEC_ENVELOPE_KEY),
                "an erased row keeps an envelope: {row}"
            );
        }
        driver.shutdown().await;
    }

    /// A front op seals its payload fields by the rule of each field, and a
    /// drain opens them. The search attributes stay in clear, as the file
    /// keeps them.
    #[test]
    fn a_front_op_seals_its_payload_and_opens_it_again() {
        let codecs = reverse_codecs();
        let op: FrontOp = serde_json::from_value(json!({
            "front": "signal",
            "exec": ExecutionId::new(),
            "name": "go",
            "payload": { "secret": SEALED_MARKER },
            "idempotency_key": null,
        }))
        .expect("a front signal");
        let sealed = sealed_text(&codecs, &op).expect("the seal");
        assert!(!sealed.contains(SEALED_MARKER), "{sealed}");
        let Some(Posted::Front(opened)) = parse_op(&codecs, "front", &sealed) else {
            panic!("the row opens: {sealed}");
        };
        let FrontOp::Signal { payload, .. } = *opened else {
            panic!("a signal");
        };
        assert_eq!(payload, json!({ "secret": SEALED_MARKER }));
        // A row of an older build holds clear fields. A read takes them.
        let clear = serde_json::to_string(&op).unwrap();
        assert!(matches!(
            parse_op(&codecs, "front", &clear),
            Some(Posted::Front(_))
        ));
        // A process with other keys cannot open the row, so the drain
        // refuses it and names no codec text.
        let other = PayloadCodecs::default();
        assert!(matches!(
            pending_of(&other, "front", &sealed),
            Pending::UnopenedFront(name) if name == "signal"
        ));
    }

    /// The op and the outcome JSON of the row `id`, read raw.
    async fn row_of(inbox: &Inbox, id: &str) -> (String, Option<String>) {
        let mut conn = inbox.pool.get().await.expect("a connection");
        let rows: Vec<Held> = diesel::sql_query(
            "SELECT delivery_id, op, outcome FROM harvest_fleet_inbox WHERE delivery_id = ?",
        )
        .bind::<Text, _>(id)
        .load(&mut *conn)
        .await
        .expect("the row");
        let row = rows.into_iter().next().expect("a row");
        (row.op, row.outcome)
    }

    /// A relayed signal keeps its payload in the op. Its post names the
    /// run, so an erasure of the run tombstones the payload, DONE or not.
    /// A signal that the drain answers after the erasure loses its payload
    /// at its DONE write. Each row keeps its id, so a second post changes
    /// nothing.
    #[tokio::test]
    async fn an_erasure_tombstones_the_payload_of_a_relayed_signal() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = inbox(dir.path()).await;
        let (erased, kept) = (ExecutionId::new(), ExecutionId::new());
        let signal_to = |target: ExecutionId| InboxOp::Signal {
            target,
            by_id: true,
            signal_name: "go".to_owned(),
            payload: json!({ "secret": "signal-payload" }),
            key: format!("relay:caller:{target}"),
        };
        let delivered = InboxOutcome::Signal(SignalAnswer::Delivered);
        inbox
            .post("done", &slot_key(), &signal_to(erased))
            .await
            .unwrap();
        inbox
            .post("late", &slot_key(), &signal_to(erased))
            .await
            .unwrap();
        inbox
            .post("other", &slot_key(), &signal_to(kept))
            .await
            .unwrap();
        assert!(inbox.mark_done("done", &delivered, None, 1).await.unwrap());

        assert_eq!(
            inbox.erase_outcomes(&[erased.to_string()]).await.unwrap(),
            2
        );
        assert!(inbox.mark_done("late", &delivered, None, 1).await.unwrap());
        for id in ["done", "late"] {
            let (op, _) = row_of(&inbox, id).await;
            assert!(!op.contains("signal-payload"), "{id}: {op}");
            let read: InboxOp = serde_json::from_str(&op).expect("the op parses");
            assert_eq!(read.target(), erased);
            assert!(matches!(
                inbox.outcome(id).await.unwrap(),
                Some(InboxOutcome::Signal(SignalAnswer::Delivered))
            ));
        }
        let (op, _) = row_of(&inbox, "other").await;
        assert!(op.contains("signal-payload"), "another run keeps its op");

        inbox
            .post("done", &slot_key(), &signal_to(erased))
            .await
            .unwrap();
        let (op, _) = row_of(&inbox, "done").await;
        assert!(!op.contains("signal-payload"), "a second post: {op}");
    }

    /// The text that the read answer test looks for.
    const READ_MARKER: &str = "read-answer-marker";

    /// A front read answer names no run, and can hold payloads of many
    /// runs. An erasure of any run tombstones each DONE read answer. A read
    /// whose DONE write comes after the erasure loses its answer too.
    #[tokio::test]
    async fn an_erasure_tombstones_each_front_read_answer() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = inbox(dir.path()).await;
        let read = FrontOp::Write {
            write: super::super::owned_reads::ReadFile::from(
                super::super::owned_reads::FileRead::Ping,
            )
            .into(),
            erase: Vec::new(),
        };
        let answer = InboxOutcome::Front(json!({
            "answer": "wrote",
            "exec": null,
            "output": [{ "input": READ_MARKER }],
            "erase": ["/output"],
        }));
        for id in ["front:done", "front:late"] {
            inbox
                .post_front(id, CONTROL_KEY, -1, &read)
                .await
                .expect("post");
        }
        assert!(
            inbox
                .mark_done("front:done", &answer, None, 1)
                .await
                .unwrap()
        );

        let erased = inbox
            .erase_outcomes(&[ExecutionId::new().to_string()])
            .await
            .unwrap();
        assert_eq!(erased, 1, "the DONE read answer");
        assert!(
            inbox
                .mark_done("front:late", &answer, None, 1)
                .await
                .unwrap()
        );
        for id in ["front:done", "front:late"] {
            let stored = serde_json::to_string(&inbox.outcome(id).await.unwrap()).unwrap();
            assert!(!stored.contains(READ_MARKER), "{id}: {stored}");
            assert!(stored.contains("_harvest_erased"), "{id}: {stored}");
        }
    }

    /// A front op as the inbox holds it.
    fn front_op(json: Value) -> FrontOp {
        serde_json::from_value(json).expect("a front op")
    }

    /// Wait until the DONE row `id` holds an answer, or fail at `within`.
    async fn answered(inbox: &Inbox, id: &str, within: Duration) -> InboxOutcome {
        let deadline = std::time::Instant::now() + within;
        loop {
            if let Some(outcome) = inbox.outcome(id).await.expect("the outcome") {
                return outcome;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "{id}: no answer within {within:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// A slow front query never holds a later front write of the file. The
    /// replay of a query runs off the drain, as the replay of a query on the
    /// driver process runs on its own request task.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_slow_front_query_never_holds_a_later_write_of_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = Arc::new(inbox(dir.path()).await);
        let (harvest, driver) = file(&dir.path().join("slot.harvest.db"), 1);
        let queried = harvest
            .run(|runtime: &mut SqliteRuntime| runtime.start_workflow("slow_queried", json!(0)))
            .await
            .expect("the driver")
            .expect("a start");
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while harvest.query(queried, "ready", Value::Null).await.is_err() {
            assert!(std::time::Instant::now() < deadline, "no query handler");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let signalled_run = target(&harvest).await;
        let query = front_op(json!({
            "front": "query", "exec": queried, "name": "slow", "args": null,
        }));
        let write = front_op(json!({
            "front": "signal", "exec": signalled_run, "name": "go",
            "payload": "front", "idempotency_key": null,
        }));
        inbox
            .post_front("front:query", CONTROL_KEY, -1, &query)
            .await
            .expect("post");
        inbox
            .post_front("front:signal", CONTROL_KEY, -1, &write)
            .await
            .expect("post");

        let drain = {
            let (inbox, harvest) = (Arc::clone(&inbox), harvest.clone());
            tokio::spawn(async move { inbox.drain_named(&harvest, CONTROL_KEY).await })
        };
        answered(&inbox, "front:signal", SLOW_QUERY / 2).await;
        assert_eq!(signalled(&harvest, signalled_run).await, 1);
        let answer = answered(&inbox, "front:query", SLOW_QUERY * 3).await;
        assert!(
            format!("{answer:?}").contains("slow"),
            "the query still answers: {answer:?}"
        );
        drain.await.expect("the drain task").expect("the drain");
        driver.shutdown().await;
    }

    /// A front withdraws its row at its deadline and answers that the write
    /// never applies. A drain that read the row before the withdraw must not
    /// apply it after the withdraw.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_front_write_withdrawn_after_the_page_read_never_applies() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = Arc::new(inbox(dir.path()).await);
        let (harvest, driver) = file(&dir.path().join("slot.harvest.db"), 1);
        let run = target(&harvest).await;
        let write = front_op(json!({
            "front": "signal", "exec": run, "name": "go",
            "payload": "front", "idempotency_key": null,
        }));
        inbox
            .post_front("front:signal", CONTROL_KEY, -1, &write)
            .await
            .expect("post");

        // The turn lock holds the drain between its page read and its apply.
        let turn = inbox.front_turn(CONTROL_KEY);
        let held = turn.lock().await;
        let drain = {
            let (inbox, harvest) = (Arc::clone(&inbox), harvest.clone());
            tokio::spawn(async move { inbox.drain_named(&harvest, CONTROL_KEY).await })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        let withdrawn = inbox.withdraw("front:signal").await.expect("the withdraw");
        drop(held);
        drain.await.expect("the drain task").expect("the drain");

        assert!(withdrawn, "the drain holds no claim on the row yet");
        assert_eq!(
            signals_of(&harvest, run).await,
            0,
            "a withdrawn write never applies"
        );
        assert!(inbox.outcome("front:signal").await.unwrap().is_none());
        driver.shutdown().await;
    }
}
