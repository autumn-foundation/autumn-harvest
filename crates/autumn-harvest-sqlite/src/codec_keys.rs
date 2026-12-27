//! The activation and the retirement of a codec key with the durable key
//! state, as the Postgres `codec_rotation.rs` does them.
//!
//! Each Harvest file is one shard. Its `harvest_codec_key_state` table holds
//! the state of each key on that file. A deployment with many files, such as
//! the tenant files or the slot files of the plugin, passes each file. Every
//! file must agree, as every Postgres shard must:
//!
//! ```text
//! activate_codec_key(K)                   retire_codec_key(K)
//!   each file: no live worker blocks K      each file: K is retiring, and
//!   each file: recheck, then write K          the window has elapsed
//!   the codecs: K is the active key         each file: census of K is zero
//!                                           wait, then each file: census zero
//!                                           each file: K is retired
//!                                           the codecs: K is gone
//! ```
//!
//! [`codec_key_state`](autumn_harvest::codec_key_state) holds each decision
//! on what this module reads, so the two backends share the rules. This
//! module only stores and reads.
//!
//! An operation opens each file on its own connection, with no create. So a
//! missing file is an unreachable shard, never an empty one. A runtime may
//! drive the file at the same time: the busy timeout waits for its write.
//! Each driver tick reads the active key of its file with
//! [`SqliteRuntime::refresh_active_codec_key`](crate::SqliteRuntime::refresh_active_codec_key).
//!
//! A file has no database clock. The clock of [`CodecKeyFiles`] stamps each
//! transition and measures the staleness window.
//!
//! An activation asks a [`LiveWorkers`] source for the live workers of each
//! file. The SQLite plugin installs `RegistryLiveWorkers` over its worker
//! registry. That source applies the Postgres liveness rule of
//! [`codec_key_state::is_live_worker`], so an embedder passes it unchanged.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::codec_key_state::{
    self, FleetWriteFence, KEY_STATE_ACTIVE, KEY_STATE_RETIRED, KEY_STATE_RETIRING, KeyStateRead,
    ShardKeyState, WorkerCapability,
};
use autumn_harvest::error::{
    CodecKeyActivationBlocker, CodecKeyShardRemainder, HarvestError, HarvestResult,
};
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest::time::from_microsecond_clamped;
use jiff::Timestamp;
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};

use crate::error::SqliteResult;

/// How long an operation waits for the write lock of a file.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// One Harvest file of a codec key operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodecKeyFile {
    /// The shard of the file. A lone file and a tenant file are shard `0`.
    pub shard_id: i32,
    /// The path of the file.
    pub path: PathBuf,
}

impl CodecKeyFile {
    /// The file at `path`, as shard `shard_id`.
    pub fn new(shard_id: i32, path: impl Into<PathBuf>) -> Self {
        Self {
            shard_id,
            path: path.into(),
        }
    }
}

/// The live workers that can read a file, for the check of an activation.
///
/// A source names only the rows that
/// [`codec_key_state::is_live_worker`] keeps, as the Postgres capability
/// query does. The SQLite plugin ships `RegistryLiveWorkers` with that rule.
/// A process that is the only worker of its files uses [`NoWorkerRegistry`]:
/// its own codecs hold the key, or the activation fails before any read.
pub trait LiveWorkers {
    /// The live workers that can read `file`, with their labels.
    ///
    /// # Errors
    ///
    /// The reason why the registry could not be read. The activation then
    /// fails closed on that file.
    fn live_workers(&self, file: &CodecKeyFile) -> Result<Vec<WorkerCapability>, String>;
}

/// A deployment with no worker registry. No other worker can read its files.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoWorkerRegistry;

impl LiveWorkers for NoWorkerRegistry {
    fn live_workers(&self, _file: &CodecKeyFile) -> Result<Vec<WorkerCapability>, String> {
        Ok(Vec::new())
    }
}

/// A clock of the key state.
type Clock = Arc<dyn Fn() -> Timestamp + Send + Sync>;

/// Each Harvest file that this process serves, as the Postgres sharded pool
/// holds each shard.
///
/// An operation takes the files that the caller expects to inspect. A known
/// file that the caller leaves out fails the operation closed, as an omitted
/// Postgres shard does.
#[derive(Clone)]
pub struct CodecKeyFiles {
    known: Vec<CodecKeyFile>,
    clock: Clock,
}

impl std::fmt::Debug for CodecKeyFiles {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CodecKeyFiles")
            .field("known", &self.known)
            .finish_non_exhaustive()
    }
}

impl CodecKeyFiles {
    /// The files of this process, on the system clock.
    #[must_use]
    pub fn new(known: Vec<CodecKeyFile>) -> Self {
        Self {
            known,
            clock: Arc::new(Timestamp::now),
        }
    }

    /// Use `clock` to stamp each transition and to measure the window.
    #[must_use]
    pub fn with_clock(mut self, clock: impl Fn() -> Timestamp + Send + Sync + 'static) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// The files of this process.
    #[must_use]
    pub fn known(&self) -> &[CodecKeyFile] {
        &self.known
    }

    /// Open `file`, or say why it is unreachable.
    fn open(&self, file: &CodecKeyFile) -> Result<Connection, String> {
        if !self.known.contains(file) {
            return Err("no Harvest file for this shard in this process".to_string());
        }
        open_file(&file.path).map_err(|e| format!("connection unavailable: {e}"))
    }

    /// The known files that `expected` leaves out.
    fn omitted<'a>(
        &'a self,
        expected: &'a [CodecKeyFile],
    ) -> impl Iterator<Item = &'a CodecKeyFile> + 'a {
        self.known.iter().filter(|file| !expected.contains(file))
    }

    /// Activate `key_id` on each file, as the Postgres `activate_codec_key`
    /// does, then make it the active key of `codecs`.
    ///
    /// The check refuses while a live worker cannot read or write under the
    /// key. It also fails closed on a file that it cannot open, and on a
    /// known file that `expected` leaves out.
    ///
    /// A first pass checks each file before any write. A second pass checks
    /// each file again just before its own write, on the connection of the
    /// write. The writes are not one transaction: a failure partway leaves
    /// some files active. The call then returns the first error, and a new
    /// call converges each file.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::Config`] when `key_id` is not registered or
    ///   `expected` is empty.
    /// - [`HarvestError::CodecKeyActivationBlocked`] naming each blocking
    ///   live worker, each unreachable file and each omitted file.
    /// - [`HarvestError::Database`] when a write fails after the checks.
    pub fn activate_codec_key(
        &self,
        expected: &[CodecKeyFile],
        codecs: &PayloadCodecs,
        key_id: &str,
        workers: &dyn LiveWorkers,
    ) -> HarvestResult<()> {
        codec_key_state::validate_activation_request(expected.is_empty(), codecs, key_id)?;

        let mut blockers: Vec<CodecKeyActivationBlocker> = self
            .omitted(expected)
            .map(|file| {
                codec_key_state::unreachable_activation_shard(
                    file.shard_id,
                    codec_key_state::OMITTED_SHARD_REASON.to_string(),
                )
            })
            .collect();
        for file in expected {
            if let Err(reason) = self.open(file) {
                blockers.push(codec_key_state::unreachable_activation_shard(
                    file.shard_id,
                    reason,
                ));
                continue;
            }
            match workers.live_workers(file) {
                Ok(live) => blockers.extend(codec_key_state::activation_blockers(
                    file.shard_id,
                    live,
                    key_id,
                )),
                Err(e) => blockers.push(codec_key_state::unreachable_activation_shard(
                    file.shard_id,
                    format!("capability query failed: {e}"),
                )),
            }
        }
        if !blockers.is_empty() {
            return Err(HarvestError::CodecKeyActivationBlocked {
                key_id: key_id.to_string(),
                blockers,
            });
        }

        // The key that this process rotates away from. It is the same fact
        // on each file, so the call reads it once.
        let outgoing_key_id = codecs.active_key_id();
        for file in expected {
            let mut conn = self.open(file).map_err(|reason| {
                HarvestError::Database(format!(
                    "codec key activation: shard {} became unreachable between the capability \
                     check and the durable write: {reason}",
                    file.shard_id
                ))
            })?;
            let live = workers.live_workers(file).map_err(|e| {
                HarvestError::Database(format!(
                    "codec key activation: shard {} pre-write capability recheck failed: {e}",
                    file.shard_id
                ))
            })?;
            let recheck = codec_key_state::activation_blockers(file.shard_id, live, key_id);
            if !recheck.is_empty() {
                return Err(HarvestError::CodecKeyActivationBlocked {
                    key_id: key_id.to_string(),
                    blockers: recheck,
                });
            }
            write_activation(&mut conn, key_id, &outgoing_key_id, (self.clock)())
                .map_err(|e| database(file, &e))?;
        }

        codecs.set_active_key(key_id)
    }

    /// Retire `key_id`, as the Postgres `retire_codec_key` does, then drop
    /// it from `codecs`.
    ///
    /// The retirement refuses unless each file proves that it holds no row
    /// under the key. A file that it cannot open, or whose census fails,
    /// blocks on its own, so an uncounted file is never a zero. With
    /// [`FleetWriteFence::NotConfirmed`], each file must also show the key
    /// as `retiring` for `staleness_window` first.
    ///
    /// The census runs twice: once, then again after `recheck_delay`. So a
    /// row that commits in that gap still blocks. Each file then records
    /// the key as `retired`. That write is bookkeeping: a failure logs a
    /// warning and the key still goes.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::Config`] when `key_id` is the active key, is
    ///   pinned by a sweep batch, is not registered, or `expected` is empty.
    /// - [`HarvestError::CodecKeyRetirementBlocked`] naming, per blocking
    ///   file, the rows that remain, an unreadable file, a key that is not
    ///   `retiring`, or the time left on the window.
    pub fn retire_codec_key(
        &self,
        expected: &[CodecKeyFile],
        codecs: &PayloadCodecs,
        key_id: &str,
        fence: FleetWriteFence,
        staleness_window: Duration,
        recheck_delay: Duration,
    ) -> HarvestResult<()> {
        codec_key_state::validate_retirement_request(expected.is_empty(), codecs, key_id)?;

        let missing: Vec<CodecKeyShardRemainder> = self
            .omitted(expected)
            .map(|file| codec_key_state::omitted_retirement_shard(file.shard_id))
            .collect();
        if !missing.is_empty() {
            return Err(HarvestError::CodecKeyRetirementBlocked {
                key_id: key_id.to_string(),
                remaining: missing,
            });
        }

        if fence == FleetWriteFence::NotConfirmed {
            let now = (self.clock)();
            let observations: Vec<_> = expected
                .iter()
                .map(|file| {
                    let observation = match self.open(file) {
                        Err(reason) => ShardKeyState::Unreachable(reason),
                        Ok(conn) => read_key_state(&conn, key_id, now).map_or_else(
                            |e| ShardKeyState::ReadFailed(e.to_string()),
                            ShardKeyState::Read,
                        ),
                    };
                    (file.shard_id, observation)
                })
                .collect();
            codec_key_state::staleness_verdict(key_id, &observations, staleness_window)?;
        }

        let first_pass = self.census_remaining(expected, key_id);
        if !first_pass.is_empty() {
            return Err(HarvestError::CodecKeyRetirementBlocked {
                key_id: key_id.to_string(),
                remaining: first_pass,
            });
        }
        if !recheck_delay.is_zero() {
            std::thread::sleep(recheck_delay);
        }
        let second_pass = self.census_remaining(expected, key_id);
        if !second_pass.is_empty() {
            return Err(HarvestError::CodecKeyRetirementBlocked {
                key_id: key_id.to_string(),
                remaining: second_pass,
            });
        }

        // The escape hatch skips the wait only, never this record.
        for file in expected {
            let written = self.open(file).and_then(|conn| {
                write_retired(&conn, key_id, (self.clock)()).map_err(|e| e.to_string())
            });
            if let Err(e) = written {
                tracing::warn!(
                    error = %e,
                    key_id,
                    shard_id = file.shard_id,
                    "codec key state: failed to record retirement (bookkeeping only; the \
                     in-memory key was still dropped)"
                );
            }
        }

        codecs.retire_key_local(key_id)
    }

    /// One census pass: the rows under `key_id` in each expected file.
    fn census_remaining(
        &self,
        expected: &[CodecKeyFile],
        key_id: &str,
    ) -> Vec<CodecKeyShardRemainder> {
        let mut remaining = Vec::new();
        for file in expected {
            let conn = match self.open(file) {
                Ok(conn) => conn,
                Err(reason) => {
                    remaining.push(CodecKeyShardRemainder {
                        shard_id: file.shard_id,
                        rows: 0,
                        reachable: false,
                        reason: Some(reason),
                    });
                    continue;
                }
            };
            let census =
                crate::codec_rotation::count_rows_by_key_id(&conn).map_err(|e| e.to_string());
            remaining.extend(codec_key_state::census_remainder(
                file.shard_id,
                census,
                key_id,
            ));
        }
        remaining
    }
}

/// A database error of one file.
fn database(file: &CodecKeyFile, e: &crate::SqliteError) -> HarvestError {
    HarvestError::Database(format!(
        "codec key state: shard {} ({}): {e}",
        file.shard_id,
        file.path.display()
    ))
}

/// Open the file at `path` for a key operation. The open never creates a
/// file, and it adds the key state table to a file that has none.
fn open_file(path: &Path) -> SqliteResult<Connection> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    conn.execute_batch(crate::schema::CODEC_KEY_STATE_DDL)?;
    Ok(conn)
}

/// Epoch microseconds of `at`.
fn micros(at: Timestamp) -> i64 {
    at.as_microsecond()
}

/// The stored state of `key_id`, with its elapsed time at `now`.
pub(crate) fn read_key_state(
    conn: &Connection,
    key_id: &str,
    now: Timestamp,
) -> SqliteResult<Option<KeyStateRead>> {
    let row = conn
        .prepare_cached(
            "SELECT state, retiring_since FROM harvest_codec_key_state WHERE key_id = ?1",
        )?
        .query_row([key_id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<i64>>(1)?))
        })
        .optional()?;
    Ok(row.map(|(state, since)| {
        let retiring_since = since.map(from_microsecond_clamped);
        // Microseconds to seconds. A window never approaches 2^53.
        #[allow(clippy::cast_precision_loss)]
        let elapsed_secs = since.map(|since| (micros(now) - since) as f64 / 1_000_000.0);
        KeyStateRead {
            state,
            retiring_since,
            elapsed_secs,
        }
    }))
}

/// Record `key_id` as the active key of the file, in one transaction.
///
/// Each other active row becomes `retiring`. When no row changed, the
/// outgoing key gets a `retiring` row, and a stored row stays as it is.
pub(crate) fn write_activation(
    conn: &mut Connection,
    key_id: &str,
    outgoing_key_id: &str,
    now: Timestamp,
) -> SqliteResult<()> {
    let now = micros(now);
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let demoted = tx
        .prepare_cached(
            "UPDATE harvest_codec_key_state \
                SET state = ?3, retiring_since = ?2, updated_at = ?2 \
              WHERE state = ?4 AND key_id <> ?1",
        )?
        .execute(params![key_id, now, KEY_STATE_RETIRING, KEY_STATE_ACTIVE])?;
    if demoted == 0 && outgoing_key_id != key_id {
        tx.prepare_cached(
            "INSERT INTO harvest_codec_key_state (key_id, state, retiring_since, updated_at) \
             VALUES (?1, ?3, ?2, ?2) ON CONFLICT (key_id) DO NOTHING",
        )?
        .execute(params![outgoing_key_id, now, KEY_STATE_RETIRING])?;
    }
    tx.prepare_cached(
        "INSERT INTO harvest_codec_key_state (key_id, state, activated_at, updated_at) \
         VALUES (?1, ?3, ?2, ?2) \
         ON CONFLICT (key_id) DO UPDATE SET \
             state = ?3, activated_at = ?2, retiring_since = NULL, retired_at = NULL, \
             updated_at = ?2",
    )?
    .execute(params![key_id, now, KEY_STATE_ACTIVE])?;
    tx.commit()?;
    Ok(())
}

/// Record `key_id` as retired on the file.
pub(crate) fn write_retired(conn: &Connection, key_id: &str, now: Timestamp) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_codec_key_state \
            SET state = ?3, retired_at = ?2, updated_at = ?2 \
          WHERE key_id = ?1",
    )?
    .execute(params![key_id, micros(now), KEY_STATE_RETIRED])?;
    Ok(())
}

/// The active key of the file, or `None` when no row is active. A file with
/// no key state table has no active key.
pub(crate) fn active_key(conn: &Connection) -> SqliteResult<Option<String>> {
    let present = conn
        .prepare_cached(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'harvest_codec_key_state'",
        )?
        .exists([])?;
    if !present {
        return Ok(None);
    }
    conn.prepare_cached("SELECT key_id FROM harvest_codec_key_state WHERE state = ?1 LIMIT 1")?
        .query_row([KEY_STATE_ACTIVE], |r| r.get(0))
        .optional()
        .map_err(Into::into)
}
