//! File-backed stores for the agent: memory, delivery, the heartbeat
//! precheck, and the blobs of the response cache.
//!
//! Each store writes under the state directory. A write goes to a synced
//! scratch file and then a rename. So a crash or a power cut leaves the old
//! file or the new one, never half of one.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use autumn_harvest::payload_store::{PayloadStore, PayloadStoreError, PayloadStoreFuture};
use autumn_harvest_agent::anthropic::TurnStore;
use autumn_harvest_agent::memory::{MemoryOp, apply_labelled_op};
use autumn_harvest_agent::{
    AgentError, BoxFuture, CacheIndex, CacheKey, Delivery, EditKey, ErrorKind, HeartbeatTask,
    MemoryBlock, MemoryScope, MemoryStore, Precheck, Report, ReportSource, SessionId,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::lab::Lab;

/// A file name for any key: its SHA-256 in hex.
pub(crate) fn hashed(key: &str) -> String {
    hashed_bytes(key.as_bytes())
}

/// The SHA-256 of `bytes`, in hex.
pub(crate) fn hashed_bytes(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

fn hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut text, b| {
            let _ = write!(text, "{b:02x}");
            text
        })
}

/// The stored state of one memory scope.
#[derive(Debug, Default, Serialize, Deserialize)]
struct ScopeFile {
    blocks: Vec<MemoryBlock>,
    /// Each applied key, with its error if the edit failed.
    applied: BTreeMap<String, Option<AppliedError>>,
}

/// The error of a failed edit, as the file keeps it.
///
/// A retry of the key returns it with its kind, as the built-in stores do.
/// A file from before issue #3012 holds the message only. That message,
/// and a kind that this build does not know, read as `Tool`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum AppliedError {
    Kinded { kind: String, message: String },
    Message(String),
}

impl AppliedError {
    fn of(err: &AgentError) -> Self {
        let kind = serde_json::to_value(err.kind())
            .ok()
            .and_then(|kind| kind.as_str().map(str::to_owned))
            .unwrap_or_default();
        Self::Kinded {
            kind,
            message: err.message().to_owned(),
        }
    }

    fn to_error(&self) -> AgentError {
        match self {
            Self::Kinded { kind, message } => {
                let kind =
                    serde_json::from_value(Value::String(kind.clone())).unwrap_or(ErrorKind::Tool);
                AgentError::new(kind, message.clone())
            }
            Self::Message(message) => AgentError::new(ErrorKind::Tool, message.clone()),
        }
    }
}

/// A [`MemoryStore`] with one JSON file per scope.
///
/// The file holds the blocks and every applied [`EditKey`] with its first
/// result. A key that comes back after a crash changes nothing.
#[derive(Debug)]
pub struct FileMemoryStore {
    dir: PathBuf,
    lock: Mutex<()>,
}

impl FileMemoryStore {
    /// A store under `dir`.
    ///
    /// # Errors
    ///
    /// Returns an error when `dir` cannot be created.
    pub fn new(dir: impl Into<PathBuf>) -> Result<Self, String> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)
            .map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
        Ok(Self {
            dir,
            lock: Mutex::new(()),
        })
    }

    fn path(&self, scope: &MemoryScope) -> PathBuf {
        self.dir.join(format!("{}.json", hashed(scope.as_str())))
    }

    fn read(&self, scope: &MemoryScope) -> Result<ScopeFile, AgentError> {
        match read_regular(&self.path(scope)) {
            Ok(Some(bytes)) => serde_json::from_slice(&bytes)
                .map_err(|e| AgentError::new(ErrorKind::Decode, format!("memory file: {e}"))),
            Ok(None) => Ok(ScopeFile {
                blocks: MemoryBlock::defaults(),
                applied: BTreeMap::new(),
            }),
            Err(e) => Err(AgentError::new(
                ErrorKind::Unavailable,
                format!("memory read: {e}"),
            )),
        }
    }

    /// Apply `op` from a run with the flow labels `labels`. Each entry keeps
    /// its labels in the file, so a note keeps its taint across a restart
    /// (issue #2272).
    fn apply_now(
        &self,
        scope: &MemoryScope,
        op: &MemoryOp,
        key: &EditKey,
        labels: &BTreeSet<String>,
    ) -> Result<MemoryBlock, AgentError> {
        let _guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut file = self.read(scope)?;
        let tool_error = |message: &str| AgentError::new(ErrorKind::Tool, message);
        let current = |file: &ScopeFile| {
            file.blocks
                .iter()
                .find(|block| block.label == op.block())
                .cloned()
                .ok_or_else(|| tool_error(&format!("no memory block named {:?}", op.block())))
        };
        match file.applied.get(key.as_str()) {
            Some(Some(error)) => return Err(error.to_error()),
            Some(None) => return current(&file),
            None => {}
        }
        let result = file
            .blocks
            .iter_mut()
            .find(|block| block.label == op.block())
            .map_or_else(
                || {
                    Err(tool_error(&format!(
                        "no memory block named {:?}",
                        op.block()
                    )))
                },
                |block| apply_labelled_op(block, op, labels).map(|()| block.clone()),
            );
        file.applied.insert(
            key.as_str().to_string(),
            result.as_ref().err().map(AppliedError::of),
        );
        let bytes = serde_json::to_vec_pretty(&file)
            .map_err(|e| AgentError::new(ErrorKind::Decode, format!("memory file: {e}")))?;
        write_atomic(&self.path(scope), &bytes)
            .map_err(|e| AgentError::new(ErrorKind::Unavailable, e))?;
        result
    }
}

impl MemoryStore for FileMemoryStore {
    fn load<'a>(
        &'a self,
        scope: &'a MemoryScope,
    ) -> BoxFuture<'a, Result<Vec<MemoryBlock>, AgentError>> {
        let blocks = {
            let _guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
            self.read(scope).map(|file| file.blocks)
        };
        Box::pin(std::future::ready(blocks))
    }

    fn apply<'a>(
        &'a self,
        scope: &'a MemoryScope,
        op: MemoryOp,
        key: &'a EditKey,
    ) -> BoxFuture<'a, Result<MemoryBlock, AgentError>> {
        Box::pin(std::future::ready(self.apply_now(
            scope,
            &op,
            key,
            &BTreeSet::new(),
        )))
    }

    fn apply_labelled<'a>(
        &'a self,
        scope: &'a MemoryScope,
        op: MemoryOp,
        key: &'a EditKey,
        labels: &'a BTreeSet<String>,
    ) -> BoxFuture<'a, Result<MemoryBlock, AgentError>> {
        Box::pin(std::future::ready(self.apply_now(scope, &op, key, labels)))
    }

    /// Add `block` to the file of the scope once. A new scope holds only
    /// `block`.
    fn ensure_block<'a>(
        &'a self,
        scope: &'a MemoryScope,
        block: MemoryBlock,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        let added = (|| {
            let _guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
            let mut file = match read_regular(&self.path(scope)) {
                Ok(None) => ScopeFile {
                    blocks: Vec::new(),
                    applied: BTreeMap::new(),
                },
                Ok(Some(_)) => self.read(scope)?,
                Err(e) => {
                    return Err(AgentError::new(
                        ErrorKind::Unavailable,
                        format!("memory read: {e}"),
                    ));
                }
            };
            if file.blocks.iter().any(|held| held.label == block.label) {
                return Ok(());
            }
            file.blocks.push(block);
            let bytes = serde_json::to_vec_pretty(&file)
                .map_err(|e| AgentError::new(ErrorKind::Decode, format!("memory file: {e}")))?;
            write_atomic(&self.path(scope), &bytes)
                .map_err(|e| AgentError::new(ErrorKind::Unavailable, e))
        })();
        Box::pin(std::future::ready(added))
    }

    /// Delete the file of the scope: its entries and its applied keys.
    fn clear<'a>(&'a self, scope: &'a MemoryScope) -> BoxFuture<'a, Result<(), AgentError>> {
        let cleared = {
            let _guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
            match std::fs::remove_file(self.path(scope)) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(AgentError::new(
                    ErrorKind::Unavailable,
                    format!("memory clear: {e}"),
                )),
            }
        };
        Box::pin(std::future::ready(cleared))
    }
}

/// A [`Delivery`] that writes each report to `reports/<key>.md` in the
/// state directory of its lab. A second delivery of one key changes nothing.
#[derive(Debug, Clone)]
pub struct FileDelivery {
    labs: Arc<Vec<Lab>>,
}

impl FileDelivery {
    /// A delivery for `labs`.
    #[must_use]
    pub fn new(labs: Vec<Lab>) -> Self {
        Self {
            labs: Arc::new(labs),
        }
    }

    /// The report directory of `lab`.
    ///
    /// # Errors
    ///
    /// Returns an error when the directory cannot be created.
    pub fn dir(lab: &Lab) -> Result<PathBuf, String> {
        let dir = lab.state_dir()?.join("reports");
        std::fs::create_dir_all(&dir)
            .map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
        Ok(dir)
    }

    fn write(&self, report: &Report) -> Result<(), AgentError> {
        let session = report.session_id.as_ref().map(SessionId::as_str);
        let lab = Lab::serving(&self.labs, session).ok_or_else(|| {
            AgentError::new(
                ErrorKind::Config,
                "the report names no lab that this process serves",
            )
        })?;
        let dir = Self::dir(lab).map_err(|e| AgentError::new(ErrorKind::Unavailable, e))?;
        // The key dedupes a retried delivery: the same report, the same file.
        let path = dir.join(format!("{}.md", hashed(&report.key())));
        if !path.exists() {
            let text = format!(
                "# autoresearch report\n\nrun: {}\nstop: {:?}\n\n{}\n",
                report.run_id.as_str(),
                report.stop,
                report.text.trim()
            );
            write_atomic(&path, text.as_bytes())
                .map_err(|e| AgentError::new(ErrorKind::Unavailable, e))?;
        }
        // A heartbeat speaks only to alert, so the alert holds these rows.
        // A retry marks them too, when the process died before the mark.
        if report.source == ReportSource::Heartbeat {
            mark_alerted(lab).map_err(|e| AgentError::new(ErrorKind::Unavailable, e))?;
        }
        Ok(())
    }
}

impl Delivery for FileDelivery {
    fn deliver<'a>(&'a self, report: &'a Report) -> BoxFuture<'a, Result<(), AgentError>> {
        Box::pin(std::future::ready(self.write(report)))
    }
}

/// A [`Precheck`] that runs a heartbeat tick only when the newest
/// [`CRASH_STREAK`] rows of `results.tsv` are crashes, and no alert holds the
/// newest row yet.
///
/// The check is a pure read, as the [`Precheck`] contract asks. The mark
/// moves only when [`FileDelivery`] delivers a heartbeat alert. So a tick
/// whose model call fails leaves the rows for the next tick.
#[derive(Debug, Clone)]
pub struct ResultsPrecheck {
    labs: Arc<Vec<Lab>>,
}

/// The crashes in a row that a heartbeat speaks up about.
pub const CRASH_STREAK: usize = 3;

/// The file in the state directory that holds the row count at the last
/// delivered heartbeat alert.
const ALERTED: &str = "heartbeat.alerted";

impl ResultsPrecheck {
    /// A precheck for `labs`.
    #[must_use]
    pub fn new(labs: Vec<Lab>) -> Self {
        Self {
            labs: Arc::new(labs),
        }
    }

    /// `true` when a new crash streak waits for an alert. An unreadable lab
    /// skips the tick.
    fn check(&self, task: &HeartbeatTask) -> bool {
        let session = task.session_id.as_ref().map(SessionId::as_str);
        let Some(lab) = Lab::serving(&self.labs, session) else {
            return false;
        };
        let (Ok(rows), Ok(state)) = (lab.rows(), lab.state_dir()) else {
            return false;
        };
        let alerted: usize = read_regular(&state.join(ALERTED))
            .ok()
            .flatten()
            .and_then(|bytes| String::from_utf8_lossy(&bytes).trim().parse().ok())
            .unwrap_or(0);
        let streak = rows.len() >= CRASH_STREAK
            && rows
                .iter()
                .rev()
                .take(CRASH_STREAK)
                .all(|row| row.status == crate::rules::Status::Crash);
        streak && rows.len() > alerted
    }
}

/// Record that a heartbeat alert holds the rows of `lab` up to now.
fn mark_alerted(lab: &Lab) -> Result<(), String> {
    let rows = lab.rows()?.len();
    write_atomic(&lab.state_dir()?.join(ALERTED), rows.to_string().as_bytes())
}

impl Precheck for ResultsPrecheck {
    fn should_run<'a>(&'a self, task: &'a HeartbeatTask) -> BoxFuture<'a, bool> {
        Box::pin(std::future::ready(self.check(task)))
    }
}

/// A [`CacheIndex`] in one directory, so it outlives the process.
///
/// A model call whose result a crash lost runs again with the same request.
/// The index on disk then finds the stored answer. So the call is not paid
/// twice, and its answer does not change. Each entry is a file named by its
/// key. It holds an order number and the blob key. When the index is full, a
/// new entry evicts the oldest one.
#[derive(Debug)]
pub struct FileCacheIndex {
    dir: PathBuf,
    capacity: usize,
    /// The order number of the next entry.
    next: Mutex<u64>,
}

impl FileCacheIndex {
    /// An index in `dir` that holds at most `capacity` entries.
    ///
    /// # Errors
    ///
    /// Returns an error when `dir` cannot be created or read.
    pub fn new(dir: impl Into<PathBuf>, capacity: usize) -> Result<Self, String> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)
            .map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
        let index = Self {
            dir,
            capacity: capacity.max(1),
            next: Mutex::new(0),
        };
        let next = index.entries()?.last().map_or(0, |(order, ..)| order + 1);
        *index.next.lock().unwrap_or_else(PoisonError::into_inner) = next;
        Ok(index)
    }

    /// Each entry, oldest first: its order number, its file and its blob.
    /// A scratch file of a write is not an entry.
    fn entries(&self) -> Result<Vec<(u64, PathBuf, String)>, String> {
        let list = std::fs::read_dir(&self.dir)
            .map_err(|e| format!("cannot read {}: {e}", self.dir.display()))?;
        let mut entries: Vec<_> = list
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| {
                        name.len() == 64 && name.bytes().all(|b| b.is_ascii_hexdigit())
                    })
            })
            .filter_map(|path| read_entry(&path).map(|(order, blob)| (order, path, blob)))
            .collect();
        entries.sort();
        Ok(entries)
    }

    fn get_now(&self, key: &CacheKey) -> Option<String> {
        read_entry(&self.dir.join(key.as_str())).map(|(_, blob)| blob)
    }

    fn put_now(&self, key: &CacheKey, blob: &str) -> Result<Vec<String>, String> {
        let mut next = self.next.lock().unwrap_or_else(PoisonError::into_inner);
        let path = self.dir.join(key.as_str());
        let mut dropped: Vec<String> = read_entry(&path)
            .map(|(_, old)| old)
            .filter(|old| old != blob)
            .into_iter()
            .collect();
        write_atomic(&path, format!("{}\n{blob}\n", *next).as_bytes())?;
        *next += 1;
        drop(next);
        let entries = self.entries()?;
        let extra = entries.len().saturating_sub(self.capacity);
        for (_, oldest, old) in entries.into_iter().take(extra) {
            // Another write can evict the same entry first.
            match std::fs::remove_file(&oldest) {
                Ok(()) => dropped.push(old),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(format!("cannot remove {}: {e}", oldest.display())),
            }
        }
        Ok(dropped)
    }
}

/// The order number and the blob key in the entry file at `path`.
fn read_entry(path: &Path) -> Option<(u64, String)> {
    let bytes = read_regular(path).ok()??;
    let text = String::from_utf8_lossy(&bytes);
    let (order, blob) = text.split_once('\n')?;
    Some((order.parse().ok()?, blob.trim().to_string()))
}

impl CacheIndex for FileCacheIndex {
    fn get<'a>(&'a self, key: &'a CacheKey) -> BoxFuture<'a, Result<Option<String>, AgentError>> {
        Box::pin(std::future::ready(Ok(self.get_now(key))))
    }

    fn put<'a>(
        &'a self,
        key: &'a CacheKey,
        blob: String,
    ) -> BoxFuture<'a, Result<Vec<String>, AgentError>> {
        let result = self
            .put_now(key, &blob)
            .map_err(|e| AgentError::new(ErrorKind::Unavailable, e));
        Box::pin(std::future::ready(result))
    }
}

/// A content-addressed [`PayloadStore`] in one directory, for the response
/// cache. The key is the SHA-256 of the bytes.
#[derive(Debug, Clone)]
pub struct DirPayloadStore {
    dir: PathBuf,
}

impl DirPayloadStore {
    /// A store under `dir`.
    ///
    /// # Errors
    ///
    /// Returns an error when `dir` cannot be created.
    pub fn new(dir: impl Into<PathBuf>) -> Result<Self, String> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)
            .map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
        Ok(Self { dir })
    }

    /// The path of `key`. A key is 64 hex digits, so it cannot name a path
    /// outside the directory.
    fn path(&self, key: &str) -> Result<PathBuf, PayloadStoreError> {
        if key.len() == 64 && key.bytes().all(|b| b.is_ascii_hexdigit()) {
            Ok(self.dir.join(key))
        } else {
            Err(PayloadStoreError(format!("not a blob key: {key:?}")))
        }
    }
}

impl PayloadStore for DirPayloadStore {
    fn store_id(&self) -> &'static str {
        "autoresearch-dir"
    }

    fn put(&self, bytes: &[u8]) -> PayloadStoreFuture<'_, String> {
        let key = hex(&Sha256::digest(bytes));
        let result = self.path(&key).and_then(|path| {
            if path.exists() {
                return Ok(key.clone());
            }
            write_atomic(&path, bytes)
                .map(|()| key.clone())
                .map_err(PayloadStoreError)
        });
        Box::pin(std::future::ready(result))
    }

    fn get(&self, key: &str) -> PayloadStoreFuture<'_, Vec<u8>> {
        let result = self.path(key).and_then(|path| {
            read_regular(&path)
                .map_err(|e| PayloadStoreError(format!("blob {key}: {e}")))?
                .ok_or_else(|| PayloadStoreError(format!("blob {key}: it does not exist")))
        });
        Box::pin(std::future::ready(result))
    }

    fn delete(&self, key: &str) -> PayloadStoreFuture<'_, ()> {
        let result = self
            .path(key)
            .and_then(|path| match std::fs::remove_file(&path) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(PayloadStoreError(format!("blob {key}: {e}"))),
            });
        Box::pin(std::future::ready(result))
    }
}

/// Open `path` to read, and refuse anything but a regular file.
///
/// A run is code that the model wrote, and it can put a symlink in the lab
/// or the state directory. The open does not follow a symlink at `path`, so
/// the runner cannot read a file that the link names, such as
/// `/proc/self/environ`. The check uses the open handle, not the path, so
/// no swap can come between the two. Off Unix, a symlink is refused before
/// the open. Returns `None` when `path` does not exist.
///
/// # Errors
///
/// Returns an error when `path` is a symlink or not a regular file, or the
/// open fails.
pub fn open_regular(path: &Path) -> std::io::Result<Option<std::fs::File>> {
    #[cfg(unix)]
    let opened = {
        use rustix::fs::{Mode, OFlags};
        rustix::fs::open(
            path,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
            Mode::empty(),
        )
        .map(std::fs::File::from)
        .map_err(std::io::Error::from)
    };
    #[cfg(not(unix))]
    let opened = match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "a symlink",
        )),
        Ok(_) => std::fs::File::open(path),
        Err(e) => Err(e),
    };
    let file = match opened {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(not_regular(path, &e)),
    };
    if file.metadata()?.is_file() {
        Ok(Some(file))
    } else {
        Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("{} is not a regular file", path.display()),
        ))
    }
}

/// Open the lock file at `path`, and make it when it is missing.
///
/// It must be a regular file with one name. A run can plant a symlink or a
/// hard link there. A lock or a write must not reach another file, such as
/// the writer lock of the database. A pipe must not hang the runner, so
/// the open does not block. The file blocks as usual after the open,
/// because the trainer lock becomes the stdin of a run.
///
/// # Errors
///
/// Returns an error when the open fails, or the path is not a regular file.
pub fn open_lock(path: &Path) -> Result<std::fs::File, String> {
    #[cfg(unix)]
    let opened = {
        use rustix::fs::{Mode, OFlags};
        rustix::fs::open(
            path,
            OFlags::RDWR | OFlags::CREATE | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
            Mode::RUSR | Mode::WUSR,
        )
        .map(std::fs::File::from)
        .map_err(std::io::Error::from)
    };
    #[cfg(not(unix))]
    let opened = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path);
    let file = opened.map_err(|e| format!("cannot open {}: {e}", path.display()))?;
    let meta = file
        .metadata()
        .map_err(|e| format!("cannot open {}: {e}", path.display()))?;
    #[cfg(unix)]
    let one_name = std::os::unix::fs::MetadataExt::nlink(&meta) == 1;
    #[cfg(not(unix))]
    let one_name = true;
    if !meta.is_file() || !one_name {
        return Err(format!(
            "{} is not a regular file with one name",
            path.display()
        ));
    }
    #[cfg(unix)]
    rustix::fs::fcntl_setfl(&file, rustix::fs::OFlags::empty())
        .map_err(|e| format!("cannot open {}: {e}", path.display()))?;
    Ok(file)
}

/// The error of an open that [`open_regular`] refused. A symlink at the
/// path fails with `ELOOP`, and the message says so.
fn not_regular(path: &Path, error: &std::io::Error) -> std::io::Error {
    #[cfg(unix)]
    if error.raw_os_error() == Some(rustix::io::Errno::LOOP.raw_os_error()) {
        return std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "{} is a symlink, which the runner does not follow",
                path.display()
            ),
        );
    }
    std::io::Error::new(error.kind(), format!("{}: {error}", path.display()))
}

/// The bytes of the regular file at `path`, or `None` when it does not
/// exist. See [`open_regular`].
///
/// # Errors
///
/// Returns an error when `path` is a symlink or not a regular file, or a
/// read fails.
pub fn read_regular(path: &Path) -> std::io::Result<Option<Vec<u8>>> {
    use std::io::Read as _;
    let Some(mut file) = open_regular(path)? else {
        return Ok(None);
    };
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(Some(bytes))
}

/// Write `bytes` to `path` through a scratch file and a rename.
///
/// The scratch file is new: an old file or a symlink at its name is removed
/// first, so a planted link cannot redirect the write. The data is synced
/// before the rename, and the directory after it.
///
/// # Errors
///
/// Returns an error when a write or the rename fails.
pub fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), String> {
    use std::io::Write as _;
    use std::sync::atomic::{AtomicU64, Ordering};
    // Two threads of one process get two scratch names.
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let name = path
        .file_name()
        .ok_or_else(|| format!("{} has no file name", path.display()))?;
    let scratch = path.with_file_name(format!(
        ".{}.{}.{}.tmp",
        name.to_string_lossy(),
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let failed = |e: std::io::Error| {
        let _ = std::fs::remove_file(&scratch);
        format!("cannot write {}: {e}", path.display())
    };
    let _ = std::fs::remove_file(&scratch);
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&scratch)
        .map_err(failed)?;
    file.write_all(bytes).map_err(failed)?;
    file.sync_all().map_err(failed)?;
    drop(file);
    std::fs::rename(&scratch, path).map_err(failed)?;
    if let Some(dir) = path.parent()
        && let Ok(dir) = std::fs::File::open(dir)
    {
        let _ = dir.sync_all();
    }
    Ok(())
}

/// The raw turns of a Claude model, one JSON file per turn in `dir`.
///
/// A restarted process reads them, so a resumed run sends each thinking
/// block back. The file name is the turn key, which is a SHA-256 in hex.
#[derive(Debug, Clone)]
pub struct TurnDir {
    dir: PathBuf,
}

impl TurnDir {
    /// A store over `dir`. The first write makes the directory.
    #[must_use]
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    /// The file of `key`. A key that is not a SHA-256 in hex has no file,
    /// so no key can name a path outside `dir`.
    fn path(&self, key: &str) -> Option<PathBuf> {
        let hex = key.len() == 64 && key.bytes().all(|b| b.is_ascii_hexdigit());
        hex.then(|| self.dir.join(format!("{key}.json")))
    }
}

impl TurnStore for TurnDir {
    fn get(&self, key: &str) -> Option<Vec<Value>> {
        let bytes = read_regular(&self.path(key)?).ok()??;
        serde_json::from_slice(&bytes).ok()
    }

    fn put(&self, key: &str, raw: &[Value]) -> Result<(), AgentError> {
        let failed = |e: String| AgentError::new(ErrorKind::Unavailable, e);
        let path = self
            .path(key)
            .ok_or_else(|| AgentError::new(ErrorKind::Config, "a turn key is not a hash"))?;
        std::fs::create_dir_all(&self.dir).map_err(|e| failed(e.to_string()))?;
        let bytes = serde_json::to_vec(raw).map_err(|e| failed(e.to_string()))?;
        write_atomic(&path, &bytes).map_err(failed)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use autumn_harvest_agent::{ReportSource, RunId, SessionId};

    use super::*;
    use crate::results::ResultRow;
    use crate::rules::Status;

    fn add(text: &str) -> MemoryOp {
        MemoryOp::Add {
            block: "memory".into(),
            text: text.into(),
        }
    }

    /// A cache over the blobs and the index in `dir`, as a new process
    /// builds it.
    fn disk_cache(dir: &Path, capacity: usize) -> autumn_harvest_agent::ResponseCache {
        autumn_harvest_agent::ResponseCache::new(
            Arc::new(DirPayloadStore::new(dir.join("blobs")).unwrap()),
            Arc::new(FileCacheIndex::new(dir.join("index"), capacity).unwrap()),
            autumn_harvest::payload_codec::PayloadCodecs::default(),
        )
    }

    fn chat(
        text: &str,
    ) -> (
        autumn_harvest_agent::ChatRequest,
        autumn_harvest_agent::ChatResponse,
    ) {
        use autumn_harvest_agent::{ChatMessage, ChatRole, ContentPart, StopReason, TokenUsage};
        (
            autumn_harvest_agent::ChatRequest {
                messages: vec![ChatMessage::text(ChatRole::User, text)],
                tools: Vec::new(),
                max_tokens: Some(64),
                temperature: None,
                draw: None,
            },
            autumn_harvest_agent::ChatResponse {
                content: vec![ContentPart::Text(format!("answer to {text}"))],
                stop_reason: StopReason::EndTurn,
                usage: TokenUsage::new(10, 5),
            },
        )
    }

    #[test]
    fn a_turn_survives_in_the_turn_directory() {
        let dir = tempfile::tempdir().unwrap();
        let raw = vec![serde_json::json!({"type": "thinking", "thinking": "", "signature": "s"})];
        let key = "b7a2938c960c1c6955c99292910d767edc89d2d117f2343da65badacccb5be11";
        TurnDir::new(dir.path().join("turns"))
            .put(key, &raw)
            .unwrap();
        assert!(
            dir.path()
                .join("turns")
                .join(format!("{key}.json"))
                .is_file()
        );
        let restarted = TurnDir::new(dir.path().join("turns"));
        assert_eq!(restarted.get(key), Some(raw.clone()));
        assert_eq!(restarted.get(&"0".repeat(64)), None);
        // A key that is not a hash names no file, so it cannot leave `dir`.
        assert!(restarted.put("../escape", &raw).is_err());
        assert_eq!(restarted.get("../escape"), None);
    }

    /// A model call whose result a crash lost runs again in a new process.
    /// The index on disk finds the stored answer.
    #[tokio::test]
    async fn the_cache_index_survives_a_new_process_and_evicts_the_oldest() {
        use autumn_harvest_agent::KeyTenant;
        let dir = tempfile::tempdir().unwrap();
        let first = disk_cache(dir.path(), 2);
        let (ask, answer) = chat("one");
        let one = first.key(KeyTenant::None, "m", &ask).unwrap();
        first.store(&one, &answer).await.unwrap();
        let again = disk_cache(dir.path(), 2);
        assert_eq!(again.lookup(&one).await.unwrap(), Some(answer));
        // Two more entries: the oldest goes, and so does its blob.
        for text in ["two", "three"] {
            let (ask, answer) = chat(text);
            let key = again.key(KeyTenant::None, "m", &ask).unwrap();
            again.store(&key, &answer).await.unwrap();
        }
        assert_eq!(again.lookup(&one).await.unwrap(), None);
        let blobs = std::fs::read_dir(dir.path().join("blobs")).unwrap().count();
        assert_eq!(blobs, 2);
    }

    #[tokio::test]
    async fn memory_survives_a_new_store_and_dedupes_a_key() {
        let dir = tempfile::tempdir().unwrap();
        let scope = MemoryScope::new("autoresearch/oct17");
        let store = FileMemoryStore::new(dir.path()).unwrap();
        store
            .apply(&scope, add("tried MATRIX_LR"), &EditKey::new("k1"))
            .await
            .unwrap();
        // The same key again, after a crash: nothing changes.
        store
            .apply(&scope, add("tried MATRIX_LR"), &EditKey::new("k1"))
            .await
            .unwrap();
        let reopened = FileMemoryStore::new(dir.path()).unwrap();
        let blocks = reopened.load(&scope).await.unwrap();
        let memory = blocks.iter().find(|b| b.label == "memory").unwrap();
        assert_eq!(memory.entries, vec!["tried MATRIX_LR".to_string()]);
        // A new scope gets the default blocks.
        let other = reopened.load(&MemoryScope::new("other")).await.unwrap();
        assert!(other.iter().all(|b| b.entries.is_empty()));
    }

    // A note from a run with flow labels keeps them across a new store, and
    // a clear removes the scope (issue #2272). Before the fix the default
    // refused every labelled write, so a tainted run kept no note.
    #[tokio::test]
    async fn a_labelled_note_keeps_its_labels_and_a_clear_removes_it() {
        let dir = tempfile::tempdir().unwrap();
        let scope = MemoryScope::new("autoresearch/oct17");
        let store = FileMemoryStore::new(dir.path()).unwrap();
        let labels: BTreeSet<String> = ["untrusted".to_string()].into();
        store
            .apply_labelled(&scope, add("tried raise LR"), &EditKey::new("k1"), &labels)
            .await
            .unwrap();
        let reopened = FileMemoryStore::new(dir.path()).unwrap();
        let blocks = reopened.load(&scope).await.unwrap();
        let memory = blocks.iter().find(|b| b.label == "memory").unwrap();
        assert_eq!(memory.entries, vec!["tried raise LR".to_string()]);
        assert_eq!(memory.labels.get("tried raise LR"), Some(&labels));
        reopened.clear(&scope).await.unwrap();
        let cleared = reopened.load(&scope).await.unwrap();
        assert!(cleared.iter().all(|b| b.entries.is_empty()));
        // A cleared scope forgets its keys, so the same key applies again.
        reopened
            .apply(&scope, add("tried raise LR"), &EditKey::new("k1"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_failed_edit_keeps_its_key_and_its_error() {
        let dir = tempfile::tempdir().unwrap();
        let scope = MemoryScope::new("s");
        let store = FileMemoryStore::new(dir.path()).unwrap();
        let remove = MemoryOp::Remove {
            block: "memory".into(),
            old: "absent".into(),
        };
        let first = store
            .apply(&scope, remove.clone(), &EditKey::new("k"))
            .await;
        assert!(first.is_err());
        store
            .apply(&scope, add("absent entry"), &EditKey::new("k2"))
            .await
            .unwrap();
        // The retry of `k` returns the stored error, not a new success.
        let retry = store.apply(&scope, remove, &EditKey::new("k")).await;
        assert_eq!(retry.unwrap_err(), first.unwrap_err());
    }

    #[test]
    fn an_applied_error_keeps_its_kind_and_an_older_file_reads_as_tool() {
        let err = AgentError::refused("no entry in \"memory\" contains \"tea\"");
        let stored = serde_json::to_value(AppliedError::of(&err)).unwrap();
        let back: AppliedError = serde_json::from_value(stored).unwrap();
        assert_eq!(back.to_error(), err);
        // A file from before issue #3012 holds the message only.
        let older: AppliedError = serde_json::from_value(serde_json::json!("no entry")).unwrap();
        assert_eq!(older.to_error().kind(), ErrorKind::Tool);
        // A kind from a newer build reads as `Tool` too.
        let newer: AppliedError = serde_json::from_value(
            serde_json::json!({"kind": "kind_from_a_newer_build", "message": "m"}),
        )
        .unwrap();
        assert_eq!(newer.to_error().kind(), ErrorKind::Tool);
    }

    fn report(lab: &Lab, segment: u32) -> Report {
        Report {
            source: ReportSource::Run,
            run_id: RunId::new("exec-1"),
            segment,
            session_id: Some(SessionId::new(lab.root().display().to_string())),
            text: "Morning report: 3 experiments.".into(),
            stop: autumn_harvest_agent::AgentStop::Completed,
        }
    }

    #[tokio::test]
    async fn a_report_lands_once_in_its_lab() {
        let dir = tempfile::tempdir().unwrap();
        let lab = Lab::init(dir.path().join("lab")).unwrap();
        let delivery = FileDelivery::new(vec![lab.clone()]);
        delivery.deliver(&report(&lab, 0)).await.unwrap();
        delivery.deliver(&report(&lab, 0)).await.unwrap();
        let files: Vec<_> = std::fs::read_dir(FileDelivery::dir(&lab).unwrap())
            .unwrap()
            .collect();
        assert_eq!(files.len(), 1);
        let mut stranger = report(&lab, 1);
        stranger.session_id = Some(SessionId::new("/not/a/lab"));
        assert!(delivery.deliver(&stranger).await.is_err());
    }

    #[tokio::test]
    async fn the_precheck_runs_a_tick_only_for_a_new_crash_streak() {
        let dir = tempfile::tempdir().unwrap();
        let lab = Lab::init(dir.path().join("lab")).unwrap();
        let precheck = ResultsPrecheck::new(vec![lab.clone()]);
        let tick = crate::agent::heartbeat_task(lab.root());
        let row = |status: Status, key: &str| {
            let row = ResultRow {
                commit: "aaaaaaa".into(),
                val_bpb: 1.0,
                memory_gb: 1.0,
                status,
                description: key.into(),
            };
            lab.record(&row, key).unwrap();
        };
        assert!(!precheck.should_run(&tick).await, "no rows yet");
        row(Status::Keep, "k1");
        for key in ["c1", "c2"] {
            row(Status::Crash, key);
        }
        assert!(!precheck.should_run(&tick).await, "two crashes");
        row(Status::Crash, "c3");
        assert!(precheck.should_run(&tick).await, "three crashes");
        // The check has no side effect: a tick that failed runs again.
        assert!(
            precheck.should_run(&tick).await,
            "the same streak, no alert yet"
        );
        let alert = Report {
            source: ReportSource::Heartbeat,
            ..report(&lab, 0)
        };
        FileDelivery::new(vec![lab.clone()])
            .deliver(&alert)
            .await
            .unwrap();
        assert!(
            !precheck.should_run(&tick).await,
            "the alert holds the rows"
        );
        row(Status::Crash, "c4");
        assert!(
            precheck.should_run(&tick).await,
            "a new crash in the streak"
        );
    }

    #[tokio::test]
    async fn a_redelivered_alert_marks_its_rows() {
        let dir = tempfile::tempdir().unwrap();
        let lab = Lab::init(dir.path().join("lab")).unwrap();
        let precheck = ResultsPrecheck::new(vec![lab.clone()]);
        let tick = crate::agent::heartbeat_task(lab.root());
        for key in ["c1", "c2", "c3"] {
            let row = ResultRow {
                commit: "aaaaaaa".into(),
                val_bpb: 0.0,
                memory_gb: 0.0,
                status: Status::Crash,
                description: key.into(),
            };
            lab.record(&row, key).unwrap();
        }
        let alert = Report {
            source: ReportSource::Heartbeat,
            ..report(&lab, 0)
        };
        let delivery = FileDelivery::new(vec![lab.clone()]);
        delivery.deliver(&alert).await.unwrap();
        // The process died after the report and before the mark.
        std::fs::remove_file(lab.state_dir().unwrap().join(ALERTED)).unwrap();
        delivery.deliver(&alert).await.unwrap();
        assert!(
            !precheck.should_run(&tick).await,
            "the redelivery marks the rows"
        );
    }

    /// A run can plant a link in the state directory. The memory store and
    /// the blob store refuse it, so no model reads another file through them.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_stores_refuse_a_planted_link() {
        let dir = tempfile::tempdir().unwrap();
        let memory = FileMemoryStore::new(dir.path().join("memory")).unwrap();
        let (mine, other) = (MemoryScope::new("mine"), MemoryScope::new("other"));
        memory
            .apply(&other, add("a secret note"), &EditKey::new("k1"))
            .await
            .unwrap();
        std::os::unix::fs::symlink(memory.path(&other), memory.path(&mine)).unwrap();
        assert!(memory.load(&mine).await.is_err());
        let secret = dir.path().join("secret");
        std::fs::write(&secret, "KEY=hunter2").unwrap();
        let blobs = DirPayloadStore::new(dir.path().join("blobs")).unwrap();
        let key = "a".repeat(64);
        std::os::unix::fs::symlink(&secret, dir.path().join("blobs").join(&key)).unwrap();
        assert!(blobs.get(&key).await.is_err());
    }

    /// A lock file opens without a block, then blocks as usual. The trainer
    /// lock becomes the stdin of a run, which must see a plain file.
    #[cfg(unix)]
    #[test]
    fn a_lock_file_opens_as_a_plain_file() {
        let dir = tempfile::tempdir().unwrap();
        let file = open_lock(&dir.path().join("a.lock")).unwrap();
        let flags = rustix::fs::fcntl_getfl(&file).unwrap();
        assert!(!flags.contains(rustix::fs::OFlags::NONBLOCK), "{flags:?}");
        std::os::unix::fs::symlink(dir.path().join("a.lock"), dir.path().join("b.lock")).unwrap();
        assert!(open_lock(&dir.path().join("b.lock")).is_err());
        // A hard link would send a lock or a write to another file of the
        // runner, such as the writer lock of the database.
        std::fs::hard_link(dir.path().join("a.lock"), dir.path().join("c.lock")).unwrap();
        assert!(open_lock(&dir.path().join("c.lock")).is_err());
    }

    #[tokio::test]
    async fn the_blob_store_round_trips_and_deletes() {
        let dir = tempfile::tempdir().unwrap();
        let store = DirPayloadStore::new(dir.path()).unwrap();
        let key = store.put(b"hello").await.unwrap();
        assert_eq!(store.put(b"hello").await.unwrap(), key, "content addressed");
        assert_eq!(store.get(&key).await.unwrap(), b"hello");
        store.delete(&key).await.unwrap();
        assert!(store.get(&key).await.is_err());
        assert!(store.get("../escape").await.is_err());
    }

    #[cfg(unix)]
    #[test]
    fn an_atomic_write_does_not_follow_a_planted_link() {
        let dir = tempfile::tempdir().unwrap();
        let victim = dir.path().join("victim");
        std::fs::write(&victim, "keep me").unwrap();
        let path = dir.path().join("f.json");
        // A link at a scratch name that an older build used.
        let scratch = dir
            .path()
            .join(format!(".f.json.{}.0.tmp", std::process::id()));
        std::os::unix::fs::symlink(&victim, scratch).unwrap();
        write_atomic(&path, b"new").unwrap();
        assert_eq!(std::fs::read_to_string(&victim).unwrap(), "keep me");
        assert!(!path.is_symlink());
        assert_eq!(std::fs::read(&path).unwrap(), b"new");
    }

    #[test]
    fn an_atomic_write_replaces_the_whole_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.json");
        write_atomic(&path, b"one").unwrap();
        write_atomic(&path, b"two").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"two");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    /// The runner reads a state file only when it is a regular file. A
    /// symlink is refused, a pipe is refused without a wait, and a missing
    /// file is `None`.
    #[cfg(unix)]
    #[test]
    fn a_read_refuses_a_symlink_and_a_pipe() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target");
        std::fs::write(&target, "KEY=hunter2").unwrap();
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert!(read_regular(&link).is_err());
        let pipe = dir.path().join("pipe");
        rustix::fs::mknodat(
            rustix::fs::CWD,
            &pipe,
            rustix::fs::FileType::Fifo,
            rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
            0,
        )
        .unwrap();
        assert!(read_regular(&pipe).is_err());
        assert_eq!(read_regular(&dir.path().join("none")).unwrap(), None);
        assert_eq!(read_regular(&target).unwrap().unwrap(), b"KEY=hunter2");
    }
}
