//! The image that a jailed launcher pins at its start, and the watch for a
//! write to a pinned file.

use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use super::snapshot::{SNAPSHOT_MEMORY_FILE, SNAPSHOT_STATE_FILE, SnapshotFiles, SnapshotMeta};
use super::{BootMethod, LauncherConfig};
use crate::sandbox::error::SandboxError;
use crate::sandbox::firecracker::config::{
    KERNEL_FILE, PINNED_IMAGE_SUFFIX, ROOTFS_FILE, VM_ID_PREFIX,
};

/// The image files of a launcher, hard-linked at its start into a directory
/// of its own.
#[derive(Debug)]
pub(super) struct PinnedImage {
    pub(super) dir: PathBuf,
    pub(super) kernel: PathBuf,
    pub(super) rootfs: PathBuf,
    pub(super) snapshot: Option<SnapshotFiles>,
    /// The manifest of the snapshot, checked at the pin.
    pub(super) meta: Option<SnapshotMeta>,
    /// Each pinned file, with its stamp from before the pin checks it.
    stamps: Vec<(PathBuf, FileStamp)>,
    /// The watch for a write to a pinned file.
    watch: WriteWatch,
}

/// What a pin records of an image file.
///
/// A hard link shares its inode, so a write in place reaches the pin. A
/// plain write changes the modification time. A write that keeps the size
/// and the time passes this check, as `cp -p` can, so [`WriteWatch`] also
/// watches each file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FileStamp {
    dev: u64,
    ino: u64,
    size: u64,
    mtime: (i64, i64),
}

impl FileStamp {
    pub(super) fn of(path: &Path) -> std::io::Result<Self> {
        use std::os::unix::fs::MetadataExt as _;
        let meta = std::fs::metadata(path)?;
        Ok(Self {
            dev: meta.dev(),
            ino: meta.ino(),
            size: meta.size(),
            mtime: (meta.mtime(), meta.mtime_nsec()),
        })
    }
}

/// An inotify watch for a write to the pinned image files.
///
/// The watch is on each inode, so it sees a write or a truncate through any
/// hard link. A link, an unlink and a read are not writes, so launches do not
/// trip it. A write through a shared memory map makes no event. It moves the
/// modification time that [`FileStamp`] checks only when it dirties a clean
/// page.
#[derive(Debug)]
pub(super) struct WriteWatch {
    fd: std::os::fd::OwnedFd,
    /// The watch descriptor of each watched file, in order.
    watches: Vec<libc::c_int>,
    /// Set at the first event, and never cleared.
    written: Mutex<bool>,
}

impl WriteWatch {
    /// Watch each file of `paths` for a write.
    ///
    /// # Errors
    ///
    /// Returns the error of `inotify_init1` or `inotify_add_watch`, such as
    /// a full `fs.inotify` limit.
    pub(super) fn new(paths: &[&Path]) -> std::io::Result<Self> {
        use std::os::fd::FromRawFd as _;
        // SAFETY: inotify_init1 reads no memory.
        let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let mut watch = Self {
            // SAFETY: the descriptor is new, and nothing else owns it.
            fd: unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) },
            watches: Vec::with_capacity(paths.len()),
            written: Mutex::new(false),
        };
        for path in paths {
            let descriptor = watch.add(path)?;
            watch.watches.push(descriptor);
        }
        Ok(watch)
    }

    /// Watch `path` for a write, and return the watch descriptor.
    ///
    /// A hard link does not follow a symbolic link, so neither does the
    /// watch.
    fn add(&self, path: &Path) -> std::io::Result<libc::c_int> {
        use std::os::fd::AsRawFd as _;
        use std::os::unix::ffi::OsStrExt as _;
        let path = std::ffi::CString::new(path.as_os_str().as_bytes())?;
        // SAFETY: the path is a NUL-terminated string that outlives the call,
        // and the descriptor is open.
        let descriptor = unsafe {
            libc::inotify_add_watch(
                self.fd.as_raw_fd(),
                path.as_ptr(),
                libc::IN_MODIFY | libc::IN_DONT_FOLLOW,
            )
        };
        if descriptor < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(descriptor)
    }

    /// Whether each of `paths` is the file that the watch of the same index
    /// watches.
    ///
    /// One inotify instance gives one descriptor to each inode. A second
    /// watch on a watched inode returns the first descriptor, through any of
    /// its hard links.
    pub(super) fn watches(&self, paths: &[&Path]) -> std::io::Result<bool> {
        if paths.len() != self.watches.len() {
            return Ok(false);
        }
        for (path, watched) in paths.iter().zip(&self.watches) {
            if self.add(path)? != *watched {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Whether a watched file had a write since the watch started.
    ///
    /// Each event counts: a write, a lost watch or an overflow. So does a
    /// failed read, so the check fails closed.
    pub(super) fn written(&self) -> bool {
        // The read takes the events from the queue. So the read and the flag
        // share one lock. Otherwise a second check could find the queue empty
        // before the first check sets the flag.
        let mut written = self.written.lock().unwrap_or_else(PoisonError::into_inner);
        *written = *written || self.take_event();
        *written
    }

    /// Whether a read takes at least one event from the queue. A failed read
    /// counts as one, so the check fails closed.
    fn take_event(&self) -> bool {
        use std::os::fd::AsRawFd as _;
        let mut events = [0u8; 4096];
        loop {
            // SAFETY: the buffer is valid for its length, and the descriptor
            // is open.
            let n = unsafe {
                libc::read(
                    self.fd.as_raw_fd(),
                    events.as_mut_ptr().cast(),
                    events.len(),
                )
            };
            if n > 0 {
                return true;
            }
            if n == 0 {
                return false;
            }
            match std::io::Error::last_os_error().kind() {
                std::io::ErrorKind::Interrupted => {}
                std::io::ErrorKind::WouldBlock => return false,
                _ => return true,
            }
        }
    }
}

/// Check that each file of `stamps` keeps its stamp.
///
/// # Errors
///
/// Returns [`SandboxError::Config`] when a file changed or cannot be read.
/// A launch would boot bytes that the pin did not check, and a retry cannot
/// help until the worker restarts.
fn check_stamps(stamps: &[(PathBuf, FileStamp)]) -> Result<(), SandboxError> {
    for (path, stamp) in stamps {
        let found = FileStamp::of(path);
        if found.as_ref().is_ok_and(|found| found == stamp) {
            continue;
        }
        let found = found.map_or_else(|e| e.to_string(), |found| format!("{found:?}"));
        return Err(SandboxError::Config(format!(
            "the pinned image file {} changed after the pin: it had {stamp:?}, and it has \
             {found}; a hard link shares its inode, so a write in place reaches the pin; \
             publish an image by rename and restart the worker",
            path.display()
        )));
    }
    Ok(())
}

impl PinnedImage {
    /// Check that no pinned file changed since the pin.
    ///
    /// # Errors
    ///
    /// Returns [`SandboxError::Config`] when a file changed. A launch would
    /// boot bytes that the pin did not check, and a retry cannot help until
    /// the worker restarts.
    pub(super) fn check(&self) -> Result<(), SandboxError> {
        check_stamps(&self.stamps)?;
        if self.watch.written() {
            return Err(SandboxError::Config(format!(
                "a pinned image file in {} had a write in place after the pin; a hard link \
                 shares its inode, so the write reaches the pin; publish an image by rename \
                 and restart the worker",
                self.dir.display()
            )));
        }
        Ok(())
    }

    /// Hard-link the image files of `config` into the directory of `owner`
    /// under `vm_root`. The construction checked that they are on the file
    /// system of the jail, so nothing is copied.
    ///
    /// # Errors
    ///
    /// Returns [`SandboxError::Config`] when a link fails. Nothing is left.
    pub(super) fn pin(
        config: &LauncherConfig,
        vm_root: &Path,
        owner: &str,
    ) -> Result<Self, SandboxError> {
        Self::pin_with(config, vm_root, owner, || {})
    }

    /// [`Self::pin`], with `after_stamps` run once the stamps are taken, so
    /// a test can write in the window.
    pub(super) fn pin_with(
        config: &LauncherConfig,
        vm_root: &Path,
        owner: &str,
        after_stamps: impl FnOnce(),
    ) -> Result<Self, SandboxError> {
        use std::os::unix::fs::DirBuilderExt as _;
        let dir = vm_root.join(format!("{VM_ID_PREFIX}{owner}{PINNED_IMAGE_SUFFIX}"));
        let fail = |what: &Path, e: &std::io::Error| {
            SandboxError::Config(format!(
                "cannot pin {} in {}: {e}",
                what.display(),
                dir.display()
            ))
        };
        // A publish renames files under an exclusive lock of their directory.
        // The shared locks keep all links of the pin inside one publish.
        let mut files = vec![config.image.kernel.as_path(), config.image.rootfs.as_path()];
        if let BootMethod::Snapshot(snapshot) = &config.boot {
            files.extend([snapshot.state.as_path(), snapshot.memory.as_path()]);
        }
        let _locks = lock_dirs(&files, libc::LOCK_SH, IMAGE_LOCK_WAIT).map_err(|e| {
            SandboxError::Unavailable(format!(
                "cannot lock the image directories for the pin: {e}; a publish can hold them"
            ))
        })?;
        // The lock keeps out a rename, but not a write in place. The watch
        // comes first, so it sees each write after the stamps.
        let watch = WriteWatch::new(&files).map_err(|e| {
            SandboxError::Config(format!(
                "cannot watch the image files for writes: {e}; check the fs.inotify limits"
            ))
        })?;
        // The stamps come before the checks, so the pin refuses a write after
        // them.
        let stamps = files
            .iter()
            .map(|file| FileStamp::of(file).map_err(|e| fail(file, &e)))
            .collect::<Result<Vec<_>, _>>()?;
        after_stamps();
        // The manifest lands with the pair, so the lock covers it too.
        let meta = match &config.boot {
            BootMethod::Snapshot(snapshot) => Some(SnapshotMeta::check(config, snapshot)?),
            BootMethod::ConfigFile | BootMethod::Api => None,
        };
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&dir)
            .map_err(|e| fail(vm_root, &e))?;
        let link = |from: &Path, name: &str| {
            let to = dir.join(name);
            std::fs::hard_link(from, &to).map_err(|e| fail(from, &e))?;
            Ok::<_, SandboxError>(to)
        };
        let pinned = (|| {
            let snapshot = match &config.boot {
                BootMethod::Snapshot(files) => Some(SnapshotFiles {
                    state: link(&files.state, SNAPSHOT_STATE_FILE)?,
                    memory: link(&files.memory, SNAPSHOT_MEMORY_FILE)?,
                }),
                BootMethod::ConfigFile | BootMethod::Api => None,
            };
            let kernel = link(&config.image.kernel, KERNEL_FILE)?;
            let rootfs = link(&config.image.rootfs, ROOTFS_FILE)?;
            // The links come in the order of `files`.
            let links: Vec<PathBuf> = [&kernel, &rootfs]
                .into_iter()
                .chain(snapshot.iter().flat_map(|s| [&s.state, &s.memory]))
                .cloned()
                .collect();
            // Each link must be the file that the watch watches. A rename
            // outside the lock could swap a file after the watch.
            let linked: Vec<&Path> = links.iter().map(PathBuf::as_path).collect();
            if !watch.watches(&linked).map_err(|e| fail(&dir, &e))? {
                return Err(SandboxError::Config(format!(
                    "an image file was replaced during the pin of {}; publish an image under \
                     the lock of its directory",
                    dir.display()
                )));
            }
            let pinned = Self {
                dir: dir.clone(),
                kernel,
                rootfs,
                snapshot,
                meta,
                stamps: links.into_iter().zip(stamps).collect(),
                watch,
            };
            pinned.check()?;
            Ok(pinned)
        })();
        if pinned.is_err() {
            let _ = crate::sandbox::exec::remove_work_dir(&dir);
        }
        pinned
    }
}

/// The longest time that a pin or a snapshot publish waits for the lock of
/// an image directory.
pub(super) const IMAGE_LOCK_WAIT: Duration = Duration::from_secs(30);

/// The time between two tries of a held lock.
const IMAGE_LOCK_POLL: Duration = Duration::from_millis(10);

/// Lock the directory of each file in `files` with `op`, a `flock`
/// operation. The locks go when the returned files close.
///
/// A pin takes shared locks. A publish takes an exclusive lock while it
/// renames files, as `cargo xtask sandbox publish-image` does. So a pin
/// never links the files of a publish in progress.
///
/// # Errors
///
/// Returns `WouldBlock` when a lock stays held for `wait`, or the error of
/// an open.
pub(super) fn lock_dirs(
    files: &[&Path],
    op: libc::c_int,
    wait: Duration,
) -> std::io::Result<Vec<std::fs::File>> {
    use std::os::fd::AsRawFd as _;
    let dirs: std::collections::BTreeSet<&Path> = files.iter().filter_map(|f| f.parent()).collect();
    let deadline = crate::sandbox::deadline_after(wait);
    let mut locks = Vec::with_capacity(dirs.len());
    for dir in dirs {
        let file = std::fs::File::open(dir)?;
        loop {
            // SAFETY: flock reads no memory, and the descriptor is open.
            if unsafe { libc::flock(file.as_raw_fd(), op | libc::LOCK_NB) } == 0 {
                break;
            }
            let err = std::io::Error::last_os_error();
            let busy = matches!(
                err.kind(),
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
            );
            if !busy || std::time::Instant::now() >= deadline {
                return Err(err);
            }
            std::thread::sleep(IMAGE_LOCK_POLL);
        }
        locks.push(file);
    }
    Ok(locks)
}
