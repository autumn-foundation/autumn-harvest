//! The owner lease of a launcher, and what the launcher shares with each
//! of its microVMs.

use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use super::image::PinnedImage;
use crate::sandbox::error::SandboxError;
use crate::sandbox::firecracker::config::VM_ID_PREFIX;

/// What a launcher shares with each of its microVMs: its lease, and the
/// cgroups and VM directories that a teardown could not remove.
///
/// A process of the microVM can still be alive in such a cgroup.
/// [`FirecrackerLauncher::sweep_stale`] skips the cgroups of a live owner.
/// So the launcher kills and removes them again before each launch and in
/// each sweep.
///
/// A detached teardown can outlive the launcher. So the lease goes only
/// when the launcher and each of its microVMs are gone. The file stays
/// while a cgroup is left. A later sweep then sees a dead owner and removes
/// the cgroup.
#[derive(Debug)]
pub(super) struct Tenancy {
    pub(super) lease: InstanceLease,
    leftovers: Mutex<Vec<PathBuf>>,
    /// The VM, jail and copy directories that a removal could not remove.
    /// The sweep skips the directories of a live owner, so only the launcher
    /// tries them again.
    dirs: Mutex<Vec<PathBuf>>,
    /// The image that a jailed launcher pinned at its start.
    pub(super) pinned: Option<PinnedImage>,
}

impl Tenancy {
    pub(super) const fn new(lease: InstanceLease, pinned: Option<PinnedImage>) -> Self {
        Self {
            lease,
            leftovers: Mutex::new(Vec::new()),
            dirs: Mutex::new(Vec::new()),
            pinned,
        }
    }

    /// Keep `cgroup` when it is still there.
    pub(super) fn keep_if_left(&self, cgroup: &Path) {
        if crate::sandbox::cgroup::is_gone(cgroup) {
            return;
        }
        tracing::warn!(
            cgroup = %cgroup.display(),
            "a sandbox VM cgroup outlived its teardown; the launcher tries it again"
        );
        self.leftovers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(cgroup.to_path_buf());
    }

    /// Keep the directory `dir` of this launcher when it is still there.
    pub(super) fn keep_dir_if_left(&self, dir: &Path) {
        if matches!(dir.try_exists(), Ok(false)) {
            return;
        }
        tracing::warn!(
            dir = %dir.display(),
            "could not remove a sandbox directory; the launcher tries it again"
        );
        self.dirs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(dir.to_path_buf());
    }

    /// Kill and remove each kept cgroup again, and remove each kept VM
    /// directory again. Keep each one that is still there.
    pub(super) fn retry(&self) {
        self.dirs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|dir| {
                let _ = crate::sandbox::exec::remove_work_dir(dir);
                !matches!(dir.try_exists(), Ok(false))
            });
        self.leftovers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|cgroup| {
                crate::sandbox::cgroup::kill_and_remove(cgroup, Duration::ZERO);
                !crate::sandbox::cgroup::is_gone(cgroup)
            });
    }

    pub(super) fn is_empty(&self) -> bool {
        self.leftovers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }
}

impl Drop for Tenancy {
    fn drop(&mut self) {
        // A sweep kills a cgroup only for an owner with a lease under its VM
        // root. So the lease file stays while a cgroup of this owner is left.
        self.retry();
        if !self.is_empty() {
            self.lease.keep_file();
        }
        // No launch can start now, and each microVM has its own links.
        if let Some(pinned) = &self.pinned {
            let _ = crate::sandbox::exec::remove_work_dir(&pinned.dir);
        }
    }
}

/// A locked file that marks a live owner of VM directories.
#[derive(Debug)]
pub struct InstanceLease {
    path: PathBuf,
    file: std::fs::File,
    /// Leave the file after the drop.
    keep_file: bool,
}

impl InstanceLease {
    /// Create and lock the lease of `owner` in `dir`.
    ///
    /// # Errors
    ///
    /// Returns [`SandboxError::Config`] when the file cannot be created or
    /// locked.
    pub fn acquire(dir: &Path, owner: &str) -> Result<Self, SandboxError> {
        use std::os::unix::fs::OpenOptionsExt as _;
        let path = dir.join(format!("{VM_ID_PREFIX}{owner}{LEASE_SUFFIX}"));
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW)
            .open(&path)
            .map_err(|e| {
                SandboxError::Config(format!("cannot create the lease {}: {e}", path.display()))
            })?;
        if !try_lock(&file) {
            return Err(SandboxError::Config(format!(
                "the lease {} is held by another launcher",
                path.display()
            )));
        }
        Ok(Self {
            path,
            file,
            keep_file: false,
        })
    }

    /// The lease file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Leave the file after the drop. A later sweep then sees a dead owner
    /// and removes what the owner left.
    const fn keep_file(&mut self) {
        self.keep_file = true;
    }
}

impl Drop for InstanceLease {
    fn drop(&mut self) {
        // Remove the file while the lock is held. Closing the file then
        // releases the lock.
        if !self.keep_file {
            let _ = std::fs::remove_file(&self.path);
        }
        let _ = &self.file;
    }
}

/// The suffix of a lease file.
pub(super) const LEASE_SUFFIX: &str = ".lease";

/// Take an exclusive `flock` on `file` without waiting.
pub(super) fn try_lock(file: &std::fs::File) -> bool {
    use std::os::fd::AsRawFd as _;
    // SAFETY: flock on a descriptor that `file` owns.
    unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) == 0 }
}
