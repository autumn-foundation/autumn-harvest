//! The host check, and the version check of the VMM binaries.
//!
//! A launch runs copies of the binaries that the version check passed.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::launch::JailGuard;
use super::tenancy::Tenancy;
use super::{Confinement, FirecrackerLauncher};
use crate::sandbox::error::SandboxError;
use crate::sandbox::firecracker::config::{MachineSpec, VMM_COPIES_SUFFIX, new_vm_id};
use crate::sandbox::firecracker::jailer::JailerConfig;
use crate::sandbox::firecracker::posture::{PostureFinding, PosturePolicy};

impl FirecrackerLauncher {
    /// Check the Firecracker version and the host posture under `/`.
    ///
    /// # Errors
    ///
    /// Returns [`SandboxError::Config`] for a version with a known escape,
    /// or for a critical finding under [`PosturePolicy::Enforce`].
    pub async fn verify_host(
        &self,
        policy: PosturePolicy,
    ) -> Result<Vec<PostureFinding>, SandboxError> {
        self.verify_host_at(Path::new("/"), policy).await
    }

    /// Check the Firecracker version and the host posture under `root`.
    ///
    /// # Errors
    ///
    /// The same as [`Self::verify_host`].
    pub async fn verify_host_at(
        &self,
        root: &Path,
        policy: PosturePolicy,
    ) -> Result<Vec<PostureFinding>, SandboxError> {
        self.check_versions().await?;
        let cgroup_mount = match &self.config.confinement {
            Confinement::Jailer(jailer) => jailer.cgroup_root.clone(),
            Confinement::Unjailed { .. } => {
                PathBuf::from(super::super::jailer::DEFAULT_CGROUP_ROOT)
            }
        };
        let mut findings = super::super::posture::inspect_host(root, &cgroup_mount);
        match &self.config.confinement {
            Confinement::Jailer(jailer) => {
                findings.extend(super::super::posture::inspect_jail_base(
                    &jailer.chroot_base,
                ));
                if jailer.netns.is_none() {
                    findings.push(super::super::posture::PostureFinding {
                        check: "netns".into(),
                        detail: "the jailer keeps Firecracker in the worker network namespace, \
                                 so an escaped VMM has the host network; set JailerConfig::netns \
                                 to an empty namespace"
                            .into(),
                        severity: super::super::posture::Severity::Critical,
                    });
                }
            }
            Confinement::Unjailed { .. } => findings.push(super::super::posture::PostureFinding {
                check: "jailer".into(),
                detail: "Firecracker runs without the jailer: no chroot, no cgroup, no uid change"
                    .into(),
                severity: super::super::posture::Severity::Critical,
            }),
        }
        super::super::posture::enforce(&findings, policy)?;
        for finding in &findings {
            tracing::warn!(
                check = %finding.check,
                detail = %finding.detail,
                severity = ?finding.severity,
                "sandbox host posture finding"
            );
        }
        Ok(findings)
    }

    /// Check the Firecracker and jailer versions, and copy the binaries that
    /// pass. A failed check runs again on the next call.
    ///
    /// A deploy can replace a binary while the worker runs. So a launch runs
    /// the copies, not the configured paths, and a check holds only for the
    /// files that it copied.
    pub(super) async fn check_versions(&self) -> Result<Arc<CheckedVmm>, SandboxError> {
        use super::super::posture::{VmmBinary, probe_version};
        let mut sources = vec![("firecracker", self.config.firecracker_bin.clone())];
        if let Confinement::Jailer(jailer) = &self.config.confinement {
            sources.push(("jailer", jailer.jailer_bin.clone()));
        }
        let ids = sources
            .iter()
            .map(|(_, path)| file_id(path))
            .collect::<Result<Vec<_>, _>>()?;
        for ((_, path), id) in sources.iter().zip(&ids) {
            check_vmm_size(path, id.size)?;
        }
        let mut checked = self.versions_checked.lock().await;
        if let Some(vmm) = checked.as_ref()
            && vmm.sources == ids
        {
            return Ok(Arc::clone(vmm));
        }
        let dir = self
            .vm_root()
            .join(format!("{}{VMM_COPIES_SUFFIX}", new_vm_id(&self.owner)));
        // A dropped check removes the copies. A copy task that still runs
        // then removes them again when it ends.
        let guard = JailGuard::new(dir.clone(), Arc::clone(&self.tenancy));
        let abandoned = guard.abandoned();
        let task_dir = dir.clone();
        let task_ids = ids.clone();
        let task_tenancy = Arc::clone(&self.tenancy);
        let copies = tokio::task::spawn_blocking(move || {
            let copies = copy_binaries(&task_dir, &sources, &task_ids);
            if abandoned.load(std::sync::atomic::Ordering::SeqCst) {
                let _ = crate::sandbox::exec::remove_work_dir(&task_dir);
                task_tenancy.keep_dir_if_left(&task_dir);
            }
            copies
        })
        .await
        .map_err(|e| SandboxError::Unavailable(format!("the binary copy failed: {e}")))??;
        guard.disarm();
        // The copies go with this value, so a failed check leaves nothing.
        let mut copies = copies.into_iter();
        let mut vmm = CheckedVmm {
            dir,
            firecracker: copies.next().unwrap_or_default(),
            jailer: copies.next(),
            version: (0, 0, 0),
            sources: ids,
            tenancy: Arc::clone(&self.tenancy),
        };
        vmm.version = probe_version(&vmm.firecracker, VmmBinary::Firecracker).await?;
        if let Some(jailer) = &vmm.jailer {
            probe_version(jailer, VmmBinary::Jailer).await?;
        }
        let meta = self.tenancy.pinned.as_ref().and_then(|p| p.meta.as_ref());
        if let Some(meta) = meta {
            meta.check_firecracker(vmm.version)?;
        }
        let vmm = Arc::new(vmm);
        *checked = Some(Arc::clone(&vmm));
        drop(checked);
        Ok(vmm)
    }
}

/// Copies of the VMM binaries that a version check passed.
///
/// Each launch runs these copies. A deploy can replace a configured binary
/// at any time, but it cannot change a copy. So a launch runs the bytes that
/// the check ran. The directory goes with the last user of the copies.
#[derive(Debug)]
pub(super) struct CheckedVmm {
    /// The directory of the copies: `hsbx-<owner>-<random>-vmm` in the VM
    /// root. A sweep removes it as a VM directory of a dead owner.
    pub(super) dir: PathBuf,
    /// The Firecracker copy. It keeps the file name, because the jailer
    /// names the chroot after it.
    pub(super) firecracker: PathBuf,
    /// The jailer copy of a jailed launcher.
    pub(super) jailer: Option<PathBuf>,
    /// The Firecracker version.
    pub(super) version: super::super::posture::Version,
    /// The identity of each configured binary at its copy.
    pub(super) sources: Vec<FileId>,
    /// The tenancy that tries the directory again when its removal fails.
    pub(super) tenancy: Arc<Tenancy>,
}

impl CheckedVmm {
    /// The command that starts the jailer copy for `id`, with the Firecracker
    /// copy as its exec file.
    pub(super) fn jailer_command(
        &self,
        jailer: &JailerConfig,
        id: &str,
        machine: MachineSpec,
        firecracker_args: &[String],
    ) -> Result<tokio::process::Command, SandboxError> {
        let bin = self
            .jailer
            .as_ref()
            .ok_or_else(|| SandboxError::Config("the version check copied no jailer".into()))?;
        let mut command = tokio::process::Command::new(bin);
        command.args(super::super::jailer::jailer_args(
            jailer,
            &self.firecracker,
            id,
            machine,
            firecracker_args,
        ));
        Ok(command)
    }
}

impl Drop for CheckedVmm {
    fn drop(&mut self) {
        let _ = crate::sandbox::exec::remove_work_dir(&self.dir);
        self.tenancy.keep_dir_if_left(&self.dir);
    }
}

/// The largest Firecracker or jailer binary that the launcher copies. A
/// release binary is a few MiB, and a debug build stays far below this.
pub const MAX_VMM_BINARY_BYTES: u64 = 256 << 20;

/// Refuse the VMM binary at `path` when its `size` is above
/// [`MAX_VMM_BINARY_BYTES`].
///
/// # Errors
///
/// Returns [`SandboxError::Config`]. The path names another file, and each
/// version check would copy all of it.
pub(super) fn check_vmm_size(path: &Path, size: u64) -> Result<(), SandboxError> {
    if size > MAX_VMM_BINARY_BYTES {
        return Err(SandboxError::Config(format!(
            "{} is {size} bytes, above the {MAX_VMM_BINARY_BYTES} bytes of a VMM binary; the \
             path names another file, and each version check would copy all of it",
            path.display()
        )));
    }
    Ok(())
}

/// Copy each `(name, path)` of `sources` to `<dir>/<name>/<file name>`, with
/// mode `0555`. Each source must still be its entry of `ids`, before and
/// after its copy. Otherwise a deploy changed it during the check.
///
/// The jailer copies the Firecracker binary into the chroot with its mode,
/// and runs it as the jail uid. So each user may run a copy. The directory
/// has mode `0700`, so only the worker reaches the copies.
///
/// # Errors
///
/// Returns [`SandboxError::Unavailable`] when a copy fails or a source
/// changes. The next check tries again.
pub(super) fn copy_binaries(
    dir: &Path,
    sources: &[(&str, PathBuf)],
    ids: &[FileId],
) -> Result<Vec<PathBuf>, SandboxError> {
    use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _, PermissionsExt as _};
    let fail = |what: &Path, e: &dyn std::fmt::Display| {
        SandboxError::Unavailable(format!("cannot copy {}: {e}", what.display()))
    };
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(dir)
        .map_err(|e| fail(dir, &e))?;
    let mut copies = Vec::with_capacity(sources.len());
    for ((name, from), id) in sources.iter().zip(ids) {
        let file_name = from
            .file_name()
            .ok_or_else(|| fail(from, &"the path has no file name"))?;
        let to = dir.join(name).join(file_name);
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(dir.join(name))
            .map_err(|e| fail(from, &e))?;
        // A plain open of a FIFO waits for a writer. So the open does not
        // block, and a file that is not regular is refused.
        let mut source = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(from)
            .map_err(|e| fail(from, &e))?;
        if !source.metadata().is_ok_and(|meta| meta.is_file()) {
            return Err(fail(from, &"the path is not a regular file"));
        }
        let changed =
            |source: &std::fs::File| !source.metadata().is_ok_and(|meta| FileId::of(&meta) == *id);
        if changed(&source) {
            return Err(fail(from, &"a deploy changed the file during the check"));
        }
        let mut copy = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o555)
            .open(&to)
            .map_err(|e| fail(from, &e))?;
        // A file that grows during the copy stops one byte past the bound.
        let bytes = std::io::copy(
            &mut std::io::Read::take(&mut source, MAX_VMM_BINARY_BYTES + 1),
            &mut copy,
        )
        .map_err(|e| fail(from, &e))?;
        if bytes > MAX_VMM_BINARY_BYTES {
            return Err(fail(from, &"the file grew past the size of a VMM binary"));
        }
        // The umask can narrow the mode of the open, so it is set again.
        copy.set_permissions(std::fs::Permissions::from_mode(0o555))
            .map_err(|e| fail(from, &e))?;
        drop(copy);
        if changed(&source) {
            return Err(fail(from, &"a deploy changed the file during the check"));
        }
        copies.push(to);
    }
    Ok(copies)
}

/// What identifies the file at a path. A replaced or rewritten file has
/// another inode, size or change time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FileId {
    dev: u64,
    ino: u64,
    size: u64,
    mtime: (i64, i64),
    ctime: (i64, i64),
}

impl FileId {
    fn of(meta: &std::fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt as _;
        Self {
            dev: meta.dev(),
            ino: meta.ino(),
            size: meta.size(),
            mtime: (meta.mtime(), meta.mtime_nsec()),
            ctime: (meta.ctime(), meta.ctime_nsec()),
        }
    }
}

pub(super) fn file_id(path: &Path) -> Result<FileId, SandboxError> {
    let meta = std::fs::metadata(path)
        .map_err(|e| SandboxError::Config(format!("cannot inspect {}: {e}", path.display())))?;
    Ok(FileId::of(&meta))
}
