//! Golden snapshots: the manifest, the snapshot of a booted microVM and
//! the publish of the file pair.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use super::image::{IMAGE_LOCK_WAIT, lock_dirs};
use super::running::RunningVm;
use super::{BootMethod, Confinement, FirecrackerLauncher, LaunchedVm, LauncherConfig};
use crate::sandbox::error::SandboxError;
use crate::sandbox::firecracker::api::ApiClient;
use crate::sandbox::firecracker::config::{new_vm_id, validate_vm_id};

/// The two snapshot files of a golden microVM.
///
/// A manifest next to the state file holds the boot arguments, the machine
/// and the image digests of the snapshot. Its name is the state file name and `.json`. A
/// launcher with other values refuses the snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotFiles {
    /// The VM state file.
    pub state: PathBuf,
    /// The guest memory file.
    pub memory: PathBuf,
}

/// What a golden snapshot keeps of its launcher. A restore cannot change
/// it: the guest agent keeps the port of its boot arguments.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct SnapshotMeta {
    pub(super) boot_args: String,
    pub(super) vcpu_count: u8,
    pub(super) mem_size_mib: u32,
    /// The SHA-256 digests of the image. The snapshot memory holds the
    /// booted kernel, and the guest reads the root file system.
    pub(super) kernel_sha256: String,
    pub(super) rootfs_sha256: String,
    /// The Firecracker version, the host kernel and the CPU model. A
    /// snapshot does not load on another one of them.
    pub(super) firecracker: String,
    pub(super) host_kernel: String,
    pub(super) cpu: String,
}

impl SnapshotMeta {
    /// The values of `config`, with the image files `kernel` and `rootfs`.
    ///
    /// # Errors
    ///
    /// Returns the error of a file that cannot be read.
    pub(super) fn of(
        config: &LauncherConfig,
        (kernel, rootfs): (&Path, &Path),
        firecracker: super::super::posture::Version,
    ) -> std::io::Result<Self> {
        let (major, minor, patch) = firecracker;
        Ok(Self {
            boot_args: super::super::config::boot_args(&config.image, config.guest_port),
            vcpu_count: config.machine.vcpu_count,
            mem_size_mib: config.machine.mem_size_mib,
            kernel_sha256: file_sha256(kernel)?,
            rootfs_sha256: file_sha256(rootfs)?,
            firecracker: format!("{major}.{minor}.{patch}"),
            host_kernel: host_kernel()?,
            cpu: cpu_model()?,
        })
    }

    /// The manifest file next to the snapshot state file `state`.
    pub(super) fn path(state: &Path) -> PathBuf {
        let mut name = state.file_name().unwrap_or_default().to_os_string();
        name.push(".json");
        state.with_file_name(name)
    }

    /// Check that the snapshot of `files` keeps the values of `config` and
    /// this host, and return its manifest. The Firecracker version is
    /// checked apart, at the first version probe.
    ///
    /// # Errors
    ///
    /// Returns [`SandboxError::Config`] when the manifest is missing, is not
    /// valid, or holds other values. Each run would otherwise fail.
    pub(super) fn check(
        config: &LauncherConfig,
        files: &SnapshotFiles,
    ) -> Result<Self, SandboxError> {
        let path = Self::path(&files.state);
        let found: Self = read_manifest(&path)
            .map_err(|e| e.to_string())
            .and_then(|bytes| serde_json::from_slice(&bytes).map_err(|e| e.to_string()))
            .map_err(|e| {
                SandboxError::Config(format!(
                    "cannot read the snapshot manifest {}: {e}; create the snapshot with \
                     create_golden_snapshot",
                    path.display()
                ))
            })?;
        let mut want = Self::of(
            config,
            (&config.image.kernel, &config.image.rootfs),
            (0, 0, 0),
        )
        .map_err(|e| {
            SandboxError::Config(format!("cannot read the guest image for its digest: {e}"))
        })?;
        want.firecracker.clone_from(&found.firecracker);
        if found != want {
            return Err(SandboxError::Config(format!(
                "the snapshot keeps {found:?}, but this launcher has {want:?}; a restored \
                 guest keeps the boot arguments, such as harvest.port, the machine and the \
                 image of its snapshot, and loads only on its host kernel and CPU model"
            )));
        }
        Ok(found)
    }

    /// Check that the snapshot was made with the Firecracker `version`.
    ///
    /// # Errors
    ///
    /// Returns [`SandboxError::Config`] for another version. Each load would
    /// fail, and a retry cannot help.
    pub(super) fn check_firecracker(
        &self,
        version: super::super::posture::Version,
    ) -> Result<(), SandboxError> {
        let (major, minor, patch) = version;
        let running = format!("{major}.{minor}.{patch}");
        if self.firecracker == running {
            return Ok(());
        }
        Err(SandboxError::Config(format!(
            "the snapshot was made with Firecracker {}, but this host runs Firecracker \
             {running}; create the snapshot again",
            self.firecracker
        )))
    }
}

impl FirecrackerLauncher {
    /// Boot a golden microVM and save a full snapshot of it in `out_dir`.
    ///
    /// The golden microVM boots through the API with the image, machine and
    /// jailer of this launcher. The host waits for a pong from the guest
    /// agent, then pauses the microVM and takes the snapshot. No code runs
    /// in it. Give the files to [`BootMethod::Snapshot`] in a launcher with
    /// the same image, machine and jailer.
    ///
    /// The files get mode `0640` and the jailer group, so each jailed VMM
    /// can read them. They hold the guest memory, so the golden microVM must
    /// hold no secret.
    ///
    /// Both files replace an old pair only after both copies are complete.
    /// A failed rename puts the old file back. A running launcher pinned its
    /// pair at its start, so the renames do not reach its launches. The
    /// renames hold an exclusive lock on `out_dir`, so a launcher that starts
    /// meanwhile waits for them. A host crash between the two renames can
    /// leave a mixed pair, so create the snapshot again after it.
    ///
    /// # Errors
    ///
    /// Returns [`SandboxError::Config`] without the jailer, with an API
    /// timeout or a boot timeout of zero, or with a jailer `fsize` limit
    /// below the guest memory. A pinned image file that changed in place is
    /// a config error too. Returns
    /// [`SandboxError::Unavailable`] when a step fails. The golden microVM is
    /// torn down on each path.
    pub async fn create_golden_snapshot(
        &self,
        out_dir: &Path,
        boot_timeout: Duration,
    ) -> Result<SnapshotFiles, SandboxError> {
        let Confinement::Jailer(jailer) = &self.config.confinement else {
            return Err(SandboxError::Config(
                "a golden snapshot needs the jailer, so each restore sees the same paths".into(),
            ));
        };
        // The golden microVM boots through the API, whatever the boot method
        // of this launcher is.
        if self.config.api_timeout.is_zero() {
            return Err(SandboxError::Config(
                "a golden snapshot boots through the API, so it needs an API timeout above zero"
                    .into(),
            ));
        }
        // A zero boot timeout has expired before the first connect.
        if boot_timeout.is_zero() {
            return Err(SandboxError::Config(
                "a golden snapshot needs a boot timeout above zero".into(),
            ));
        }
        // The memory file holds the whole guest memory, and the `fsize`
        // rlimit of the VMM bounds it. A retry cannot fix a small limit.
        let memory = u64::from(self.config.machine.mem_size_mib) << 20;
        if let Some(limit) = jailer.fsize_limit
            && limit < memory
        {
            return Err(SandboxError::Config(format!(
                "a golden snapshot writes {} MiB of guest memory, above the jailer fsize limit \
                 of {limit} bytes",
                self.config.machine.mem_size_mib
            )));
        }
        let vmm = self.check_versions().await?;
        let id = new_vm_id(&self.owner);
        validate_vm_id(&id)?;
        let prepared = self
            .prepare_jailed(jailer, &id, &BootMethod::Api, &vmm)
            .await?;
        let mut vm = RunningVm::spawn(id, prepared, Arc::clone(&self.tenancy))?;
        let result = self
            .snapshot_vm(&mut vm, out_dir, (boot_timeout, jailer.gid), vmm.version)
            .await;
        vm.teardown().await;
        result
    }

    /// Boot `vm`, wait for its guest agent, pause it, snapshot it, and copy
    /// the files to `out_dir`.
    async fn snapshot_vm(
        &self,
        vm: &mut RunningVm,
        out_dir: &Path,
        (boot_timeout, gid): (Duration, u32),
        firecracker: super::super::posture::Version,
    ) -> Result<SnapshotFiles, SandboxError> {
        let socket = vm.api_socket.clone().ok_or_else(|| {
            SandboxError::Unavailable("the golden microVM has no API socket".into())
        })?;
        self.boot_through_api(vm, &socket, &BootMethod::Api).await?;
        let deadline = crate::sandbox::deadline_after(boot_timeout);
        let vsock = vm.vsock.clone();
        let mut exited = || vm.exit_status();
        let mut stream = super::super::vsock::connect_guest(
            &vsock,
            self.config.guest_port,
            deadline,
            &mut exited,
        )
        .await?;
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        tokio::time::timeout(remaining, crate::sandbox::guest::ping(&mut stream))
            .await
            .map_err(|_| {
                SandboxError::Unavailable("the golden guest agent did not answer a ping".into())
            })??;
        drop(stream);
        let client = ApiClient::new(&socket).with_timeout(SNAPSHOT_TIMEOUT);
        client.pause().await?;
        client
            .create_snapshot(SNAPSHOT_STATE_FILE, SNAPSHOT_MEMORY_FILE)
            .await?;
        let root = vm.vm_dir.join("root");
        let files = SnapshotFiles {
            state: out_dir.join(SNAPSHOT_STATE_FILE),
            memory: out_dir.join(SNAPSHOT_MEMORY_FILE),
        };
        let mut copies = vec![
            (root.join(SNAPSHOT_STATE_FILE), files.state.clone()),
            (root.join(SNAPSHOT_MEMORY_FILE), files.memory.clone()),
        ];
        // The golden microVM booted the pinned image, so the digests come
        // from it.
        let (kernel, rootfs) = self.tenancy.pinned.as_ref().map_or_else(
            || {
                (
                    self.config.image.kernel.clone(),
                    self.config.image.rootfs.clone(),
                )
            },
            |pinned| (pinned.kernel.clone(), pinned.rootfs.clone()),
        );
        let config = self.config.clone();
        let meta_path = SnapshotMeta::path(&files.state);
        let out = out_dir.to_path_buf();
        let tenancy = Arc::clone(&self.tenancy);
        let copy_error =
            |e: std::io::Error| SandboxError::Unavailable(format!("cannot copy the snapshot: {e}"));
        tokio::task::spawn_blocking(move || {
            let meta =
                SnapshotMeta::of(&config, (&kernel, &rootfs), firecracker).map_err(copy_error)?;
            // The digests must come from the bytes that the golden microVM
            // booted. A changed file stays a config error.
            if let Some(pinned) = &tenancy.pinned {
                pinned.check()?;
            }
            let meta = serde_json::to_vec(&meta)
                .map_err(std::io::Error::other)
                .map_err(copy_error)?;
            std::fs::create_dir_all(&out).map_err(copy_error)?;
            // The manifest replaces the old one with the pair, as one set.
            let staged = staging_name(&meta_path);
            std::fs::write(&staged, &meta).map_err(copy_error)?;
            copies.push((staged.clone(), meta_path));
            let published = publish_snapshot(&copies, gid);
            let _ = std::fs::remove_file(&staged);
            published.map_err(copy_error)
        })
        .await
        .map_err(|e| SandboxError::Unavailable(format!("the snapshot copy failed: {e}")))??;
        Ok(files)
    }
}

/// The snapshot state file name in the chroot.
pub(super) const SNAPSHOT_STATE_FILE: &str = "snapshot.state";

/// The snapshot memory file name in the chroot.
pub(super) const SNAPSHOT_MEMORY_FILE: &str = "snapshot.mem";

/// The time limit of the pause and snapshot calls. A full snapshot writes
/// the whole guest memory.
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(120);

/// The most bytes of a snapshot manifest.
const MAX_MANIFEST_BYTES: u64 = 64 * 1024;

/// Read the snapshot manifest at `path`. A symbolic link or a file that is
/// not regular is refused, and the read stops at [`MAX_MANIFEST_BYTES`].
/// The open does not block, so a FIFO cannot stall the launcher start.
fn read_manifest(path: &Path) -> std::io::Result<Vec<u8>> {
    use std::io::Read as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::other("it is not a regular file"));
    }
    let mut bytes = Vec::new();
    file.take(MAX_MANIFEST_BYTES).read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// The release of the host kernel, which restores a snapshot.
pub(super) fn host_kernel() -> std::io::Result<String> {
    Ok(std::fs::read_to_string("/proc/sys/kernel/osrelease")?
        .trim()
        .to_owned())
}

/// The CPU model of this host: the model lines of its first CPU in
/// `/proc/cpuinfo`. A snapshot holds CPU state.
fn cpu_model() -> std::io::Result<String> {
    const KEYS: [&str; 9] = [
        "vendor_id",
        "cpu family",
        "model",
        "model name",
        "stepping",
        "CPU implementer",
        "CPU variant",
        "CPU part",
        "CPU revision",
    ];
    let info = std::fs::read_to_string("/proc/cpuinfo")?;
    let first = info.split("\n\n").next().unwrap_or_default();
    Ok(first
        .lines()
        .filter_map(|line| line.split_once(':'))
        .filter(|(key, _)| KEYS.contains(&key.trim()))
        .map(|(key, value)| format!("{}={}", key.trim(), value.trim()))
        .collect::<Vec<_>>()
        .join("; "))
}

/// The SHA-256 digest of the file at `path`, in hex.
fn file_sha256(path: &Path) -> std::io::Result<String> {
    use sha2::Digest as _;
    use std::io::Read as _;
    let mut file = std::fs::File::open(path)?;
    let mut hasher = sha2::Sha256::new();
    let mut chunk = vec![0u8; 64 * 1024];
    loop {
        let n = file.read(&mut chunk)?;
        if n == 0 {
            break;
        }
        hasher.update(&chunk[..n]);
    }
    let mut hex = String::with_capacity(64);
    for byte in hasher.finalize() {
        use std::fmt::Write as _;
        let _ = write!(hex, "{byte:02x}");
    }
    Ok(hex)
}

/// Copy each snapshot file to its target, and replace the old files only
/// when every copy is complete.
///
/// Each copy goes to a temporary name next to its target and is synced.
/// So a failed copy, such as on a full disk, keeps the old pair. A failed
/// rename puts back the old file that already moved, so it keeps the old
/// pair too.
pub(super) fn publish_snapshot(copies: &[(PathBuf, PathBuf)], gid: u32) -> std::io::Result<()> {
    let mut staged = Vec::new();
    let mut publish = || {
        for (from, to) in copies {
            let temp = staging_name(to);
            staged.push(temp.clone());
            copy_out(from, &temp, gid)?;
        }
        let moves: Vec<_> = staged
            .iter()
            .cloned()
            .zip(copies.iter().map(|(_, to)| to.clone()))
            .collect();
        // A pin links under a shared lock of the directory. So it cannot link
        // one old file and one new file.
        let targets: Vec<&Path> = copies.iter().map(|(_, to)| to.as_path()).collect();
        let _lock = lock_dirs(&targets, libc::LOCK_EX, IMAGE_LOCK_WAIT)?;
        replace_all(&moves)?;
        // Sync the directory, so the new names survive a crash.
        if let Some(dir) = copies.first().and_then(|(_, to)| to.parent()) {
            std::fs::File::open(dir)?.sync_all()?;
        }
        Ok(())
    };
    let result = publish();
    if result.is_err() {
        for temp in &staged {
            let _ = std::fs::remove_file(temp);
        }
    }
    result
}

/// Rename each staged file over its target.
///
/// Each old target first gets a hard link, so a failed rename can put back
/// the targets that already moved. The old set then stays whole. When a
/// target cannot be put back, each backup stays, and the error names them.
pub(super) fn replace_all(moves: &[(PathBuf, PathBuf)]) -> std::io::Result<()> {
    replace_all_with(moves, |from, to| std::fs::rename(from, to))
}

/// [`replace_all`] with `rename` for each rename, so a test can fail one.
pub(super) fn replace_all_with(
    moves: &[(PathBuf, PathBuf)],
    rename: impl Fn(&Path, &Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    let mut backups = Vec::new();
    // Set when the rollback fails. The backups then hold the old set.
    let mut keep_backups = false;
    let result = (|| {
        for (_, to) in moves {
            let backup = staging_name(to);
            match std::fs::hard_link(to, &backup) {
                Ok(()) => backups.push(Some(backup)),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => backups.push(None),
                Err(e) => return Err(e),
            }
        }
        for (done, (temp, to)) in moves.iter().enumerate() {
            if let Err(e) = rename(temp, to) {
                let mut failed = Vec::new();
                for ((_, to), backup) in moves[..done].iter().zip(&backups) {
                    let restored = backup
                        .as_ref()
                        .map_or_else(|| std::fs::remove_file(to), |backup| rename(backup, to));
                    if let Err(restore) = restored {
                        failed.push(format!("{}: {restore}", to.display()));
                    }
                }
                if failed.is_empty() {
                    return Err(e);
                }
                keep_backups = true;
                let kept: Vec<String> = backups
                    .iter()
                    .flatten()
                    .filter(|backup| backup.exists())
                    .map(|backup| backup.display().to_string())
                    .collect();
                return Err(std::io::Error::other(format!(
                    "{e}; the old files could not be put back ({}); they stay at {}",
                    failed.join(", "),
                    kept.join(", ")
                )));
            }
        }
        Ok(())
    })();
    if !keep_backups {
        for backup in backups.into_iter().flatten() {
            let _ = std::fs::remove_file(backup);
        }
    }
    result
}

/// A new hidden name next to `to`.
fn staging_name(to: &Path) -> PathBuf {
    let name = to.file_name().unwrap_or_default().to_string_lossy();
    to.with_file_name(format!(".{name}.{}", uuid::Uuid::new_v4().simple()))
}

/// Copy a file that a jailed VMM wrote to `to`, with mode `0640` and group
/// `gid`.
///
/// The VMM can write its jail, so the source must be a regular file and not
/// a symbolic link.
fn copy_out(from: &Path, to: &Path, gid: u32) -> std::io::Result<()> {
    use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
    let mut source = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(from)?;
    if !source.metadata()?.is_file() {
        return Err(std::io::Error::other(format!(
            "{} is not a regular file",
            from.display()
        )));
    }
    let mut target = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o640)
        .custom_flags(libc::O_NOFOLLOW)
        .open(to)?;
    std::io::copy(&mut source, &mut target)?;
    std::os::unix::fs::fchown(&target, None, Some(gid))?;
    target.set_permissions(std::fs::Permissions::from_mode(0o640))?;
    target.sync_all()
}
