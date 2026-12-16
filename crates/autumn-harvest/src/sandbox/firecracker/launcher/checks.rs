//! Checks of a launcher configuration, its paths and its host mounts.
//!
//! The launcher start runs these checks. So a setting that would fail each
//! launch fails the start instead.

use std::path::{Path, PathBuf};

use super::launch::{UNJAILED_API_SOCKET, config_file_args};
use super::snapshot::SnapshotMeta;
use super::{BootMethod, Confinement, LauncherConfig};
use crate::sandbox::error::SandboxError;
use crate::sandbox::firecracker::config::{
    MAX_SOCKET_PATH_BYTES, MachineSpec, OWNER_TAG_HEX, VM_ID_PREFIX, VM_ID_RANDOM_HEX, VSOCK_SOCKET,
};
use crate::sandbox::firecracker::jailer::JailerConfig;

/// The `statvfs` mount flags of the file system that holds `path`.
pub(super) fn mount_flags(path: &Path) -> Result<libc::c_ulong, SandboxError> {
    use std::os::unix::ffi::OsStrExt as _;
    let fail = |e: &dyn std::fmt::Display| {
        SandboxError::Config(format!("cannot read the mount of {}: {e}", path.display()))
    };
    let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).map_err(|e| fail(&e))?;
    let mut stat = std::mem::MaybeUninit::<libc::statvfs>::zeroed();
    // SAFETY: a NUL-terminated path and a buffer of the right size.
    if unsafe { libc::statvfs(c_path.as_ptr(), stat.as_mut_ptr()) } != 0 {
        return Err(fail(&std::io::Error::last_os_error()));
    }
    // SAFETY: statvfs filled the buffer.
    Ok(unsafe { stat.assume_init() }.f_flag)
}

/// Check the mount flags `flags` of the VM root `root`.
///
/// The VMM copies run from the root, so `noexec` stops each launch. The
/// jailer makes `dev/kvm` in each jail below the root, and Firecracker cannot
/// open a device node on a `nodev` mount.
///
/// # Errors
///
/// [`SandboxError::Config`] for a `noexec` root, or a `nodev` jailed root.
pub(super) fn check_mount_flags(
    root: &Path,
    flags: libc::c_ulong,
    jailed: bool,
) -> Result<(), SandboxError> {
    let problem = if flags & libc::ST_NOEXEC != 0 {
        "noexec, so the VMM copies there cannot run"
    } else if jailed && flags & libc::ST_NODEV != 0 {
        "nodev, so Firecracker cannot open /dev/kvm in a jail there"
    } else {
        return Ok(());
    };
    Err(SandboxError::Config(format!(
        "the VM root {} is on a mount with {problem}",
        root.display()
    )))
}

/// What a launcher reads of the worker process, so a test can set it.
#[derive(Debug, Clone, Copy)]
pub(super) struct Worker {
    /// The effective uid.
    pub(super) euid: u32,
    /// The hard rlimits that a jailer of the worker cannot pass.
    pub(super) hard: super::super::jailer::HardCeilings,
}

/// Check the jailer settings of a launcher with `machine`, for `worker` on a
/// host with the mount table `mounts`.
///
/// # Errors
///
/// Returns [`SandboxError::Config`] for a setting that would fail each launch.
pub(super) fn check_jailed(
    jailer: &JailerConfig,
    machine: MachineSpec,
    (worker, mounts): (Worker, &str),
    netns_check: fn(&Path) -> Result<(), SandboxError>,
) -> Result<(), SandboxError> {
    let euid = worker.euid;
    if jailer.uid == 0 || jailer.gid == 0 {
        return Err(SandboxError::Config(
            "the jailer must drop to a non-root uid and gid, or an escaped VMM keeps root".into(),
        ));
    }
    // The jailer would fail to drop to it at each launch.
    if jailer.uid == u32::MAX || jailer.gid == u32::MAX {
        return Err(SandboxError::Config(
            "the jail uid and gid cannot be u32::MAX, which is (uid_t)-1 and which \
                 setuid and setgid refuse"
                .into(),
        ));
    }
    // A non-root worker fails below with its own error. Its hard limits
    // would point the operator at the wrong remedy.
    let hard = if euid == 0 {
        worker.hard
    } else {
        super::super::jailer::HardCeilings::default()
    };
    super::super::jailer::check_limits(jailer, super::super::jailer::host_nr_open(), hard)?;
    super::super::jailer::check_cgroups(jailer, machine, mounts)?;
    // `RunningVm::spawn` clears the environment, so only the
    // arguments of the jailer count.
    super::super::jailer::check_jailer_exec(
        jailer,
        machine,
        &config_file_args(),
        crate::sandbox::exec::spawn_exec_capacity(),
    )?;
    if let Some(netns) = &jailer.netns {
        netns_check(netns)?;
    }
    // The jailer makes the chroot and the cgroup, then drops to the
    // jail uid. Each step needs root, so another uid fails each launch.
    if euid != 0 {
        return Err(SandboxError::Config(format!(
            "the jailer needs root, and this process runs as uid {euid}; run the worker \
                 as root or use Confinement::Unjailed"
        )));
    }
    Ok(())
}

/// The request type of `ioctl`: glibc and musl declare it apart.
#[cfg(target_env = "gnu")]
type Ioctl = libc::c_ulong;
/// The request type of `ioctl`: glibc and musl declare it apart.
#[cfg(not(target_env = "gnu"))]
type Ioctl = libc::c_int;

/// `NS_GET_NSTYPE`: `_IO(0xb7, 0x3)`. Only a namespace handle answers it.
const NS_GET_NSTYPE: Ioctl = 0xb703;

/// Check that `path` is a network namespace handle, such as a bind mount in
/// `/run/netns`. The jailer joins it with `setns`, so another file fails
/// each launch.
///
/// # Errors
///
/// Returns [`SandboxError::Config`] when `path` cannot be opened, or holds
/// another file or another namespace.
pub(super) fn check_netns(path: &Path) -> Result<(), SandboxError> {
    use std::os::fd::AsRawFd as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    let refuse =
        |why: &str| SandboxError::Config(format!("the network namespace {} {why}", path.display()));
    // A plain open of a FIFO waits for a writer.
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
        .map_err(|e| refuse(&format!("cannot be opened: {e}")))?;
    // SAFETY: NS_GET_NSTYPE takes no argument, and the descriptor is open.
    let kind = unsafe { libc::ioctl(file.as_raw_fd(), NS_GET_NSTYPE) };
    if kind == libc::CLONE_NEWNET {
        Ok(())
    } else {
        Err(refuse("is not a network namespace handle"))
    }
}

/// Check the paths of `config`: each is absolute and valid UTF-8, and each
/// binary, image and snapshot is a file. A snapshot boot needs the jailer.
pub(super) fn check_launcher_paths(config: &LauncherConfig) -> Result<(), SandboxError> {
    let mut required = vec![
        ("the Firecracker binary", &config.firecracker_bin),
        ("the guest kernel", &config.image.kernel),
        ("the guest root file system", &config.image.rootfs),
    ];
    if let BootMethod::Snapshot(files) = &config.boot {
        required.push(("the snapshot state", &files.state));
        required.push(("the snapshot memory", &files.memory));
        // A restore needs the same paths as the snapshot. Only a jail gives
        // each microVM the same relative paths.
        if !matches!(config.confinement, Confinement::Jailer(_)) {
            return Err(SandboxError::Config(
                "a snapshot boot needs the jailer, so each restore sees the same paths".into(),
            ));
        }
    }
    if let Confinement::Jailer(jailer) = &config.confinement {
        required.push(("the jailer binary", &jailer.jailer_bin));
    }
    let mut paths = required.clone();
    match &config.confinement {
        Confinement::Unjailed { work_root } => paths.push(("the work root", work_root)),
        Confinement::Jailer(jailer) => {
            paths.push(("the jail base", &jailer.chroot_base));
            paths.push(("the cgroup root", &jailer.cgroup_root));
            if let Some(netns) = &jailer.netns {
                paths.push(("the network namespace", netns));
            }
        }
    }
    // Firecracker runs in the VM directory, so a relative path would
    // name another file there.
    if let Some((what, path)) = paths.iter().find(|(_, path)| !path.is_absolute()) {
        return Err(SandboxError::Config(format!(
            "{what} {} must be an absolute path",
            path.display()
        )));
    }
    // Firecracker and the jailer take paths as JSON strings and as
    // arguments. A lossy conversion would name another file.
    if let Some((what, path)) = paths.iter().find(|(_, path)| path.to_str().is_none()) {
        return Err(SandboxError::Config(format!(
            "{what} {} must be valid UTF-8",
            path.display()
        )));
    }
    for (what, path) in &required {
        if !path.is_file() {
            return Err(SandboxError::Config(format!(
                "{what} {} is not a file",
                path.display()
            )));
        }
    }
    Ok(())
}

/// Check that no other user can change a path that a jailed launch trusts.
///
/// The launcher runs the Firecracker and jailer binaries as root, before the
/// jailer drops to the jail uid. A user who can change one runs code as root.
///
/// The root jailer builds each jail under `vm_root`, and it joins the network
/// namespace. A user who can move either path can move a jail, or give an
/// escaped VMM a network. A user who can add to `vm_root` can name a live VM
/// of another launcher, which the sweep then kills.
///
/// The jail holds hard links to the kernel, the root file system and the
/// snapshot files. A file that the jail uid owns, or that its group or
/// others can write, lets one escaped VMM change the next microVM.
pub(super) fn check_trusted_files(
    config: &LauncherConfig,
    jailer: &JailerConfig,
    vm_root: &Path,
) -> Result<(), SandboxError> {
    use std::os::unix::fs::MetadataExt as _;
    // SAFETY: geteuid has no preconditions.
    let euid = unsafe { libc::geteuid() };
    let inspect = |what: &Path| {
        std::fs::symlink_metadata(what)
            .map_err(|e| SandboxError::Config(format!("cannot inspect {}: {e}", what.display())))
    };
    let mut trusted = vec![
        config.firecracker_bin.as_path(),
        jailer.jailer_bin.as_path(),
        vm_root,
    ];
    trusted.extend(jailer.netns.as_deref());
    for path in trusted {
        check_trusted_ancestors(path, euid, inspect)?;
    }
    // The sweep reads each entry of the VM root as a VM, and the cgroup of a
    // dead owner's VM dies. A sticky directory still takes new entries from
    // each user. So only the owner may write the VM root itself.
    if inspect(vm_root)?.mode() & 0o022 != 0 {
        return Err(SandboxError::Config(format!(
            "the VM root {} must not be writable by group or others, because the sweep \
             trusts its entries",
            vm_root.display()
        )));
    }
    let jail_uid = jailer.uid;
    let mut shared = vec![&config.image.kernel, &config.image.rootfs];
    if let BootMethod::Snapshot(files) = &config.boot {
        shared.push(&files.state);
        shared.push(&files.memory);
        // The manifest binds the pair to its image, so no other user may
        // change it. A missing one fails at the pin, with its own message.
        let manifest = SnapshotMeta::path(&files.state);
        if inspect(&manifest).is_ok() {
            check_trusted_ancestors(&manifest, euid, inspect)?;
        }
    }
    // A launch hard-links each image into its jail. A copy across file
    // systems would take time that no launch budget bounds.
    let jail_dev = inspect(vm_root)?.dev();
    for path in shared {
        check_trusted_ancestors(path, euid, inspect)?;
        let meta = inspect(path)?;
        if meta.dev() != jail_dev {
            return Err(SandboxError::Config(format!(
                "{} must be on the file system of the jail root {}, so a launch can hard-link it",
                path.display(),
                vm_root.display()
            )));
        }
        if meta.uid() == jail_uid || meta.mode() & 0o022 != 0 {
            return Err(SandboxError::Config(format!(
                "{} must not belong to the jail uid {jail_uid}, and only its owner may write it",
                path.display()
            )));
        }
        // The VMM opens the file after the jailer drops to the jail uid and
        // gid, and the jail uid never owns it.
        let readable =
            meta.mode() & 0o004 != 0 || (meta.gid() == jailer.gid && meta.mode() & 0o040 != 0);
        if !readable {
            return Err(SandboxError::Config(format!(
                "the jail uid {jail_uid} and gid {} cannot read {}",
                jailer.gid,
                path.display()
            )));
        }
    }
    Ok(())
}

/// Check the path of a trusted file and each of its parent directories.
///
/// A user who can write a parent can replace the file between the check and
/// its use. So the path must hold no symbolic link, and each part must
/// belong to root or to this process. A directory that others can write
/// must be sticky, such as /tmp, so each entry stays with its owner.
fn check_trusted_ancestors(
    path: &Path,
    euid: u32,
    inspect: impl Fn(&Path) -> Result<std::fs::Metadata, SandboxError>,
) -> Result<(), SandboxError> {
    use std::os::unix::fs::MetadataExt as _;
    let absolute = std::path::absolute(path)
        .map_err(|e| SandboxError::Config(format!("bad path {}: {e}", path.display())))?;
    let canonical = std::fs::canonicalize(&absolute)
        .map_err(|e| SandboxError::Config(format!("cannot resolve {}: {e}", path.display())))?;
    if canonical != absolute {
        return Err(SandboxError::Config(format!(
            "{} must not pass through a symbolic link",
            path.display()
        )));
    }
    for part in canonical.ancestors() {
        let meta = inspect(part)?;
        let others_write = meta.mode() & 0o022 != 0;
        let sticky_dir = meta.is_dir() && meta.mode() & 0o1000 != 0;
        if (meta.uid() != 0 && meta.uid() != euid) || (others_write && !sticky_dir) {
            return Err(SandboxError::Config(format!(
                "{} must belong to root or to this process, and others must not write it",
                part.display()
            )));
        }
    }
    Ok(())
}

/// Check that the longest socket path of a VM fits a Unix socket address.
///
/// The host connects to the vsock socket and to the API socket by their
/// full paths, so a long base directory breaks each connect.
pub(super) fn check_socket_paths(
    vm_root: &Path,
    confinement: &Confinement,
) -> Result<(), SandboxError> {
    let id_len = VM_ID_PREFIX.len() + OWNER_TAG_HEX + 1 + VM_ID_RANDOM_HEX;
    let longest_suffix = match confinement {
        Confinement::Jailer(_) => format!("/root/{}", super::super::api::JAILED_API_SOCKET).len(),
        Confinement::Unjailed { .. } => format!("/{UNJAILED_API_SOCKET}").len(),
    }
    .max(format!("/root/{VSOCK_SOCKET}").len());
    let longest = vm_root.as_os_str().len() + 1 + id_len + longest_suffix;
    if longest > MAX_SOCKET_PATH_BYTES {
        return Err(SandboxError::Config(format!(
            "a VM socket path under {} takes {longest} bytes, over the {MAX_SOCKET_PATH_BYTES}-byte \
             limit of a Unix socket address; use a shorter chroot base or work root",
            vm_root.display()
        )));
    }
    Ok(())
}

pub(super) fn vm_root_of(confinement: &Confinement, exec_name: &str) -> PathBuf {
    match confinement {
        Confinement::Jailer(jailer) => jailer.chroot_base.join(exec_name),
        Confinement::Unjailed { work_root } => work_root.clone(),
    }
}
