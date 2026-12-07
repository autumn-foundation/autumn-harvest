//! Start and stop Firecracker microVMs.
//!
//! [`VmLauncher`] starts one microVM. [`LaunchedVm`] is a running microVM
//! that serves one run and then goes away. [`FirecrackerLauncher`] is the
//! real launcher: it runs Firecracker behind the jailer, or without a jail
//! for development.
//!
//! Teardown kills the process group, kills the cgroup with `cgroup.kill`, and
//! removes the VM directory, in that order. Without `cgroup.kill`, teardown
//! freezes the cgroup and kills each process in it. The host never reads a
//! pid from the jail, because the jailed VMM can write there.
//!
//! Each launcher holds an owner lease: a locked file next to its VM
//! directories. [`FirecrackerLauncher::sweep_stale`] removes the VMs of each
//! owner whose lease is not locked, so a crashed worker leaves no VM behind
//! after the next start.
//!
//! A jailed launcher pins its image at its start. It hard-links the kernel,
//! the root file system and the snapshot pair into a directory of its own,
//! and each launch links from there. So a new image that lands one file at
//! a time never gives a launch a mixed pair. It takes effect at the next
//! launcher start. The pin holds a shared lock on each image directory, and
//! a publish holds an exclusive one. So a pin never sees half a publish.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use self::tenancy::Tenancy;
use self::verify::CheckedVmm;
use crate::sandbox::error::SandboxError;
use crate::sandbox::firecracker::config::{GuestImage, MachineSpec};
use crate::sandbox::firecracker::jailer::JailerConfig;
use crate::sandbox::runtime::BoxFuture;

mod checks;
mod create;
mod image;
mod launch;
mod running;
mod snapshot;
mod sweep;
mod tenancy;
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests;
mod verify;

pub use running::kill_cgroup;
pub use snapshot::SnapshotFiles;
pub use tenancy::InstanceLease;
pub use verify::MAX_VMM_BINARY_BYTES;

/// The time that teardown waits for the VMM process to exit.
pub const KILL_WAIT: Duration = Duration::from_secs(5);

/// The time that teardown waits for a killed cgroup to empty.
pub const CGROUP_EMPTY_WAIT: Duration = Duration::from_secs(2);

/// The time that a launch can take to lay out its VM directory and start
/// the VMM. A launch hard-links each image into its jail and copies none,
/// so the image size does not count.
pub const LAUNCH_SETUP_ALLOWANCE: Duration = Duration::from_secs(10);

/// The bytes of VMM stderr that a launcher keeps for error reports.
pub const STDERR_TAIL_BYTES: usize = 2048;

/// A running microVM that serves one run.
pub trait LaunchedVm: Send {
    /// The VM id.
    fn id(&self) -> &str;

    /// The host path of the vsock socket.
    fn vsock_path(&self) -> &Path;

    /// Why the VMM stopped, when it has stopped.
    fn exit_status(&mut self) -> Option<String>;

    /// Kill the microVM and remove all that it left on the host.
    fn shutdown(self: Box<Self>) -> BoxFuture<'static, ()>;
}

/// Something that starts microVMs.
pub trait VmLauncher: Send + Sync + 'static {
    /// Start one microVM. The guest agent may still be booting when this
    /// returns.
    fn launch(&self) -> BoxFuture<'_, Result<Box<dyn LaunchedVm>, SandboxError>>;

    /// The name of the guest image, for outcomes.
    fn image_name(&self) -> Option<String> {
        None
    }

    /// The vsock port of the guest agent, when the launcher sets it. The
    /// backend then uses it in place of its own setting.
    fn guest_port(&self) -> Option<u32> {
        None
    }

    /// The longest time that [`Self::launch`] can take. The backend adds it
    /// to its overhead. Zero by default.
    fn launch_budget(&self) -> Duration {
        Duration::ZERO
    }

    /// The most memory that one run can use, in bytes. `None` by default.
    fn memory_capacity(&self) -> Option<u64> {
        None
    }

    /// The bytes of the guest work directory. `None` by default.
    fn work_capacity(&self) -> Option<u64> {
        None
    }

    /// Check that the image of the launches is still the one they booted.
    /// The backend calls it after each run, so an outcome never comes from
    /// changed bytes. `Ok` by default.
    ///
    /// # Errors
    ///
    /// Returns [`SandboxError::Config`] when an image file changed.
    fn check_image(&self) -> Result<(), SandboxError> {
        Ok(())
    }
}

/// How a launcher boots each microVM.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BootMethod {
    /// Boot from `--config-file` with no API socket. This is the default.
    ConfigFile,
    /// Configure and start through the API socket.
    Api,
    /// Load a golden snapshot through the API socket, and resume it.
    Snapshot(SnapshotFiles),
}

/// Where a launcher runs Firecracker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Confinement {
    /// Behind the jailer. Needs root. Use it in production.
    Jailer(JailerConfig),
    /// As a plain child process in `work_root`. For development only.
    ///
    /// Teardown kills the process group of the VMM. A helper that leaves the
    /// group, for example with `setsid`, outlives it. Only the jailer cgroup
    /// holds every process.
    Unjailed {
        /// The directory that holds one directory per VM.
        work_root: PathBuf,
    },
}

/// The configuration of a [`FirecrackerLauncher`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LauncherConfig {
    /// The Firecracker binary.
    pub firecracker_bin: PathBuf,
    /// The kernel and root file system.
    pub image: GuestImage,
    /// The size of each microVM.
    pub machine: MachineSpec,
    /// How to boot.
    pub boot: BootMethod,
    /// Where to run.
    pub confinement: Confinement,
    /// The vsock port of the guest agent. It must not be `u32::MAX`, the
    /// wildcard port.
    pub guest_port: u32,
    /// The time limit of the whole API boot: the wait for the socket and
    /// each call.
    pub api_timeout: Duration,
}

/// The real launcher.
#[derive(Debug)]
pub struct FirecrackerLauncher {
    config: LauncherConfig,
    exec_name: String,
    owner: String,
    /// The copies of the VMM binaries that the last version check passed.
    /// A binary replaced since then is checked again.
    versions_checked: tokio::sync::Mutex<Option<Arc<CheckedVmm>>>,
    /// The lease and the leftover cgroups, shared with each microVM.
    tenancy: Arc<Tenancy>,
}
