//! The launcher start: the checks of the configuration, the owner lease
//! and the image pin.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::checks::{
    Worker, check_jailed, check_launcher_paths, check_mount_flags, check_netns, check_socket_paths,
    check_trusted_files, mount_flags, vm_root_of,
};
use super::image::PinnedImage;
use super::launch::JAIL_ROOT_NAMES;
use super::tenancy::{InstanceLease, Tenancy};
use super::verify::check_vmm_size;
use super::{BootMethod, Confinement, FirecrackerLauncher, LauncherConfig};
use crate::sandbox::error::SandboxError;
use crate::sandbox::firecracker::config::{GUEST_MEMORY_RESERVE_MIB, OWNER_TAG_HEX};

/// The most vCPUs that Firecracker gives one microVM.
const MAX_VCPUS: u8 = 32;

impl FirecrackerLauncher {
    /// A launcher for `config`, with a new owner tag and its lease.
    ///
    /// # Errors
    ///
    /// Returns [`SandboxError::Config`] in these cases:
    ///
    /// - the machine has no memory, or a vCPU count outside 1 to 32;
    /// - an API or snapshot boot has an API timeout of zero;
    /// - an extra boot argument would replace a launcher argument, or the boot
    ///   line is longer than `config::MAX_BOOT_ARGS_BYTES`;
    /// - an extra cgroup key is not a plain controller file name of at most
    ///   `NAME_MAX` bytes;
    /// - a path is missing;
    /// - a snapshot boot has no jailer;
    /// - the jail uid or gid is 0, or this process is not root with a jail;
    /// - the file name of a jailed Firecracker binary is a name in the jail
    ///   root;
    /// - the jail cannot read an image;
    /// - `JailerConfig::cgroup_root` is not the cgroup v2 mount of the jailer;
    /// - another user can change a binary, an image, the jail root or the
    ///   network namespace of a jailed launch;
    /// - the lease cannot be taken.
    pub fn new(config: LauncherConfig) -> Result<Self, SandboxError> {
        let worker = Worker {
            // SAFETY: geteuid has no preconditions.
            euid: unsafe { libc::geteuid() },
            hard: super::super::jailer::HardCeilings::of_worker(),
        };
        let mounts = std::fs::read_to_string("/proc/self/mounts").unwrap_or_default();
        Self::new_on_host(config, worker, &mounts, check_netns)
    }

    /// [`Self::new`] for `worker` on a host with the mount table `mounts`.
    /// `netns_check` checks the network namespace of a jailer.
    pub(super) fn new_on_host(
        mut config: LauncherConfig,
        worker: Worker,
        mounts: &str,
        netns_check: fn(&Path) -> Result<(), SandboxError>,
    ) -> Result<Self, SandboxError> {
        use std::os::unix::fs::DirBuilderExt as _;
        // Firecracker refuses these at each launch. Refuse them once, here.
        let machine = config.machine;
        // The guest kernel and agent keep some memory, so a run needs more.
        if !(1..=MAX_VCPUS).contains(&machine.vcpu_count)
            || machine.mem_size_mib <= GUEST_MEMORY_RESERVE_MIB
            || machine.mem_size_mib > super::super::config::MAX_GUEST_MEMORY_MIB
        {
            return Err(SandboxError::Config(format!(
                "a microVM needs 1 to {MAX_VCPUS} vCPUs and more than \
                 {GUEST_MEMORY_RESERVE_MIB} MiB up to {} MiB, not {} vCPUs and {} MiB",
                super::super::config::MAX_GUEST_MEMORY_MIB,
                machine.vcpu_count,
                machine.mem_size_mib
            )));
        }
        // A longer API timeout means no bound, and the launch budget must
        // still fit the engine clock.
        config.api_timeout = crate::sandbox::bounded(config.api_timeout);
        super::super::config::check_boot_args(&config.image, config.guest_port)?;
        // The guest would listen on a port of its own choice.
        if config.guest_port == super::super::vsock::VMADDR_PORT_ANY {
            return Err(SandboxError::Config(
                "the guest port u32::MAX is VMADDR_PORT_ANY, which no host can connect to".into(),
            ));
        }
        if matches!(config.boot, BootMethod::Api | BootMethod::Snapshot(_))
            && config.api_timeout.is_zero()
        {
            return Err(SandboxError::Config(
                "an API or snapshot boot needs an API timeout above zero".into(),
            ));
        }
        check_launcher_paths(&config)?;
        if let Confinement::Jailer(jailer) = &config.confinement {
            check_jailed(jailer, machine, (worker, mounts), netns_check)?;
        }
        // Each version check copies the binaries. A missing binary is checked
        // there too.
        let mut binaries = vec![config.firecracker_bin.as_path()];
        if let Confinement::Jailer(jailer) = &config.confinement {
            binaries.push(&jailer.jailer_bin);
        }
        for path in binaries {
            if let Ok(meta) = std::fs::metadata(path) {
                check_vmm_size(path, meta.len())?;
            }
        }
        let exec_name = super::super::jailer::exec_name(&config.firecracker_bin)?;
        if matches!(config.confinement, Confinement::Jailer(_))
            && JAIL_ROOT_NAMES.contains(&exec_name.as_str())
        {
            return Err(SandboxError::Config(format!(
                "the Firecracker binary name {exec_name:?} is a name in the jail root, where \
                 the jailer copies the binary, so each launch would fail"
            )));
        }
        let owner = uuid::Uuid::new_v4().simple().to_string()[..OWNER_TAG_HEX].to_owned();
        let vm_root = vm_root_of(&config.confinement, &exec_name);
        check_socket_paths(&vm_root, &config.confinement)?;
        // A jailed launcher refuses a VM root that group or others can write.
        // The umask only takes bits away, so a new root has mode 0755 at most.
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o755)
            .create(&vm_root)
            .map_err(|e| {
                SandboxError::Config(format!("cannot create {}: {e}", vm_root.display()))
            })?;
        let jailed = matches!(config.confinement, Confinement::Jailer(_));
        check_mount_flags(&vm_root, mount_flags(&vm_root)?, jailed)?;
        if let Confinement::Jailer(jailer) = &config.confinement {
            check_trusted_files(&config, jailer, &vm_root)?;
        }
        let lease = InstanceLease::acquire(&vm_root, &owner)?;
        // The lease comes first, so a sweep sees a live owner of the pin.
        let pinned = match &config.confinement {
            Confinement::Jailer(_) => Some(PinnedImage::pin(&config, &vm_root, &owner)?),
            Confinement::Unjailed { .. } => None,
        };
        Ok(Self {
            config,
            exec_name,
            owner,
            versions_checked: tokio::sync::Mutex::new(None),
            tenancy: Arc::new(Tenancy::new(lease, pinned)),
        })
    }

    /// The owner tag in each VM id of this launcher.
    #[must_use]
    pub fn owner(&self) -> &str {
        &self.owner
    }

    /// The configuration.
    #[must_use]
    pub const fn config(&self) -> &LauncherConfig {
        &self.config
    }

    /// The lease file of this launcher.
    #[must_use]
    pub fn lease_path(&self) -> &Path {
        self.tenancy.lease.path()
    }

    /// The directory that holds the VM directories and the leases.
    #[must_use]
    pub fn vm_root(&self) -> PathBuf {
        vm_root_of(&self.config.confinement, &self.exec_name)
    }
}
