//! One launch: the VM directory, the VMM command and the boot.
//!
//! A launch lays out its VM directory or jail, starts the checked VMM copy
//! and boots the guest from a config file, the API socket or a snapshot.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use super::image::PinnedImage;
use super::running::RunningVm;
use super::snapshot::{SNAPSHOT_MEMORY_FILE, SNAPSHOT_STATE_FILE};
use super::tenancy::Tenancy;
use super::verify::CheckedVmm;
use super::{
    BootMethod, Confinement, FirecrackerLauncher, LAUNCH_SETUP_ALLOWANCE, LaunchedVm, VmLauncher,
};
use crate::sandbox::error::SandboxError;
use crate::sandbox::firecracker::api::ApiClient;
use crate::sandbox::firecracker::config::{
    CONFIG_FILE, KERNEL_FILE, ROOTFS_FILE, VSOCK_SOCKET, VmPaths, new_vm_id, validate_vm_id,
    vm_config,
};
use crate::sandbox::firecracker::jailer::JailerConfig;
use crate::sandbox::runtime::BoxFuture;

impl FirecrackerLauncher {
    /// Create the VM directory and the command for `id`. The command runs
    /// the binaries of `vmm`.
    pub(super) async fn prepare(
        &self,
        id: &str,
        boot: &BootMethod,
        vmm: &Arc<CheckedVmm>,
    ) -> Result<Prepared, SandboxError> {
        match &self.config.confinement {
            Confinement::Jailer(jailer) => self.prepare_jailed(jailer, id, boot, vmm).await,
            Confinement::Unjailed { work_root } => self.prepare_unjailed(work_root, id, boot, vmm),
        }
    }

    /// Lay out the jail of `id` and build the jailer command.
    pub(super) async fn prepare_jailed(
        &self,
        jailer: &JailerConfig,
        id: &str,
        boot: &BootMethod,
        vmm: &Arc<CheckedVmm>,
    ) -> Result<Prepared, SandboxError> {
        use std::os::unix::fs::DirBuilderExt as _;
        let config = &self.config;
        let pinned = self.tenancy.pinned.as_ref();
        if let Some(pinned) = pinned {
            pinned.check()?;
        }
        let jail = super::super::jailer::jail_dir(jailer, &self.exec_name, id);
        let root = jail.join("root");
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&root)
            .map_err(|e| prepare_error(id, "the jail", &e))?;
        // A failed step or a dropped launch removes the jail, so it leaves
        // nothing.
        let guard = JailGuard::new(jail.clone(), Arc::clone(&self.tenancy));
        let fail = |what: &str, e: &std::io::Error| prepare_error(id, what, e);
        let kernel = pinned.map_or(&config.image.kernel, |pinned| &pinned.kernel);
        let rootfs = pinned.map_or(&config.image.rootfs, |pinned| &pinned.rootfs);
        let mut links = vec![
            (kernel.clone(), root.join(KERNEL_FILE), "the kernel"),
            (
                rootfs.clone(),
                root.join(ROOTFS_FILE),
                "the root file system",
            ),
        ];
        if let BootMethod::Snapshot(files) = boot {
            let files = pinned
                .and_then(|pinned| pinned.snapshot.as_ref())
                .unwrap_or(files);
            links.push((
                files.state.clone(),
                root.join(SNAPSHOT_STATE_FILE),
                "the snapshot state",
            ));
            links.push((
                files.memory.clone(),
                root.join(SNAPSHOT_MEMORY_FILE),
                "the snapshot memory",
            ));
        }
        // The construction checked that each image is on the file system of
        // the jail, so a hard link works and nothing is copied. The links run
        // off the async workers. A dropped launch does not stop this task, so
        // the task removes the jail again when the guard is gone.
        let abandoned = guard.abandoned();
        let task_jail = jail.clone();
        let task_tenancy = Arc::clone(&self.tenancy);
        let linked = tokio::task::spawn_blocking(move || {
            let linked = links.into_iter().try_for_each(|(from, to, what)| {
                std::fs::hard_link(&from, &to).map_err(|e| (what, e))
            });
            if abandoned.load(std::sync::atomic::Ordering::SeqCst) {
                let _ = crate::sandbox::exec::remove_work_dir(&task_jail);
                task_tenancy.keep_dir_if_left(&task_jail);
            }
            linked
        })
        .await;
        match linked {
            Ok(Ok(())) => {}
            Ok(Err((what, e))) => return Err(fail(what, &e)),
            Err(e) => return Err(fail("the image links", &std::io::Error::other(e))),
        }
        let mut api_socket = None;
        let firecracker_args: Vec<String> = match boot {
            BootMethod::ConfigFile => {
                let document = vm_config(
                    &config.image,
                    config.machine,
                    &VmPaths::jailed(),
                    config.guest_port,
                );
                write_config(&root.join(CONFIG_FILE), &document)
                    .map_err(|e| fail("the config", &e))?;
                config_file_args()
            }
            BootMethod::Api | BootMethod::Snapshot(_) => {
                api_socket = Some(root.join(super::super::api::JAILED_API_SOCKET));
                Vec::new()
            }
        };
        let mut command = vmm.jailer_command(jailer, id, config.machine, &firecracker_args)?;
        command.current_dir(&jail);
        guard.disarm();
        Ok(Prepared {
            vm_dir: jail,
            vsock: root.join(VSOCK_SOCKET),
            api_socket,
            cgroup: Some(super::super::jailer::cgroup_dir(jailer, id)),
            command,
            vmm: Some(Arc::clone(vmm)),
        })
    }

    /// Create the directory of `id` and build the Firecracker command.
    fn prepare_unjailed(
        &self,
        work_root: &Path,
        id: &str,
        boot: &BootMethod,
        vmm: &Arc<CheckedVmm>,
    ) -> Result<Prepared, SandboxError> {
        use std::os::unix::fs::DirBuilderExt as _;
        let config = &self.config;
        let dir = work_root.join(id);
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&dir)
            .map_err(|e| prepare_error(id, "the VM directory", &e))?;
        let fail = |what: &str, e: &std::io::Error| {
            let _ = crate::sandbox::exec::remove_work_dir(&dir);
            prepare_error(id, what, e)
        };
        let mut args = vec!["--id".to_owned(), id.to_owned()];
        let mut api_socket = None;
        match boot {
            BootMethod::ConfigFile => {
                let paths = self
                    .unjailed_paths(&dir)
                    .map_err(|e| fail("the paths", &e))?;
                let document = vm_config(&config.image, config.machine, &paths, config.guest_port);
                let path = dir.join(CONFIG_FILE);
                write_config(&path, &document).map_err(|e| fail("the config", &e))?;
                args.extend([
                    "--config-file".to_owned(),
                    path.display().to_string(),
                    "--no-api".to_owned(),
                ]);
            }
            BootMethod::Api | BootMethod::Snapshot(_) => {
                let socket = dir.join(UNJAILED_API_SOCKET);
                args.extend(["--api-sock".to_owned(), socket.display().to_string()]);
                api_socket = Some(socket);
            }
        }
        let mut command = tokio::process::Command::new(&vmm.firecracker);
        command.args(args).current_dir(&dir);
        Ok(Prepared {
            vm_dir: dir.clone(),
            vsock: dir.join(VSOCK_SOCKET),
            api_socket,
            cgroup: None,
            command,
            vmm: Some(Arc::clone(vmm)),
        })
    }

    /// The host paths of an unjailed VM, absolute.
    fn unjailed_paths(&self, dir: &Path) -> std::io::Result<VmPaths> {
        Ok(VmPaths {
            kernel: std::path::absolute(&self.config.image.kernel)?
                .display()
                .to_string(),
            rootfs: std::path::absolute(&self.config.image.rootfs)?
                .display()
                .to_string(),
            vsock: dir.join(VSOCK_SOCKET).display().to_string(),
        })
    }

    /// Configure and start, or restore, a VM through its API socket, within
    /// the API timeout in total.
    pub(super) async fn boot_through_api(
        &self,
        vm: &mut RunningVm,
        socket: &Path,
        boot: &BootMethod,
    ) -> Result<(), SandboxError> {
        tokio::time::timeout(
            self.config.api_timeout,
            self.api_boot_steps(vm, socket, boot),
        )
        .await
        .map_err(|_| {
            SandboxError::Unavailable(format!(
                "the API boot did not finish within {:?}",
                self.config.api_timeout
            ))
        })?
    }

    /// The steps of [`Self::boot_through_api`].
    async fn api_boot_steps(
        &self,
        vm: &mut RunningVm,
        socket: &Path,
        boot: &BootMethod,
    ) -> Result<(), SandboxError> {
        let deadline = crate::sandbox::deadline_after(self.config.api_timeout);
        loop {
            if let Some(status) = vm.exit_status() {
                return Err(SandboxError::Unavailable(format!(
                    "the VMM stopped before its API socket was ready: {status}"
                )));
            }
            if tokio::net::UnixStream::connect(socket).await.is_ok() {
                break;
            }
            if std::time::Instant::now() >= deadline {
                return Err(SandboxError::Unavailable(format!(
                    "the API socket {} did not appear within {:?}",
                    socket.display(),
                    self.config.api_timeout
                )));
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let client = ApiClient::new(socket).with_timeout(self.config.api_timeout);
        if let BootMethod::Snapshot(_) = boot {
            return client
                .load_snapshot(SNAPSHOT_STATE_FILE, SNAPSHOT_MEMORY_FILE)
                .await;
        }
        let paths = match &self.config.confinement {
            Confinement::Jailer(_) => VmPaths::jailed(),
            Confinement::Unjailed { .. } => self
                .unjailed_paths(&vm.vm_dir)
                .map_err(|e| SandboxError::Unavailable(format!("bad VM paths: {e}")))?,
        };
        let document = vm_config(
            &self.config.image,
            self.config.machine,
            &paths,
            self.config.guest_port,
        );
        client.configure(&document).await?;
        client.start().await
    }
}

impl VmLauncher for FirecrackerLauncher {
    fn launch(&self) -> BoxFuture<'_, Result<Box<dyn LaunchedVm>, SandboxError>> {
        Box::pin(async move {
            self.tenancy.retry();
            let vmm = self.check_versions().await?;
            let id = new_vm_id(&self.owner);
            validate_vm_id(&id)?;
            let prepared = self.prepare(&id, &self.config.boot, &vmm).await?;
            let mut vm = RunningVm::spawn(id, prepared, Arc::clone(&self.tenancy))?;
            if let Some(socket) = vm.api_socket.clone()
                && let Err(e) = self
                    .boot_through_api(&mut vm, &socket, &self.config.boot)
                    .await
            {
                vm.teardown().await;
                return Err(e);
            }
            Ok(Box::new(vm) as Box<dyn LaunchedVm>)
        })
    }

    fn image_name(&self) -> Option<String> {
        self.config.image.name.clone()
    }

    fn guest_port(&self) -> Option<u32> {
        Some(self.config.guest_port)
    }

    /// A microVM reads its root file system and snapshot memory while it
    /// runs. A write in place during a run reaches it, so the run is
    /// checked again at its end.
    fn check_image(&self) -> Result<(), SandboxError> {
        self.tenancy
            .pinned
            .as_ref()
            .map_or(Ok(()), PinnedImage::check)
    }

    /// The two version probes of the first launch, the API boot, and
    /// [`LAUNCH_SETUP_ALLOWANCE`].
    fn launch_budget(&self) -> Duration {
        let api = match self.config.boot {
            BootMethod::ConfigFile => Duration::ZERO,
            BootMethod::Api | BootMethod::Snapshot(_) => self.config.api_timeout,
        };
        super::super::posture::VERSION_PROBE_TIMEOUT
            .saturating_mul(2)
            .saturating_add(api)
            .saturating_add(LAUNCH_SETUP_ALLOWANCE)
    }

    /// The guest memory less the guest reserve.
    fn memory_capacity(&self) -> Option<u64> {
        Some(self.config.machine.run_memory_bytes())
    }

    /// The `/work` tmpfs that the guest mounts.
    fn work_capacity(&self) -> Option<u64> {
        Some(super::super::config::work_mib(&self.config.image).saturating_mul(1 << 20))
    }
}

/// The API socket of an unjailed VM, in its directory.
pub(super) const UNJAILED_API_SOCKET: &str = "firecracker.socket";

/// The names in a jail root before the jailer copies the Firecracker binary
/// there. The jailer makes `dev` and `run`, and the launcher the rest.
pub(super) const JAIL_ROOT_NAMES: [&str; 8] = [
    "dev",
    "run",
    KERNEL_FILE,
    ROOTFS_FILE,
    CONFIG_FILE,
    super::super::config::VSOCK_SOCKET,
    SNAPSHOT_STATE_FILE,
    SNAPSHOT_MEMORY_FILE,
];

/// The Firecracker arguments of a boot from [`CONFIG_FILE`]. No other boot
/// has longer ones.
pub(super) fn config_file_args() -> Vec<String> {
    vec![
        "--config-file".into(),
        CONFIG_FILE.into(),
        "--no-api".into(),
    ]
}

fn prepare_error(id: &str, what: &str, e: &std::io::Error) -> SandboxError {
    SandboxError::Unavailable(format!("cannot prepare {what} of VM {id}: {e}"))
}

/// Write a VM document as JSON.
///
/// A jailed Firecracker reads the file as the jail uid. The umask can narrow
/// the mode of the open, so the file gets mode 0644 again after the write.
pub(super) fn write_config(
    path: &Path,
    document: &super::super::config::VmConfigFile,
) -> std::io::Result<()> {
    use std::io::Write as _;
    use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
    let json = serde_json::to_vec_pretty(document).map_err(std::io::Error::other)?;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o644)
        .open(path)?;
    file.write_all(&json)?;
    file.set_permissions(std::fs::Permissions::from_mode(0o644))
}

/// Removes a jail when a launch stops before the VMM owns it.
///
/// A dropped launch future drops the guard, and the guard removes the jail.
/// The guard also marks the jail as abandoned, so a task that still writes
/// into it removes it again when it ends.
pub(super) struct JailGuard {
    jail: Option<PathBuf>,
    abandoned: Arc<std::sync::atomic::AtomicBool>,
    /// The tenancy that tries the jail again when its removal fails.
    tenancy: Arc<Tenancy>,
}

impl JailGuard {
    pub(super) fn new(jail: PathBuf, tenancy: Arc<Tenancy>) -> Self {
        Self {
            jail: Some(jail),
            abandoned: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            tenancy,
        }
    }

    /// The flag that the guard sets when it removes the jail.
    pub(super) fn abandoned(&self) -> Arc<std::sync::atomic::AtomicBool> {
        Arc::clone(&self.abandoned)
    }

    /// Keep the jail. The caller now owns its removal.
    pub(super) fn disarm(mut self) {
        self.jail = None;
    }
}

impl Drop for JailGuard {
    fn drop(&mut self) {
        if let Some(jail) = self.jail.take() {
            self.abandoned
                .store(true, std::sync::atomic::Ordering::SeqCst);
            let _ = crate::sandbox::exec::remove_work_dir(&jail);
            self.tenancy.keep_dir_if_left(&jail);
        }
    }
}

/// The parts of a launch before the process starts.
pub(super) struct Prepared {
    pub(super) vm_dir: PathBuf,
    pub(super) vsock: PathBuf,
    pub(super) api_socket: Option<PathBuf>,
    pub(super) cgroup: Option<PathBuf>,
    pub(super) command: tokio::process::Command,
    /// The checked binaries that `command` runs.
    pub(super) vmm: Option<Arc<CheckedVmm>>,
}
