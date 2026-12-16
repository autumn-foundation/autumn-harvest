//! A running microVM and its teardown.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use super::launch::Prepared;
use super::tenancy::Tenancy;
use super::verify::CheckedVmm;
use super::{CGROUP_EMPTY_WAIT, KILL_WAIT, LaunchedVm, STDERR_TAIL_BYTES};
use crate::sandbox::error::SandboxError;
use crate::sandbox::runtime::BoxFuture;

/// A running Firecracker process and what it owns on the host.
pub(super) struct RunningVm {
    id: String,
    child: tokio::process::Child,
    pub(super) vm_dir: PathBuf,
    pub(super) vsock: PathBuf,
    pub(super) api_socket: Option<PathBuf>,
    cgroup: Option<PathBuf>,
    stderr: Arc<Mutex<VecDeque<u8>>>,
    stderr_task: Option<tokio::task::JoinHandle<()>>,
    exited_at: Option<std::time::Instant>,
    down: bool,
    /// The lease of the launcher, held until the teardown is done.
    tenancy: Arc<Tenancy>,
    /// The process group of the VMM: its pid, as it leads a new group.
    group: Option<i32>,
    /// The checked binaries. The jailer copies Firecracker after its start,
    /// so they stay until the teardown.
    _vmm: Option<Arc<CheckedVmm>>,
}

impl RunningVm {
    pub(super) fn spawn(
        id: String,
        mut prepared: Prepared,
        tenancy: Arc<Tenancy>,
    ) -> Result<Self, SandboxError> {
        prepared
            .command
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .process_group(0);
        let mut child = match prepared.command.spawn() {
            Ok(child) => child,
            Err(e) => {
                let _ = crate::sandbox::exec::remove_work_dir(&prepared.vm_dir);
                tenancy.keep_dir_if_left(&prepared.vm_dir);
                return Err(SandboxError::Unavailable(format!(
                    "cannot start the VMM for {id}: {e}"
                )));
            }
        };
        let stderr = Arc::new(Mutex::new(VecDeque::with_capacity(STDERR_TAIL_BYTES)));
        let stderr_task = child.stderr.take().map(|mut pipe| {
            let tail = Arc::clone(&stderr);
            tokio::spawn(async move {
                use tokio::io::AsyncReadExt as _;
                let mut chunk = [0u8; 1024];
                while let Ok(n) = pipe.read(&mut chunk).await {
                    if n == 0 {
                        return;
                    }
                    let mut tail = tail.lock().unwrap_or_else(PoisonError::into_inner);
                    tail.extend(&chunk[..n]);
                    let excess = tail.len().saturating_sub(STDERR_TAIL_BYTES);
                    tail.drain(..excess);
                }
            })
        });
        let group = child.id().and_then(|pid| i32::try_from(pid).ok());
        Ok(Self {
            id,
            child,
            vm_dir: prepared.vm_dir,
            vsock: prepared.vsock,
            api_socket: prepared.api_socket,
            cgroup: prepared.cgroup,
            stderr,
            stderr_task,
            exited_at: None,
            down: false,
            tenancy,
            group,
            _vmm: prepared.vmm,
        })
    }

    /// Kill each process of the VMM group, such as a helper of a wrapper.
    /// The VMM is not reaped yet, so its pid still names this group.
    fn kill_group(&self) {
        if self.child.id().is_some()
            && let Some(group) = self.group
        {
            crate::sandbox::exec::kill_group(group);
        }
    }

    /// The kept tail of the VMM stderr, with each NUL as U+FFFD.
    fn stderr_tail(&self) -> String {
        let bytes: Vec<u8> = self
            .stderr
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .copied()
            .collect();
        String::from_utf8_lossy(&bytes)
            .trim()
            .replace('\0', "\u{fffd}")
    }

    /// Kill the VMM, then its cgroup, then remove its directory. Each step
    /// is safe to repeat. `down` is set only at the end, so a drop in the
    /// middle still runs the rest in [`Drop`]. A cgroup that is still there
    /// goes to the launcher, which tries it again.
    pub(super) async fn teardown(&mut self) {
        if self.down {
            return;
        }
        self.kill_group();
        let _ = self.child.start_kill();
        let _ = tokio::time::timeout(KILL_WAIT, self.child.wait()).await;
        if let Some(cgroup) = &self.cgroup {
            kill_cgroup(cgroup).await;
            self.tenancy.keep_if_left(cgroup);
        }
        if let Some(task) = self.stderr_task.take() {
            task.abort();
        }
        let dir = self.vm_dir.clone();
        let removed = tokio::task::spawn_blocking(move || {
            match crate::sandbox::exec::remove_work_dir(&dir) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                other => other,
            }
        })
        .await;
        if !matches!(removed, Ok(Ok(()))) {
            self.tenancy.keep_dir_if_left(&self.vm_dir);
        }
        self.down = true;
    }
}

impl LaunchedVm for RunningVm {
    fn id(&self) -> &str {
        &self.id
    }

    fn vsock_path(&self) -> &Path {
        &self.vsock
    }

    fn exit_status(&mut self) -> Option<String> {
        // The probe does not reap the VMM, so the teardown can still kill
        // its group by its pid.
        let status = match self.group {
            Some(pid) => exit_of(pid)?,
            None => self.child.try_wait().ok().flatten()?.to_string(),
        };
        // Give the stderr reader a moment to take the last lines, so the
        // report holds the reason that the VMM printed.
        let first_seen = *self.exited_at.get_or_insert_with(std::time::Instant::now);
        let reader_done = self
            .stderr_task
            .as_ref()
            .is_none_or(tokio::task::JoinHandle::is_finished);
        if !reader_done && first_seen.elapsed() < Duration::from_millis(200) {
            return None;
        }
        Some(format!(
            "firecracker exited with {status}: {}",
            self.stderr_tail()
        ))
    }

    fn shutdown(self: Box<Self>) -> BoxFuture<'static, ()> {
        let mut vm = self;
        Box::pin(async move { vm.teardown().await })
    }
}

impl Drop for RunningVm {
    fn drop(&mut self) {
        if self.down {
            return;
        }
        // The async teardown did not run. Kill now, and clean up what can
        // be cleaned without waiting.
        self.kill_group();
        let _ = self.child.start_kill();
        if let Some(cgroup) = &self.cgroup {
            // The kill is not instant, so this removal can fail. The
            // launcher then tries the cgroup again.
            crate::sandbox::cgroup::kill_and_remove(cgroup, Duration::ZERO);
            self.tenancy.keep_if_left(cgroup);
        }
        if let Some(task) = self.stderr_task.take() {
            task.abort();
        }
        if crate::sandbox::exec::remove_work_dir(&self.vm_dir).is_err() {
            self.tenancy.keep_dir_if_left(&self.vm_dir);
        }
    }
}

/// The exit of the child `pid`, or `None` while it runs. `WNOWAIT` leaves it
/// a zombie, so its pid and its group stay taken.
fn exit_of(pid: i32) -> Option<String> {
    let id = libc::id_t::try_from(pid).ok()?;
    // SAFETY: siginfo_t is plain data, and all zeros is a valid value.
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    // SAFETY: waitid writes only into `info`. WNOWAIT reaps nothing.
    let rc = unsafe {
        libc::waitid(
            libc::P_PID,
            id,
            &raw mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    if rc != 0 {
        let err = std::io::Error::last_os_error();
        // A child that cannot be checked counts as gone, so the backend
        // tears it down.
        return (err.kind() != std::io::ErrorKind::Interrupted)
            .then(|| format!("an unknown status ({err})"));
    }
    // SAFETY: waitid filled `info`. With WNOHANG, si_pid stays 0 while the
    // child runs.
    let (found, code) = unsafe { (info.si_pid(), info.si_status()) };
    if found == 0 {
        return None;
    }
    Some(match info.si_code {
        libc::CLD_EXITED => format!("exit status: {code}"),
        libc::CLD_KILLED | libc::CLD_DUMPED => format!("signal: {code}"),
        _ => format!("status {code}"),
    })
}

/// Kill every process in the cgroup at `dir`, wait for it to empty, and
/// remove it. See [`crate::sandbox::cgroup::kill`] for a kernel without
/// `cgroup.kill`.
pub async fn kill_cgroup(dir: &Path) {
    let dir = dir.to_path_buf();
    let _ = tokio::task::spawn_blocking(move || {
        crate::sandbox::cgroup::kill_and_remove(&dir, CGROUP_EMPTY_WAIT);
    })
    .await;
}

/// Kill the cgroup at `dir`, wait for it to empty, and remove it.
pub(super) fn kill_cgroup_now(dir: &Path) {
    crate::sandbox::cgroup::kill_and_remove(dir, CGROUP_EMPTY_WAIT);
}
