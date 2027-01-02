//! Unit tests of the Firecracker launcher.

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::checks::{Worker, check_mount_flags, check_netns};
use super::image::{FileStamp, PinnedImage, WriteWatch, lock_dirs};
use super::launch::{JailGuard, Prepared, write_config};
use super::running::{RunningVm, kill_cgroup};
use super::snapshot::{
    SNAPSHOT_MEMORY_FILE, SNAPSHOT_STATE_FILE, SnapshotFiles, SnapshotMeta, publish_snapshot,
    replace_all, replace_all_with,
};
use super::tenancy::InstanceLease;
use super::verify::{CheckedVmm, MAX_VMM_BINARY_BYTES, copy_binaries, file_id};
use super::*;
use crate::sandbox::error::SandboxError;
use crate::sandbox::firecracker::config::{
    CONFIG_FILE, GUEST_AGENT_PORT, GuestImage, KERNEL_FILE, MachineSpec, ROOTFS_FILE,
    VMM_COPIES_SUFFIX, VmPaths, new_vm_id, vm_config,
};
use crate::sandbox::firecracker::jailer::JailerConfig;
use crate::sandbox::firecracker::posture::PosturePolicy;

fn temp_dir() -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "hl-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A fake binary. A fake `firecracker` or `jailer` answers `--version`
/// like the real one, unless `body` prints its own version.
fn script(dir: &Path, name: &str, body: &str) -> PathBuf {
    let path = dir.join(name);
    let version = match name {
        "firecracker" if !body.contains(" v1.") => "Firecracker v1.17.0",
        "jailer" => "Jailer v1.17.0",
        _ => "",
    };
    let answer = if version.is_empty() {
        String::new()
    } else {
        format!("if [ \"$1\" = --version ]; then echo '{version}'; exit 0; fi\n")
    };
    crate::sandbox::firecracker::fake::write_executable(
        &path,
        &format!("#!/bin/sh\n{answer}{body}\n"),
    );
    path
}

fn image(dir: &Path) -> GuestImage {
    std::fs::write(dir.join("vmlinux"), b"kernel").unwrap();
    std::fs::write(dir.join("rootfs.ext4"), b"rootfs").unwrap();
    GuestImage::new(dir.join("vmlinux"), dir.join("rootfs.ext4")).with_name("test:1")
}

fn unjailed(dir: &Path, firecracker: PathBuf, boot: BootMethod) -> LauncherConfig {
    let work_root = dir.join("vms");
    std::fs::create_dir_all(&work_root).unwrap();
    LauncherConfig {
        firecracker_bin: firecracker,
        image: image(dir),
        machine: MachineSpec::default(),
        boot,
        confinement: Confinement::Unjailed { work_root },
        guest_port: GUEST_AGENT_PORT,
        api_timeout: Duration::from_secs(5),
    }
}

async fn wait_for(path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !path.exists() {
        assert!(
            Instant::now() < deadline,
            "{} never appeared",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Let the writer finish the file.
    tokio::time::sleep(Duration::from_millis(50)).await;
}

#[tokio::test]
async fn an_unjailed_config_file_launch_runs_with_no_host_env_and_cleans_up() {
    let dir = temp_dir();
    let fc = script(
        &dir,
        "firecracker",
        "printf '%s\\n' \"$@\" > args.txt; env > env.txt; exec sleep 60",
    );
    let launcher = new_launcher(unjailed(&dir, fc, BootMethod::ConfigFile)).unwrap();
    let vm = launcher.launch().await.unwrap();
    let vm_dir = launcher.vm_root().join(vm.id());
    assert!(vm.id().starts_with(&format!("hsbx-{}-", launcher.owner())));
    assert_eq!(vm.vsock_path(), vm_dir.join("v.sock"));
    wait_for(&vm_dir.join("env.txt")).await;
    let args = std::fs::read_to_string(vm_dir.join("args.txt")).unwrap();
    let config_path = vm_dir.join("vm-config.json");
    assert_eq!(
        args.lines().collect::<Vec<_>>(),
        [
            "--id",
            vm.id(),
            "--config-file",
            config_path.to_str().unwrap(),
            "--no-api"
        ]
    );
    let env = std::fs::read_to_string(vm_dir.join("env.txt")).unwrap();
    assert!(!env.contains("CARGO"), "the host env leaked: {env}");
    assert!(!env.contains("HOME="), "the host env leaked: {env}");
    let config: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&config_path).unwrap()).unwrap();
    assert_eq!(
        config["boot-source"]["kernel_image_path"],
        dir.join("vmlinux").to_str().unwrap()
    );
    assert_eq!(
        config["vsock"]["uds_path"],
        vm_dir.join("v.sock").to_str().unwrap()
    );
    vm.shutdown().await;
    assert!(!vm_dir.exists(), "teardown must remove the VM directory");
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn shutdown_kills_the_vmm_process() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "echo $$ > pid.txt; exec sleep 60");
    let launcher = new_launcher(unjailed(&dir, fc, BootMethod::ConfigFile)).unwrap();
    let vm = launcher.launch().await.unwrap();
    let vm_dir = launcher.vm_root().join(vm.id());
    wait_for(&vm_dir.join("pid.txt")).await;
    let pid: i32 = std::fs::read_to_string(vm_dir.join("pid.txt"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    vm.shutdown().await;
    // SAFETY: signal 0 only checks for existence.
    let alive = unsafe { libc::kill(pid, 0) } == 0
        && std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|s| !s.contains(") Z"));
    assert!(!alive, "pid {pid} must be gone");
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_vmm_that_exits_at_once_reports_its_status() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "echo 'bad kernel' >&2; exit 3");
    let launcher = new_launcher(unjailed(&dir, fc, BootMethod::ConfigFile)).unwrap();
    let mut vm = launcher.launch().await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = vm.exit_status() {
            break status;
        }
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(status.contains('3'), "{status}");
    assert!(status.contains("bad kernel"), "{status}");
    vm.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn an_api_launch_that_finds_no_socket_fails_and_cleans_up() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "exec sleep 60");
    let mut config = unjailed(&dir, fc, BootMethod::Api);
    config.api_timeout = Duration::from_millis(200);
    let launcher = new_launcher(config).unwrap();
    let err = launcher.launch().await.err().expect("no api socket");
    assert!(matches!(err, SandboxError::Unavailable(_)));
    // The checked binaries belong to the launcher, not to the launch.
    let left: Vec<_> = std::fs::read_dir(launcher.vm_root())
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.path().is_dir())
        .filter(|e| !e.file_name().to_string_lossy().ends_with(VMM_COPIES_SUFFIX))
        .collect();
    assert!(left.is_empty(), "a failed launch must leave nothing");
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn an_api_launch_configures_and_starts_the_vm() {
    if std::process::Command::new("python3")
        .arg("-V")
        .output()
        .is_err()
    {
        eprintln!("skipped: the fake API server needs python3");
        return;
    }
    let dir = temp_dir();
    let server = dir.join("fake_api.py");
    std::fs::write(&server, FAKE_API_PY).unwrap();
    let fc = script(
        &dir,
        "firecracker",
        &format!("exec python3 {} \"$@\"", server.display()),
    );
    let launcher = new_launcher(unjailed(&dir, fc, BootMethod::Api)).unwrap();
    let vm = launcher.launch().await.unwrap();
    let log =
        std::fs::read_to_string(launcher.vm_root().join(vm.id()).join("requests.log")).unwrap();
    let lines: Vec<&str> = log.lines().collect();
    assert_eq!(
        lines,
        [
            "PUT /machine-config",
            "PUT /boot-source",
            "PUT /drives/rootfs",
            "PUT /vsock",
            "PUT /entropy",
            "PUT /actions",
        ]
    );
    vm.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn the_api_boot_is_bounded_as_a_whole() {
    let dir = temp_dir();
    let server = dir.join("slow_api.py");
    let slow = FAKE_API_PY.replace(
        "    conn, _ = srv.accept()\n",
        "    conn, _ = srv.accept()\n    __import__('time').sleep(0.15)\n",
    );
    assert_ne!(slow, FAKE_API_PY);
    std::fs::write(&server, slow).unwrap();
    let fc = script(
        &dir,
        "firecracker",
        &format!("exec python3 {} \"$@\"", server.display()),
    );
    let mut config = unjailed(&dir, fc, BootMethod::Api);
    // Each call takes 150 ms, under the timeout. Six calls take more.
    config.api_timeout = Duration::from_millis(500);
    let launcher = new_launcher(config).unwrap();
    let err = launcher.launch().await.err().expect("a slow API boot");
    assert!(
        matches!(err, SandboxError::Unavailable(ref m) if m.contains("API")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn the_launch_budget_covers_the_version_probes_and_the_api_boot() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "exit 0");
    let mut config = unjailed(&dir, fc, BootMethod::Api);
    config.api_timeout = Duration::from_secs(7);
    let launcher = new_launcher(config).unwrap();
    let need = super::super::posture::VERSION_PROBE_TIMEOUT * 2 + Duration::from_secs(7);
    assert!(
        launcher.launch_budget() > need,
        "{:?}",
        launcher.launch_budget()
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_failed_snapshot_copy_keeps_the_old_pair() {
    use std::os::unix::fs::PermissionsExt as _;
    let dir = temp_dir();
    let out = dir.join("golden");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::write(out.join("state"), b"old state").unwrap();
    std::fs::write(out.join("memory"), b"old memory").unwrap();
    std::fs::write(dir.join("new-state"), b"new state").unwrap();
    // SAFETY: getegid has no preconditions.
    let gid = unsafe { libc::getegid() };
    let copies = [
        (dir.join("new-state"), out.join("state")),
        (dir.join("missing-memory"), out.join("memory")),
    ];
    publish_snapshot(&copies, gid).expect_err("a missing memory file");
    assert_eq!(std::fs::read(out.join("state")).unwrap(), b"old state");
    assert_eq!(std::fs::read(out.join("memory")).unwrap(), b"old memory");
    assert_eq!(
        std::fs::read_dir(&out).unwrap().count(),
        2,
        "a temporary file is left"
    );
    std::fs::write(dir.join("new-memory"), b"new memory").unwrap();
    let copies = [
        (dir.join("new-state"), out.join("state")),
        (dir.join("new-memory"), out.join("memory")),
    ];
    publish_snapshot(&copies, gid).unwrap();
    assert_eq!(std::fs::read(out.join("state")).unwrap(), b"new state");
    assert_eq!(std::fs::read(out.join("memory")).unwrap(), b"new memory");
    let mode = std::fs::metadata(out.join("memory"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o640);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_failed_second_rename_keeps_the_old_pair() {
    let dir = temp_dir();
    let out = dir.join("golden");
    std::fs::create_dir_all(out.join("memory")).unwrap();
    std::fs::write(out.join("state"), b"old state").unwrap();
    std::fs::write(dir.join("new-state"), b"new state").unwrap();
    std::fs::write(dir.join("new-memory"), b"new memory").unwrap();
    // SAFETY: getegid has no preconditions.
    let gid = unsafe { libc::getegid() };
    // The memory target is a directory, so its rename fails.
    let copies = [
        (dir.join("new-state"), out.join("state")),
        (dir.join("new-memory"), out.join("memory")),
    ];
    publish_snapshot(&copies, gid).expect_err("a directory in the way");
    assert_eq!(std::fs::read(out.join("state")).unwrap(), b"old state");
    assert!(out.join("memory").is_dir());
    assert_eq!(
        std::fs::read_dir(&out).unwrap().count(),
        2,
        "a temporary file is left"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_rename_that_fails_puts_back_the_targets_that_moved() {
    let dir = temp_dir();
    std::fs::write(dir.join("state"), b"old state").unwrap();
    std::fs::write(dir.join("memory"), b"old memory").unwrap();
    std::fs::write(dir.join("new-state"), b"new state").unwrap();
    std::fs::write(dir.join("new-file"), b"new file").unwrap();
    // The second staged file is missing, so its rename fails after the
    // first rename and the third target is new.
    let moves = [
        (dir.join("new-state"), dir.join("state")),
        (dir.join("new-file"), dir.join("file")),
        (dir.join("missing-memory"), dir.join("memory")),
    ];
    replace_all(&moves).expect_err("a missing staged file");
    assert_eq!(std::fs::read(dir.join("state")).unwrap(), b"old state");
    assert_eq!(std::fs::read(dir.join("memory")).unwrap(), b"old memory");
    assert!(!dir.join("file").exists(), "a new target is removed");
    let mut names: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    // The moved staged files are gone, and no backup is left.
    assert_eq!(names, ["memory", "state"]);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_failed_rollback_keeps_the_old_files() {
    let dir = temp_dir();
    std::fs::write(dir.join("state"), b"old state").unwrap();
    std::fs::write(dir.join("memory"), b"old memory").unwrap();
    std::fs::write(dir.join("new-state"), b"new state").unwrap();
    std::fs::write(dir.join("new-memory"), b"new memory").unwrap();
    let moves = [
        (dir.join("new-state"), dir.join("state")),
        (dir.join("new-memory"), dir.join("memory")),
    ];
    // The first rename works. The second rename and the rollback fail.
    let calls = std::cell::Cell::new(0);
    let err = replace_all_with(&moves, |from, to| {
        calls.set(calls.get() + 1);
        if calls.get() == 1 {
            std::fs::rename(from, to)
        } else {
            Err(std::io::Error::other("an injected failure"))
        }
    })
    .expect_err("the second rename fails");
    assert!(err.to_string().contains("put back"), "{err}");
    // The old state stays under its backup name, so it is not lost.
    let kept: Vec<Vec<u8>> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(".state.")
        })
        .map(|path| std::fs::read(path).unwrap())
        .collect();
    assert_eq!(kept, [b"old state".to_vec()]);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_snapshot_manifest_that_others_can_change_is_a_config_error() {
    use std::os::unix::fs::PermissionsExt as _;
    let dir = temp_dir();
    let files = SnapshotFiles {
        state: dir.join("snap.state"),
        memory: dir.join("snap.mem"),
    };
    std::fs::write(&files.state, b"state").unwrap();
    std::fs::write(&files.memory, b"memory").unwrap();
    let mut config = jailed(&dir);
    config.boot = BootMethod::Snapshot(files.clone());
    write_snapshot_meta(&config, &files);
    let manifest = SnapshotMeta::path(&files.state);
    let refused = |what: &str| {
        let err = new_launcher(config.clone()).expect_err(what);
        assert!(
            matches!(err, SandboxError::Config(ref m) if m.contains("snap.state.json")),
            "{what}: {err:?}"
        );
    };
    // A forged manifest could pass a snapshot of another image.
    std::fs::set_permissions(&manifest, std::fs::Permissions::from_mode(0o666)).unwrap();
    refused("a manifest that others can write");
    std::fs::set_permissions(&manifest, std::fs::Permissions::from_mode(0o644)).unwrap();
    let real = dir.join("real.json");
    std::fs::rename(&manifest, &real).unwrap();
    std::os::unix::fs::symlink(&real, &manifest).unwrap();
    refused("a manifest behind a symbolic link");
    std::fs::remove_file(&manifest).unwrap();
    std::fs::rename(&real, &manifest).unwrap();
    drop(new_launcher(config.clone()).unwrap());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_snapshot_manifest_that_is_not_a_file_is_a_config_error() {
    let dir = temp_dir();
    let files = SnapshotFiles {
        state: dir.join("snap.state"),
        memory: dir.join("snap.mem"),
    };
    std::fs::write(&files.state, b"state").unwrap();
    std::fs::write(&files.memory, b"memory").unwrap();
    let mut config = jailed(&dir);
    config.boot = BootMethod::Snapshot(files.clone());
    // A FIFO with no writer blocks a plain open for ever.
    let fifo = std::ffi::CString::new(
        SnapshotMeta::path(&files.state)
            .into_os_string()
            .into_encoded_bytes(),
    )
    .unwrap();
    // SAFETY: mkfifo reads a valid NUL-terminated path.
    assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o644) }, 0);
    let (done, result) = std::sync::mpsc::channel();
    std::thread::spawn(move || done.send(new_launcher(config).map(drop)));
    let result = result
        .recv_timeout(Duration::from_secs(5))
        .expect("the launcher start must not wait for a writer");
    assert!(
        matches!(result, Err(SandboxError::Config(ref m)) if m.contains("manifest")),
        "{result:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_replaced_vmm_binary_is_checked_again() {
    let dir = temp_dir();
    let launcher = new_launcher(jailed(&dir)).unwrap();
    assert_eq!(launcher.check_versions().await.unwrap().version, (1, 17, 0));
    // A deploy replaces Firecracker with a version that has a known escape.
    let next = dir.join("firecracker.next");
    crate::sandbox::firecracker::fake::write_executable(
        &next,
        "#!/bin/sh\nif [ \"$1\" = --version ]; then echo 'Firecracker v1.10.0'; exit 0; fi\n",
    );
    std::fs::rename(&next, &launcher.config().firecracker_bin).unwrap();
    let err = launcher
        .check_versions()
        .await
        .expect_err("the old check must not cover the new binary");
    assert!(matches!(err, SandboxError::Config(_)), "{err:?}");
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Replace the file at `path` with a script of `body`, as a deploy does.
fn swap(path: &Path, body: &str) {
    let next = path.with_extension("next");
    crate::sandbox::firecracker::fake::write_executable(&next, body);
    std::fs::rename(&next, path).unwrap();
}

#[tokio::test]
async fn a_launch_runs_the_firecracker_that_the_check_passed() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "echo checked > ran");
    let launcher = new_launcher(unjailed(&dir, fc, BootMethod::ConfigFile)).unwrap();
    let vmm = launcher.check_versions().await.unwrap();
    // A deploy swaps the binary after the check and before the spawn.
    swap(
        &launcher.config().firecracker_bin,
        "#!/bin/sh\necho swapped > ran\n",
    );
    let id = new_vm_id(launcher.owner());
    let mut prepared = launcher
        .prepare(&id, &BootMethod::ConfigFile, &vmm)
        .await
        .unwrap();
    assert!(prepared.command.status().await.unwrap().success());
    let ran = std::fs::read_to_string(prepared.vm_dir.join("ran")).unwrap();
    assert_eq!(ran.trim(), "checked");
    let root = launcher.vm_root();
    drop((prepared, vmm, launcher));
    // The copies go with their last user.
    let left: Vec<_> = std::fs::read_dir(&root)
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.file_name())
        .filter(|name| name.to_string_lossy().ends_with(VMM_COPIES_SUFFIX))
        .collect();
    assert!(left.is_empty(), "{left:?}");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_jailer_command_over_the_exec_allowance_is_a_config_error() {
    let dir = temp_dir();
    let mut config = jailed(&dir);
    let Confinement::Jailer(jail) = &mut config.confinement else {
        unreachable!()
    };
    // About 7 MB of arguments, over the 6 MiB that any stack limit gives.
    for i in 0..64 {
        jail.extra_cgroups
            .push((format!("io.x{i}"), "1".repeat(110_000)));
    }
    let err = new_launcher(config).expect_err("a jailer command over the allowance");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("exec allowance")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_vmm_binary_that_is_not_a_file_fails_the_check_at_once() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "exit 0");
    let launcher = new_launcher(unjailed(&dir, fc.clone(), BootMethod::ConfigFile)).unwrap();
    // The start refuses a FIFO, so a deploy swaps one in later.
    let fifo = dir.join("fifo");
    let path = std::ffi::CString::new(fifo.clone().into_os_string().into_encoded_bytes()).unwrap();
    // SAFETY: mkfifo reads a valid NUL-terminated path.
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o755) }, 0);
    std::fs::rename(&fifo, &fc).unwrap();
    let (done, result) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let result = runtime.block_on(launcher.check_versions()).map(drop);
        drop(launcher);
        done.send(result)
    });
    let result = result
        .recv_timeout(Duration::from_secs(5))
        .expect("the check must not wait for a writer");
    assert!(
        matches!(result, Err(SandboxError::Unavailable(ref m)) if m.contains("regular file")),
        "{result:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_jailed_launch_runs_the_binaries_that_the_check_passed() {
    let dir = temp_dir();
    let config = jailed(&dir);
    let Confinement::Jailer(jail) = &config.confinement else {
        unreachable!()
    };
    let checked = (
        std::fs::read(&config.firecracker_bin).unwrap(),
        std::fs::read(&jail.jailer_bin).unwrap(),
    );
    let launcher = new_launcher(config.clone()).unwrap();
    let vmm = launcher.check_versions().await.unwrap();
    swap(&config.firecracker_bin, "#!/bin/sh\nexit 0\n");
    swap(&jail.jailer_bin, "#!/bin/sh\nexit 0\n");
    let id = new_vm_id(launcher.owner());
    let prepared = launcher
        .prepare(&id, &BootMethod::ConfigFile, &vmm)
        .await
        .unwrap();
    let command = prepared.command.as_std();
    assert_eq!(std::fs::read(command.get_program()).unwrap(), checked.1);
    let args: Vec<_> = command.get_args().collect();
    let at = args.iter().position(|a| *a == "--exec-file").unwrap();
    let exec_file = Path::new(args[at + 1]);
    assert_eq!(std::fs::read(exec_file).unwrap(), checked.0);
    // The jailer names the chroot after the file name.
    assert_eq!(exec_file.file_name(), config.firecracker_bin.file_name());
    // The jailer keeps the mode in the chroot, and the jail uid runs it.
    let mode = std::fs::metadata(exec_file).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o555, "{mode:o}");
    drop(prepared);
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_snapshot_of_another_firecracker_is_a_config_error() {
    let dir = temp_dir();
    let files = SnapshotFiles {
        state: dir.join("snap.state"),
        memory: dir.join("snap.mem"),
    };
    std::fs::write(&files.state, b"state").unwrap();
    std::fs::write(&files.memory, b"memory").unwrap();
    let mut config = jailed(&dir);
    config.boot = BootMethod::Snapshot(files.clone());
    // The fake Firecracker reports 1.17.0.
    let image = (config.image.kernel.as_path(), config.image.rootfs.as_path());
    write_meta(
        &files,
        &SnapshotMeta::of(&config, image, (1, 16, 0)).unwrap(),
    );
    let launcher = new_launcher(config.clone()).unwrap();
    let err = launcher
        .check_versions()
        .await
        .expect_err("another Firecracker");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("Firecracker")),
        "{err:?}"
    );
    drop(launcher);
    write_snapshot_meta(&config, &files);
    let launcher = new_launcher(config).unwrap();
    launcher.check_versions().await.unwrap();
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

/// A fake Firecracker API: it logs each request line and answers 204.
const FAKE_API_PY: &str = r#"
import os, socket, sys
args = sys.argv[1:]
sock_path = args[args.index("--api-sock") + 1]
log = open("requests.log", "a")
srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
srv.bind(sock_path)
srv.listen(8)
while True:
    conn, _ = srv.accept()
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = conn.recv(4096)
        if not chunk:
            break
        data += chunk
    if not data:
        conn.close()
        continue
    head, _, body = data.partition(b"\r\n\r\n")
    length = 0
    for line in head.split(b"\r\n")[1:]:
        k, _, v = line.partition(b":")
        if k.strip().lower() == b"content-length":
            length = int(v.strip())
    while len(body) < length:
        body += conn.recv(4096)
    method, path = head.split(b"\r\n")[0].split(b" ")[:2]
    log.write(method.decode() + " " + path.decode() + "\n")
    log.flush()
    conn.sendall(b"HTTP/1.1 204 No Content\r\n\r\n")
    conn.close()
"#;

#[test]
fn the_sweep_removes_only_the_vms_of_dead_owners() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "exit 0");
    let live = new_launcher(unjailed(&dir, fc.clone(), BootMethod::ConfigFile)).unwrap();
    let root = live.vm_root();
    let live_vm = root.join(format!("hsbx-{}-{}", live.owner(), "a".repeat(16)));
    std::fs::create_dir_all(&live_vm).unwrap();
    // A dead owner with an unlocked lease, and one with no lease at all.
    std::fs::write(root.join("hsbx-deadbeef.lease"), b"").unwrap();
    let dead_vm = root.join(format!("hsbx-deadbeef-{}", "b".repeat(16)));
    std::fs::create_dir_all(dead_vm.join("root")).unwrap();
    let orphan_vm = root.join(format!("hsbx-0badc0de-{}", "c".repeat(16)));
    std::fs::create_dir_all(&orphan_vm).unwrap();
    let unrelated = root.join("keep-me");
    std::fs::create_dir_all(&unrelated).unwrap();

    let sweeper = new_launcher(unjailed(&dir, fc, BootMethod::ConfigFile)).unwrap();
    assert_eq!(sweeper.sweep_stale(), 2);
    assert!(live_vm.exists(), "a live owner keeps its VMs");
    assert!(live.lease_path().exists());
    assert!(!dead_vm.exists());
    assert!(!orphan_vm.exists());
    assert!(!root.join("hsbx-deadbeef.lease").exists());
    assert!(unrelated.exists());
    drop((live, sweeper));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn the_sweep_keeps_the_vms_of_an_owner_whose_lease_it_cannot_open() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "exit 0");
    let sweeper = new_launcher(unjailed(&dir, fc, BootMethod::ConfigFile)).unwrap();
    let root = sweeper.vm_root();
    // A link to itself fails to open with ELOOP, even for root.
    let lease = root.join("hsbx-cafef00d.lease");
    std::os::unix::fs::symlink(&lease, &lease).unwrap();
    let vm = root.join(format!("hsbx-cafef00d-{}", "d".repeat(16)));
    std::fs::create_dir_all(&vm).unwrap();
    assert_eq!(sweeper.sweep_stale(), 0);
    assert!(vm.exists(), "an owner that cannot be checked stays live");
    drop(sweeper);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_lease_is_exclusive_and_removed_on_drop() {
    let dir = temp_dir();
    let lease = InstanceLease::acquire(&dir, "0123abcd").unwrap();
    assert!(
        InstanceLease::acquire(&dir, "0123abcd").is_err(),
        "the lock is held"
    );
    let path = lease.path().to_path_buf();
    drop(lease);
    assert!(!path.exists());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_missing_image_is_a_config_error() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "exit 0");
    let mut config = unjailed(&dir, fc, BootMethod::ConfigFile);
    config.image.rootfs = dir.join("missing.ext4");
    assert!(matches!(new_launcher(config), Err(SandboxError::Config(_))));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_boot_line_too_long_for_firecracker_is_a_config_error() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "exit 0");
    let mut config = unjailed(&dir, fc, BootMethod::ConfigFile);
    config
        .image
        .extra_boot_args
        .push(format!("harvest.pad={}", "a".repeat(3 * 1024)));
    let err = new_launcher(config).expect_err("too long");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("Firecracker")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_base_dir_too_long_for_a_socket_path_is_a_config_error() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "exit 0");
    let mut config = unjailed(&dir, fc, BootMethod::ConfigFile);
    let deep = dir.join("d".repeat(80));
    std::fs::create_dir_all(&deep).unwrap();
    config.confinement = Confinement::Unjailed { work_root: deep };
    let err = new_launcher(config).expect_err("too long");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("Unix socket")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn verify_host_checks_the_version_and_the_posture() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "echo 'Firecracker v1.17.0'");
    let launcher = new_launcher(unjailed(&dir, fc, BootMethod::ConfigFile)).unwrap();
    // An empty root has no /dev/kvm and no cgroup v2: critical findings.
    let empty = dir.join("empty-root");
    std::fs::create_dir_all(&empty).unwrap();
    let err = launcher
        .verify_host_at(&empty, PosturePolicy::Enforce)
        .await
        .expect_err("critical findings");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("kvm")),
        "{err:?}"
    );
    let findings = launcher
        .verify_host_at(&empty, PosturePolicy::Report)
        .await
        .unwrap();
    assert_ne!(findings, []);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn verify_host_flags_a_jail_without_a_network_namespace() {
    let dir = temp_dir();
    let empty = dir.join("empty-root");
    std::fs::create_dir_all(&empty).unwrap();
    let netns_findings = |config: LauncherConfig| {
        let launcher = new_launcher(config).unwrap();
        let root = empty.clone();
        async move {
            launcher
                .verify_host_at(&root, PosturePolicy::Report)
                .await
                .unwrap()
                .into_iter()
                .filter(|f| f.check == "netns")
                .collect::<Vec<_>>()
        }
    };
    // Without a namespace, an escaped VMM keeps the host network.
    let found = netns_findings(jailed(&dir)).await;
    assert!(
        matches!(found.as_slice(), [f] if f.severity == super::super::posture::Severity::Critical),
        "{found:?}"
    );
    let netns = dir.join("netns-vm");
    std::fs::write(&netns, b"").unwrap();
    let mut config = jailed(&dir);
    if let Confinement::Jailer(jail) = &mut config.confinement {
        jail.netns = Some(netns);
    }
    assert_eq!(netns_findings(config).await, []);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn verify_host_refuses_an_old_firecracker_even_when_reporting() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "echo 'Firecracker v1.14.0'");
    let launcher = new_launcher(unjailed(&dir, fc, BootMethod::ConfigFile)).unwrap();
    let err = launcher
        .verify_host_at(&dir, PosturePolicy::Report)
        .await
        .expect_err("old version");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("CVE-")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_cgroup_without_cgroup_kill_has_each_process_killed() {
    use std::os::unix::process::ExitStatusExt as _;
    let cgroup = temp_dir();
    // A directory makes the kill write fail, as on Linux before 5.14.
    std::fs::create_dir(cgroup.join("cgroup.kill")).unwrap();
    let mut child = std::process::Command::new("sleep")
        .arg("10")
        .spawn()
        .unwrap();
    std::fs::write(cgroup.join("cgroup.procs"), format!("{}\n", child.id())).unwrap();
    std::fs::write(cgroup.join("cgroup.events"), b"populated 1\nfrozen 1\n").unwrap();
    let waiter = std::thread::spawn(move || child.wait().unwrap());
    kill_cgroup(&cgroup).await;
    let status = waiter.join().unwrap();
    assert_eq!(status.signal(), Some(libc::SIGKILL), "{status:?}");
    std::fs::remove_dir_all(cgroup).unwrap();
}

#[tokio::test]
async fn a_cgroup_that_outlives_the_teardown_is_tried_again() {
    let dir = temp_dir();
    let launcher = new_launcher(jailed(&dir)).unwrap();
    // A cgroup that still reports a process cannot be removed.
    let name = format!("hsbx-{}-{}", launcher.owner(), "f".repeat(16));
    let cgroup = dir.join("cgroup").join(name);
    std::fs::create_dir_all(&cgroup).unwrap();
    std::fs::write(cgroup.join("cgroup.events"), b"populated 1\n").unwrap();
    let vm_dir = dir.join("vm");
    std::fs::create_dir_all(&vm_dir).unwrap();
    let mut command = tokio::process::Command::new("sleep");
    command.arg("30");
    let prepared = Prepared {
        vsock: vm_dir.join("v.sock"),
        vm_dir,
        api_socket: None,
        cgroup: Some(cgroup.clone()),
        command,
        vmm: None,
    };
    let mut vm =
        RunningVm::spawn("hsbx-test".into(), prepared, Arc::clone(&launcher.tenancy)).unwrap();
    vm.teardown().await;
    drop(vm);
    // The sweep skips the cgroups of a live owner, but not this one.
    let kill = cgroup.join("cgroup.kill");
    std::fs::remove_file(&kill).unwrap();
    launcher.sweep_stale();
    assert!(kill.exists(), "the sweep did not kill the cgroup again");
    assert!(!launcher.tenancy.is_empty());
    // A cgroup that is gone leaves the list.
    std::fs::remove_dir_all(&cgroup).unwrap();
    launcher.sweep_stale();
    assert!(launcher.tenancy.is_empty());
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn kill_cgroup_writes_the_kill_file() {
    let dir = temp_dir();
    let cgroup = dir.join("hsbx-x");
    std::fs::create_dir_all(&cgroup).unwrap();
    std::fs::write(cgroup.join("cgroup.kill"), b"").unwrap();
    std::fs::write(cgroup.join("cgroup.events"), b"populated 0\nfrozen 0\n").unwrap();
    kill_cgroup(&cgroup).await;
    assert_eq!(std::fs::read(cgroup.join("cgroup.kill")).unwrap(), b"1");
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
#[ignore = "needs root; the Sandbox (KVM) workflow runs it with sudo"]
async fn root_jailed_launch_links_the_image_and_runs_the_jailer() {
    use std::os::unix::fs::MetadataExt as _;
    // SAFETY: geteuid has no preconditions.
    assert_eq!(unsafe { libc::geteuid() }, 0, "run this test as root");
    let dir = temp_dir();
    let jailer = script(
        &dir,
        "jailer",
        "printf '%s\\n' \"$@\" > jailer-args.txt; exec sleep 60",
    );
    let fc = script(&dir, "firecracker", "exit 0");
    let mut jail = JailerConfig::new(jailer, 12_345, 12_345);
    jail.chroot_base = dir.join("jail");
    jail.cgroup_root = dir.join("cgroup");
    let config = LauncherConfig {
        firecracker_bin: fc,
        image: image(&dir),
        machine: MachineSpec::default(),
        boot: BootMethod::ConfigFile,
        confinement: Confinement::Jailer(jail),
        guest_port: GUEST_AGENT_PORT,
        api_timeout: Duration::from_secs(5),
    };
    let launcher = new_launcher(config).unwrap();
    let vm = launcher.launch().await.unwrap();
    let jail_dir = dir.join("jail/firecracker").join(vm.id());
    let root = jail_dir.join("root");
    assert_eq!(vm.vsock_path(), root.join("v.sock"));
    wait_for(&jail_dir.join("jailer-args.txt")).await;
    let args = std::fs::read_to_string(jail_dir.join("jailer-args.txt")).unwrap();
    assert!(args.lines().any(|l| l == "--cgroup-version"));
    assert!(
        args.ends_with("--\n--config-file\nvm-config.json\n--no-api\n"),
        "{args}"
    );
    let original = std::fs::metadata(dir.join("rootfs.ext4")).unwrap().ino();
    assert_eq!(
        std::fs::metadata(root.join("rootfs.ext4")).unwrap().ino(),
        original
    );
    assert!(root.join("vmlinux").exists());
    assert!(root.join("vm-config.json").exists());
    vm.shutdown().await;
    assert!(!jail_dir.exists());
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_launch_refuses_a_firecracker_with_a_known_escape() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "echo 'Firecracker v1.14.3'");
    let launcher = new_launcher(unjailed(&dir, fc, BootMethod::ConfigFile)).unwrap();
    let err = launcher
        .launch()
        .await
        .map(|_| ())
        .expect_err("old version");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("CVE-2026-5747")),
        "{err:?}"
    );
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_jailer_path_that_runs_firecracker_is_a_config_error() {
    let dir = temp_dir();
    let mut config = jailed(&dir);
    let firecracker = config.firecracker_bin.clone();
    if let Confinement::Jailer(jail) = &mut config.confinement {
        jail.jailer_bin = firecracker;
    }
    let launcher = new_launcher(config).unwrap();
    let err = launcher
        .launch()
        .await
        .map(|_| ())
        .expect_err("the jailer path runs Firecracker");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("Jailer")),
        "{err:?}"
    );
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

/// A launcher for `config`, built as if this process were root. A
/// jailed launcher needs root, and most tests run without it.
fn new_launcher(config: LauncherConfig) -> Result<FirecrackerLauncher, SandboxError> {
    // The jailer of a test uses the cgroup root of its config.
    let mounts = match &config.confinement {
        Confinement::Jailer(jail) => {
            // The root lists the controllers that a host has.
            let controllers = jail.cgroup_root.join("cgroup.controllers");
            if !controllers.exists() {
                std::fs::create_dir_all(&jail.cgroup_root).unwrap();
                std::fs::write(&controllers, "cpuset cpu io memory hugetlb pids\n").unwrap();
            }
            format!("cgroup2 {} cgroup2 rw 0 0\n", jail.cgroup_root.display())
        }
        Confinement::Unjailed { .. } => String::new(),
    };
    // A test cannot make a namespace handle without root.
    FirecrackerLauncher::new_on_host(config, as_root(), &mounts, |_| Ok(()))
}

/// A root worker with no hard rlimit ceiling, so a test does not depend
/// on the limits of the test process.
const fn as_root() -> Worker {
    Worker {
        euid: 0,
        hard: super::super::jailer::HardCeilings {
            nofile: None,
            fsize: None,
        },
    }
}

fn jailed(dir: &Path) -> LauncherConfig {
    let mut jail = JailerConfig::new(script(dir, "jailer", "exec sleep 60"), 12_345, 12_345);
    jail.chroot_base = dir.join("jail");
    jail.cgroup_root = dir.join("cgroup");
    // The root lists the controllers that a host has.
    std::fs::create_dir_all(&jail.cgroup_root).unwrap();
    std::fs::write(
        jail.cgroup_root.join("cgroup.controllers"),
        "cpuset cpu io memory hugetlb pids\n",
    )
    .unwrap();
    LauncherConfig {
        firecracker_bin: script(dir, "firecracker", "exit 0"),
        image: image(dir),
        machine: MachineSpec::default(),
        boot: BootMethod::ConfigFile,
        confinement: Confinement::Jailer(jail),
        guest_port: GUEST_AGENT_PORT,
        api_timeout: Duration::from_secs(5),
    }
}

#[test]
fn a_guest_work_size_below_the_policy_inputs_is_a_config_error() {
    use crate::sandbox::firecracker::backend::{BackendSettings, FirecrackerBackend};
    use crate::sandbox::policy::SandboxPolicy;
    use crate::sandbox::runtime::SandboxRuntime;
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "exit 0");
    let mut config = unjailed(&dir, fc, BootMethod::ConfigFile);
    // The default policy takes 1 MiB of input in up to 64 files.
    config
        .image
        .extra_boot_args
        .push("harvest.work_mib=1".into());
    let launcher = Arc::new(new_launcher(config).unwrap());
    let backend = FirecrackerBackend::new(launcher, BackendSettings::default()).unwrap();
    let err = SandboxRuntime::new(Arc::new(backend), SandboxPolicy::default())
        .expect_err("a 1 MiB work tmpfs");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("/work")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_cgroup_root_without_the_launcher_controllers_is_a_config_error() {
    // The jailer refuses a key whose controller the root does not list.
    let dir = temp_dir();
    let config = jailed(&dir);
    std::fs::create_dir_all(dir.join("cgroup")).unwrap();
    std::fs::write(dir.join("cgroup/cgroup.controllers"), "hugetlb\n").unwrap();
    let err = new_launcher(config).expect_err("no cpu, memory or pids");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("controller")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_guest_memory_that_firecracker_cannot_map_is_a_config_error() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "exit 0");
    let mut config = unjailed(&dir, fc, BootMethod::ConfigFile);
    config.machine.mem_size_mib = u32::MAX;
    let err = new_launcher(config).expect_err("4 PiB of guest memory");
    assert!(matches!(err, SandboxError::Config(_)), "{err:?}");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn an_api_timeout_with_no_bound_keeps_a_finite_launch_budget() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "exit 0");
    let mut config = unjailed(&dir, fc, BootMethod::Api);
    config.api_timeout = Duration::MAX;
    let launcher = new_launcher(config).unwrap();
    assert!(
        launcher.launch_budget() <= 2 * crate::sandbox::MAX_TIMEOUT,
        "{:?}",
        launcher.launch_budget()
    );
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_jail_base_on_a_nodev_or_noexec_mount_is_a_config_error() {
    let base = Path::new("/srv/jail");
    for flags in [libc::ST_NODEV, libc::ST_NOEXEC] {
        assert!(matches!(
            check_mount_flags(base, flags, true),
            Err(SandboxError::Config(_))
        ));
    }
    // An unjailed launcher runs no device node from its root.
    check_mount_flags(base, libc::ST_NODEV, false).unwrap();
    assert!(check_mount_flags(base, libc::ST_NOEXEC, false).is_err());
    check_mount_flags(base, libc::ST_NOSUID, true).unwrap();
}

#[test]
fn the_launcher_reports_the_memory_a_run_can_use() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "exit 0");
    let mut config = unjailed(&dir, fc, BootMethod::ConfigFile);
    config.machine = MachineSpec {
        vcpu_count: 1,
        mem_size_mib: 512,
    };
    let launcher = new_launcher(config).unwrap();
    assert_eq!(launcher.memory_capacity(), Some(384 << 20));
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_machine_outside_the_firecracker_range_is_a_config_error() {
    let dir = temp_dir();
    for machine in [
        MachineSpec {
            vcpu_count: 0,
            mem_size_mib: 512,
        },
        MachineSpec {
            vcpu_count: 33,
            mem_size_mib: 512,
        },
        MachineSpec {
            vcpu_count: 1,
            mem_size_mib: 0,
        },
        // The guest kernel and agent keep this much, so a run gets none.
        MachineSpec {
            vcpu_count: 1,
            mem_size_mib: super::super::config::GUEST_MEMORY_RESERVE_MIB,
        },
    ] {
        let fc = script(&dir, "firecracker", "exit 0");
        let mut config = unjailed(&dir, fc, BootMethod::ConfigFile);
        config.machine = machine;
        let err = new_launcher(config).expect_err("bad machine");
        assert!(matches!(err, SandboxError::Config(_)), "{err:?}");
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_firecracker_name_that_the_jail_root_holds_is_a_config_error() {
    // The jailer copies the binary to `<chroot>/<file name>`, over the
    // kernel, the root file system or a directory of its own.
    for name in ["vmlinux", "rootfs.ext4", "vm-config.json", "dev", "run"] {
        let dir = temp_dir();
        let bin = dir.join("bin");
        std::fs::create_dir(&bin).unwrap();
        let mut config = jailed(&dir);
        config.firecracker_bin = script(&bin, name, "exit 0");
        let err = new_launcher(config).expect_err("a colliding name");
        assert!(
            matches!(err, SandboxError::Config(ref m) if m.contains("jail root")),
            "{name}: {err:?}"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn an_oversized_vmm_binary_is_a_config_error_and_is_not_copied() {
    let dir = temp_dir();
    // A path that names another large file, such as an image.
    let big = dir.join("firecracker");
    let file = std::fs::File::create(&big).unwrap();
    file.set_len(MAX_VMM_BINARY_BYTES + 1).unwrap();
    drop(file);
    std::fs::set_permissions(&big, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let refused = |err: &SandboxError| matches!(err, SandboxError::Config(m) if m.contains("bytes") && m.contains("binary"));
    match new_launcher(unjailed(&dir, big, BootMethod::ConfigFile)) {
        Err(err) => assert!(refused(&err), "{err:?}"),
        Ok(launcher) => {
            let err = launcher.check_versions().await.map(|_| ()).unwrap_err();
            assert!(refused(&err), "{err:?}");
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_vmm_binary_that_grows_past_the_bound_is_refused_at_the_check() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "echo 'Firecracker v1.17.0'");
    let launcher = new_launcher(unjailed(&dir, fc.clone(), BootMethod::ConfigFile)).unwrap();
    // A deploy puts a large file at the path after the launcher starts.
    std::fs::OpenOptions::new()
        .write(true)
        .open(&fc)
        .unwrap()
        .set_len(MAX_VMM_BINARY_BYTES + 1)
        .unwrap();
    let err = launcher.check_versions().await.map(|_| ()).unwrap_err();
    assert!(
        matches!(&err, SandboxError::Config(m) if m.contains("bytes") && m.contains("binary")),
        "{err:?}"
    );
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_vmm_file_limit_above_the_worker_hard_limit_is_a_config_error() {
    // Without CAP_SYS_RESOURCE, the jailer cannot raise the hard limit
    // that it inherits, so each launch would fail.
    let dir = temp_dir();
    let worker = Worker {
        euid: 0,
        hard: super::super::jailer::HardCeilings {
            nofile: Some(1024),
            fsize: None,
        },
    };
    // The jailer sets 2048 files when the config gives no limit.
    for limit in [Some(1025), None] {
        let mut config = jailed(&dir);
        let mounts = match &mut config.confinement {
            Confinement::Jailer(jail) => {
                jail.nofile_limit = limit;
                format!("cgroup2 {} cgroup2 rw 0 0\n", jail.cgroup_root.display())
            }
            Confinement::Unjailed { .. } => unreachable!(),
        };
        let err = FirecrackerLauncher::new_on_host(config, worker, &mounts, |_| Ok(()))
            .map(|_| ())
            .expect_err("the jailer cannot raise its hard limit");
        assert!(
            matches!(&err, SandboxError::Config(m) if m.contains("no-file") && m.contains("hard")),
            "{limit:?}: {err:?}"
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_sentinel_jail_identity_is_a_config_error() {
    // `u32::MAX` is `(uid_t)-1`, which setuid and setgid refuse.
    for (uid, gid) in [(u32::MAX, 12_345), (12_345, u32::MAX)] {
        let dir = temp_dir();
        let mut config = jailed(&dir);
        if let Confinement::Jailer(jail) = &mut config.confinement {
            jail.uid = uid;
            jail.gid = gid;
        }
        let err = new_launcher(config).expect_err("sentinel jail identity");
        assert!(
            matches!(err, SandboxError::Config(ref m) if m.contains("u32::MAX")),
            "{err:?}"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn a_root_jail_identity_is_a_config_error() {
    for (uid, gid) in [(0, 12_345), (12_345, 0)] {
        let dir = temp_dir();
        let mut config = jailed(&dir);
        if let Confinement::Jailer(jail) = &mut config.confinement {
            jail.uid = uid;
            jail.gid = gid;
        }
        let err = new_launcher(config).expect_err("root jail identity");
        assert!(
            matches!(err, SandboxError::Config(ref m) if m.contains("root")),
            "{err:?}"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn a_shared_image_in_a_directory_that_others_can_write_is_a_config_error() {
    let dir = temp_dir();
    let config = jailed(&dir);
    let parent = config.image.rootfs.parent().unwrap().to_path_buf();
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o777)).unwrap();
    let err = new_launcher(config.clone()).expect_err("writable parent");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("write")),
        "{err:?}"
    );
    // A sticky directory, such as /tmp, keeps each entry to its owner.
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o1777)).unwrap();
    new_launcher(config).unwrap();
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_shared_image_behind_a_symbolic_link_is_a_config_error() {
    let dir = temp_dir();
    let mut config = jailed(&dir);
    let link = dir.join("rootfs-link.ext4");
    std::os::unix::fs::symlink(&config.image.rootfs, &link).unwrap();
    config.image.rootfs = link;
    let err = new_launcher(config).expect_err("symlink");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("symbolic link")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_launcher_binary_that_others_can_change_is_a_config_error() {
    let dir = temp_dir();
    let config = jailed(&dir);
    let Confinement::Jailer(jail) = &config.confinement else {
        unreachable!("a jailed config");
    };
    let jailer_bin = jail.jailer_bin.clone();
    let link = dir.join("bin-link");
    for bin in [config.firecracker_bin.clone(), jailer_bin] {
        let name = bin.file_name().unwrap().to_str().unwrap().to_owned();
        let set = |config: &mut LauncherConfig, path: PathBuf| match &mut config.confinement {
            Confinement::Jailer(jail) if name == "jailer" => jail.jailer_bin = path,
            _ => config.firecracker_bin = path,
        };
        // The launcher runs each binary as root, before the jailer
        // drops to the jail uid.
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o757)).unwrap();
        let err = new_launcher(config.clone()).expect_err("writable binary");
        assert!(
            matches!(err, SandboxError::Config(ref m) if m.contains(&name)),
            "{name}: {err:?}"
        );
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        let _ = std::fs::remove_file(&link);
        std::os::unix::fs::symlink(&bin, &link).unwrap();
        let mut linked = config.clone();
        set(&mut linked, link.clone());
        let err = new_launcher(linked).expect_err("linked binary");
        assert!(
            matches!(err, SandboxError::Config(ref m) if m.contains("symbolic link")),
            "{name}: {err:?}"
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_launch_dropped_while_it_links_the_image_leaves_no_jail() {
    let dir = temp_dir();
    let launcher = new_launcher(jailed(&dir)).unwrap();
    let vm_root = dir.join("jail/firecracker");
    // The pinned image and the checked binaries are not jails.
    let pinned = vm_root.join(format!("hsbx-{}-image", launcher.owner()));
    let jails = || -> Vec<PathBuf> {
        std::fs::read_dir(&vm_root)
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.is_dir() && *path != pinned)
            .filter(|path| !path.to_string_lossy().ends_with(VMM_COPIES_SUFFIX))
            .collect()
    };
    // Poll once at a time. The link step is the first wait after the
    // jail exists, so the launch usually stops there. The link task can
    // end before its first poll, and then one poll runs the whole
    // launch. That attempt leaves no jail, and the test tries again.
    // A busy runner can end many attempts that way, so the bound is wide.
    let mut caught = None;
    for _ in 0..200 {
        let mut launch = launcher.launch();
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut pending = true;
        while pending && jails().is_empty() {
            assert!(Instant::now() < deadline, "the launch never made a jail");
            pending = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(launch.as_mut().poll(cx).is_pending())
            })
            .await;
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        if pending {
            caught = Some(launch);
            break;
        }
        assert!(jails().is_empty(), "an ended launch left {:?}", jails());
    }
    let launch = caught.expect("each launch ended before it made a jail");
    drop(launch);
    // The link task can still run after the drop.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !jails().is_empty() {
        assert!(Instant::now() < deadline, "the jail stayed: {:?}", jails());
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_jail_path_that_others_can_change_is_a_config_error() {
    let dir = temp_dir();
    let open = dir.join("open");
    std::fs::create_dir_all(&open).unwrap();
    std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o777)).unwrap();
    let with = |change: &dyn Fn(&mut JailerConfig)| {
        let mut config = jailed(&dir);
        if let Confinement::Jailer(jail) = &mut config.confinement {
            change(jail);
        }
        new_launcher(config)
    };
    let refused = |result: Result<FirecrackerLauncher, SandboxError>, what: &str| {
        let err = result.expect_err(what);
        assert!(
            matches!(err, SandboxError::Config(ref m) if m.contains(what)),
            "{what}: {err:?}"
        );
    };
    // The root jailer builds each jail under the chroot base.
    refused(with(&|jail| jail.chroot_base = open.join("jail")), "open");
    // An escaped VMM must stay in the empty network namespace.
    let netns = open.join("vm1");
    std::fs::write(&netns, b"").unwrap();
    std::fs::set_permissions(&netns, std::fs::Permissions::from_mode(0o444)).unwrap();
    refused(with(&|jail| jail.netns = Some(netns.clone())), "open");
    std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o755)).unwrap();
    with(&|jail| jail.netns = Some(netns.clone())).unwrap();
    let link = dir.join("netns-link");
    std::os::unix::fs::symlink(&netns, &link).unwrap();
    refused(
        with(&|jail| jail.netns = Some(link.clone())),
        "symbolic link",
    );
    refused(
        with(&|jail| jail.netns = Some(dir.join("missing"))),
        "missing",
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_relative_launcher_path_is_a_config_error() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "exit 0");
    // A relative path under the git-ignored target directory.
    let relative = PathBuf::from(format!("target/hl-rel-{}", uuid::Uuid::new_v4().simple()));
    let mut config = unjailed(&dir, fc.clone(), BootMethod::ConfigFile);
    config.confinement = Confinement::Unjailed {
        work_root: relative.clone(),
    };
    let result = new_launcher(config).map(|_| ());
    let _ = std::fs::remove_dir_all(&relative);
    let err = result.expect_err("a relative work root");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("absolute")),
        "{err:?}"
    );
    let mut config = unjailed(&dir, fc, BootMethod::ConfigFile);
    config.image.kernel = PathBuf::from("vmlinux");
    let err = new_launcher(config)
        .map(|_| ())
        .expect_err("a relative kernel");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("absolute")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_launcher_path_that_is_not_utf8_is_a_config_error() {
    use std::os::unix::ffi::OsStrExt as _;
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "exit 0");
    let mut config = unjailed(&dir, fc, BootMethod::ConfigFile);
    // Firecracker takes each path as a JSON string, so a lossy
    // conversion would name another file.
    let kernel = dir.join(std::ffi::OsStr::from_bytes(b"vmlinux-\xff"));
    std::fs::copy(&config.image.kernel, &kernel).unwrap();
    config.image.kernel = kernel;
    let err = new_launcher(config)
        .map(|_| ())
        .expect_err("a kernel path that is not UTF-8");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("UTF-8")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn the_wildcard_vsock_port_is_a_config_error() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "exit 0");
    let mut config = unjailed(&dir, fc, BootMethod::ConfigFile);
    config.guest_port = u32::MAX;
    let err = new_launcher(config).expect_err("VMADDR_PORT_ANY");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("port")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_zero_api_timeout_is_a_config_error() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "exit 0");
    let mut config = unjailed(&dir, fc, BootMethod::Api);
    config.api_timeout = Duration::ZERO;
    let err = new_launcher(config.clone()).expect_err("zero API timeout");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("API timeout")),
        "{err:?}"
    );
    // A config-file boot never calls the API.
    config.boot = BootMethod::ConfigFile;
    new_launcher(config).unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn an_extra_cgroup_that_replaces_a_launcher_limit_is_a_config_error() {
    let dir = temp_dir();
    let mut config = jailed(&dir);
    if let Confinement::Jailer(jailer) = &mut config.confinement {
        jailer.extra_cgroups.push(("pids.max".into(), "max".into()));
    }
    let err = new_launcher(config).expect_err("a replaced limit");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("pids.max")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_cgroup_root_that_the_jailer_does_not_use_is_a_config_error() {
    let dir = temp_dir();
    let err = FirecrackerLauncher::new_on_host(
        jailed(&dir),
        as_root(),
        "cgroup2 /sys/fs/cgroup cgroup2 rw 0 0\n",
        |_| Ok(()),
    )
    .expect_err("another cgroup root");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("cgroup")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn only_a_network_namespace_handle_passes_the_netns_check() {
    check_netns(Path::new("/proc/self/ns/net")).unwrap();
    let dir = temp_dir();
    let file = dir.join("netns-file");
    std::fs::write(&file, b"").unwrap();
    for path in [
        Path::new("/proc/self/ns/mnt"),
        file.as_path(),
        &dir.join("missing"),
    ] {
        let err = check_netns(path).expect_err("not a network namespace");
        assert!(
            matches!(err, SandboxError::Config(ref m) if m.contains("network namespace")),
            "{}: {err:?}",
            path.display()
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_netns_that_is_not_a_namespace_is_a_config_error() {
    let dir = temp_dir();
    let mut config = jailed(&dir);
    let file = dir.join("netns-file");
    std::fs::write(&file, b"").unwrap();
    let mounts = match &mut config.confinement {
        Confinement::Jailer(jail) => {
            jail.netns = Some(file);
            format!("cgroup2 {} cgroup2 rw 0 0\n", jail.cgroup_root.display())
        }
        Confinement::Unjailed { .. } => unreachable!(),
    };
    // The jailer joins it with setns, so a plain file fails each launch.
    let err = FirecrackerLauncher::new_on_host(config, as_root(), &mounts, check_netns)
        .expect_err("a plain file");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("network namespace")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

/// When set, a umask test runs in this directory. Its parent run sets the
/// variable and the umask.
const UMASK_CHILD: &str = "HARVEST_TEST_UMASK_CHILD";

/// Run the test `name` again in a child under `umask`, and return `None`.
/// In that child, return the directory of the test. The umask is per
/// process, so only a child can change it.
fn in_child_with_umask(umask: &str, name: &str) -> Option<PathBuf> {
    if let Some(dir) = std::env::var_os(UMASK_CHILD) {
        return Some(PathBuf::from(dir));
    }
    let dir = temp_dir();
    let status = std::process::Command::new("sh")
        .arg("-c")
        .arg(format!("umask {umask} && exec \"$0\" \"$@\""))
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", name])
        .env(UMASK_CHILD, &dir)
        .status()
        .unwrap();
    assert!(status.success(), "{status}");
    std::fs::remove_dir_all(dir).unwrap();
    None
}

#[test]
fn copies_keep_their_mode_under_a_strict_umask() {
    let Some(dir) = in_child_with_umask(
        "077",
        "sandbox::firecracker::launcher::tests::copies_keep_their_mode_under_a_strict_umask",
    ) else {
        return;
    };
    let fc = script(&dir, "firecracker", "exit 0");
    let ids = [file_id(&fc).unwrap()];
    let copies = copy_binaries(&dir.join("copies"), &[("firecracker", fc)], &ids).unwrap();
    // The jail uid runs the jailer's copy, which keeps this mode.
    let mode = std::fs::metadata(&copies[0]).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o555, "{mode:o}");
}

#[test]
fn the_vm_config_is_readable_under_a_strict_umask() {
    let Some(dir) = in_child_with_umask(
        "077",
        "sandbox::firecracker::launcher::tests::the_vm_config_is_readable_under_a_strict_umask",
    ) else {
        return;
    };
    let document = vm_config(
        &image(&dir),
        MachineSpec::default(),
        &VmPaths::jailed(),
        GUEST_AGENT_PORT,
    );
    let path = dir.join(CONFIG_FILE);
    write_config(&path, &document).unwrap();
    // The jailed Firecracker reads the file as the jail uid.
    let mode = std::fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o644, "{mode:o}");
}

#[test]
fn a_new_vm_root_ignores_a_permissive_umask() {
    let Some(dir) = in_child_with_umask(
        "002",
        "sandbox::firecracker::launcher::tests::a_new_vm_root_ignores_a_permissive_umask",
    ) else {
        return;
    };
    let config = jailed(&dir);
    // Only the VM root may come from the umask, so the files lose group
    // write.
    for entry in std::fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        let mut perms = std::fs::metadata(&path).unwrap().permissions();
        perms.set_mode(perms.mode() & !0o022);
        std::fs::set_permissions(&path, perms).unwrap();
    }
    drop(new_launcher(config).unwrap());
    let mode = std::fs::metadata(dir.join("jail/firecracker"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o022, 0, "{mode:o}");
}

#[test]
fn a_jailed_launcher_needs_root() {
    let dir = temp_dir();
    let mut config = jailed(&dir);
    let mounts = match &mut config.confinement {
        Confinement::Jailer(jail) => {
            // A limit above the hard limit of a non-root worker does not
            // hide the real cause.
            jail.nofile_limit = Some(4096);
            format!("cgroup2 {} cgroup2 rw 0 0\n", jail.cgroup_root.display())
        }
        Confinement::Unjailed { .. } => unreachable!(),
    };
    let worker = Worker {
        euid: 1000,
        hard: super::super::jailer::HardCeilings {
            nofile: Some(1024),
            fsize: None,
        },
    };
    let err = FirecrackerLauncher::new_on_host(config, worker, &mounts, |_| Ok(()))
        .expect_err("the jailer needs root");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("needs root")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_shared_image_that_the_jail_cannot_read_is_a_config_error() {
    let dir = temp_dir();
    let config = jailed(&dir);
    std::fs::set_permissions(&config.image.rootfs, std::fs::Permissions::from_mode(0o600)).unwrap();
    let err = new_launcher(config).expect_err("unreadable image");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("read")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

/// The jail group may read a 0640 image file of its group. Only root
/// can give the file to that group.
#[test]
#[ignore = "needs root; the Sandbox (KVM) workflow runs it with sudo"]
fn root_a_shared_image_that_the_jail_group_can_read_is_accepted() {
    // SAFETY: geteuid has no preconditions.
    assert_eq!(unsafe { libc::geteuid() }, 0, "run this test as root");
    let dir = temp_dir();
    let config = jailed(&dir);
    std::os::unix::fs::chown(&config.image.rootfs, None, Some(12_345)).unwrap();
    std::fs::set_permissions(&config.image.rootfs, std::fs::Permissions::from_mode(0o640)).unwrap();
    new_launcher(config).unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_shared_image_that_others_can_write_is_a_config_error() {
    let dir = temp_dir();
    let config = jailed(&dir);
    std::fs::set_permissions(&config.image.rootfs, std::fs::Permissions::from_mode(0o666)).unwrap();
    let err = new_launcher(config).expect_err("writable image");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("rootfs.ext4")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_vm_root_that_others_can_write_is_a_config_error() {
    let dir = temp_dir();
    let config = jailed(&dir);
    // A sticky ancestor that all can write, such as /tmp, stays allowed.
    let base = dir.join("jail");
    std::fs::create_dir_all(base.join("firecracker")).unwrap();
    std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o1777)).unwrap();
    drop(new_launcher(config.clone()).unwrap());
    // A local user could add a fake VM directory to the root itself.
    // The sweep would then kill the cgroup of that name.
    std::fs::set_permissions(
        base.join("firecracker"),
        std::fs::Permissions::from_mode(0o1777),
    )
    .unwrap();
    let err = new_launcher(config).expect_err("a VM root that others can write");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("group or others")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn an_image_on_another_file_system_is_a_config_error() {
    use std::os::unix::fs::MetadataExt as _;
    let dir = temp_dir();
    let mut config = jailed(&dir);
    // tmpfs at /dev/shm is a file system of its own on Linux.
    let other = Path::new("/dev/shm");
    let same_fs = std::fs::metadata(other)
        .is_ok_and(|meta| meta.dev() == std::fs::metadata(&dir).unwrap().dev());
    if !other.is_dir() || same_fs {
        std::fs::remove_dir_all(dir).unwrap();
        return;
    }
    let kernel = other.join(format!("hl-vmlinux-{}", uuid::Uuid::new_v4().simple()));
    std::fs::copy(&config.image.kernel, &kernel).unwrap();
    std::fs::set_permissions(&kernel, std::fs::Permissions::from_mode(0o644)).unwrap();
    config.image.kernel = kernel.clone();
    let result = new_launcher(config);
    let _ = std::fs::remove_file(&kernel);
    let err = result.expect_err("a kernel on another file system");
    assert!(
        matches!(err, SandboxError::Config(ref m) if m.contains("file system")),
        "{err:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn the_sweep_kills_the_cgroups_of_dead_owners() {
    let dir = temp_dir();
    let config = jailed(&dir);
    let Confinement::Jailer(jail) = &config.confinement else {
        unreachable!("a jailed config");
    };
    let parent = jail.cgroup_root.join(&jail.cgroup_parent);
    let dead = parent.join(format!("hsbx-deadbeef-{}", "d".repeat(16)));
    std::fs::create_dir_all(&dead).unwrap();
    std::fs::write(dead.join("cgroup.kill"), b"").unwrap();
    std::fs::write(dead.join("cgroup.events"), b"populated 0\n").unwrap();
    let launcher = new_launcher(config).unwrap();
    // The dead owner left its lease under this VM root.
    std::fs::write(launcher.vm_root().join("hsbx-deadbeef.lease"), b"").unwrap();
    let mine = parent.join(format!("hsbx-{}-{}", launcher.owner(), "e".repeat(16)));
    std::fs::create_dir_all(&mine).unwrap();
    std::fs::write(mine.join("cgroup.kill"), b"").unwrap();
    launcher.sweep_stale();
    assert_eq!(std::fs::read(dead.join("cgroup.kill")).unwrap(), b"1");
    assert_eq!(
        std::fs::read(mine.join("cgroup.kill")).unwrap(),
        b"",
        "a live owner keeps its cgroups"
    );
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

/// The cgroup parent of the jailed test config in `dir`.
fn cgroup_parent(config: &LauncherConfig) -> PathBuf {
    let Confinement::Jailer(jail) = &config.confinement else {
        unreachable!("a jailed config");
    };
    jail.cgroup_root.join(&jail.cgroup_parent)
}

/// A fake cgroup of `owner` in `parent`, with an empty kill file.
fn fake_cgroup(parent: &Path, owner: &str, tag: char) -> PathBuf {
    let cgroup = parent.join(format!("hsbx-{owner}-{}", tag.to_string().repeat(16)));
    std::fs::create_dir_all(&cgroup).unwrap();
    std::fs::write(cgroup.join("cgroup.kill"), b"").unwrap();
    std::fs::write(cgroup.join("cgroup.events"), b"populated 0\n").unwrap();
    cgroup
}

#[test]
fn the_sweep_leaves_the_cgroups_of_a_launcher_with_another_vm_root() {
    let dir = temp_dir();
    let config = jailed(&dir);
    // Another launcher shares the cgroup parent, but its lease is under
    // another VM root.
    let other = fake_cgroup(&cgroup_parent(&config), "0badf00d", 'a');
    let launcher = new_launcher(config).unwrap();
    launcher.sweep_stale();
    assert_eq!(
        std::fs::read(other.join("cgroup.kill")).unwrap(),
        b"",
        "the sweep killed a cgroup of another VM root"
    );
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_vm_directory_that_teardown_cannot_remove_is_tried_again() {
    let dir = temp_dir();
    let launcher = new_launcher(jailed(&dir)).unwrap();
    // A file in place of the VM directory makes the removal fail.
    let vm_dir = launcher.vm_root().join(new_vm_id(launcher.owner()));
    std::fs::write(&vm_dir, b"").unwrap();
    let mut command = tokio::process::Command::new("sleep");
    command.arg("30");
    let prepared = Prepared {
        vsock: dir.join("v.sock"),
        vm_dir: vm_dir.clone(),
        api_socket: None,
        cgroup: None,
        command,
        vmm: None,
    };
    let mut vm =
        RunningVm::spawn("hsbx-test".into(), prepared, Arc::clone(&launcher.tenancy)).unwrap();
    vm.teardown().await;
    drop(vm);
    // The sweep skips the VMs of a live owner, so only the launcher
    // can try the directory again.
    std::fs::remove_file(&vm_dir).unwrap();
    std::fs::create_dir(&vm_dir).unwrap();
    std::fs::write(vm_dir.join("file"), b"left").unwrap();
    launcher.sweep_stale();
    assert!(
        !vm_dir.exists(),
        "the launcher did not try the directory again"
    );
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Make the removal of `dir` fail, then let a sweep try it again.
/// Return whether the sweep removed it.
fn swept_again(launcher: &FirecrackerLauncher, dir: &Path, drop_owner: impl FnOnce()) -> bool {
    // A file in place of the directory makes the removal fail.
    std::fs::write(dir, b"").unwrap();
    drop_owner();
    std::fs::remove_file(dir).unwrap();
    std::fs::create_dir(dir).unwrap();
    std::fs::write(dir.join("file"), b"left").unwrap();
    launcher.sweep_stale();
    !dir.exists()
}

#[test]
fn vmm_copies_that_cannot_be_removed_are_tried_again() {
    let dir = temp_dir();
    let launcher = new_launcher(jailed(&dir)).unwrap();
    let copies = launcher.vm_root().join(format!(
        "{}{VMM_COPIES_SUFFIX}",
        new_vm_id(launcher.owner())
    ));
    let vmm = CheckedVmm {
        dir: copies.clone(),
        firecracker: PathBuf::new(),
        jailer: None,
        version: (1, 15, 0),
        sources: Vec::new(),
        tenancy: Arc::clone(&launcher.tenancy),
    };
    // The sweep skips the directories of a live owner.
    assert!(
        swept_again(&launcher, &copies, || drop(vmm)),
        "the launcher did not try the copies again"
    );
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn the_vm_directory_of_a_failed_spawn_is_tried_again() {
    let dir = temp_dir();
    let launcher = new_launcher(jailed(&dir)).unwrap();
    let vm_dir = launcher.vm_root().join(new_vm_id(launcher.owner()));
    let swept = swept_again(&launcher, &vm_dir, || {
        let prepared = Prepared {
            vsock: dir.join("v.sock"),
            vm_dir: vm_dir.clone(),
            api_socket: None,
            cgroup: None,
            command: tokio::process::Command::new(dir.join("missing")),
            vmm: None,
        };
        let spawned = RunningVm::spawn("hsbx-test".into(), prepared, Arc::clone(&launcher.tenancy));
        assert!(spawned.is_err(), "a missing VMM must not start");
    });
    assert!(swept, "the launcher did not try the directory again");
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn an_abandoned_jail_that_cannot_be_removed_is_tried_again() {
    let dir = temp_dir();
    let launcher = new_launcher(jailed(&dir)).unwrap();
    let jail = launcher.vm_root().join(new_vm_id(launcher.owner()));
    let guard = JailGuard::new(jail.clone(), Arc::clone(&launcher.tenancy));
    assert!(
        swept_again(&launcher, &jail, || drop(guard)),
        "the launcher did not try the jail again"
    );
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Whether the process `pid` runs. A zombie is dead.
fn is_alive(pid: i32) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
        stat.rsplit_once(") ")
            .is_some_and(|(_, rest)| !rest.starts_with('Z') && !rest.starts_with('X'))
    })
}

#[tokio::test]
async fn an_unjailed_teardown_kills_each_process_of_the_vmm_group() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "exit 0");
    let launcher = new_launcher(unjailed(&dir, fc, BootMethod::ConfigFile)).unwrap();
    let vm_dir = dir.join("vm");
    std::fs::create_dir_all(&vm_dir).unwrap();
    // A wrapper starts a helper in its group, then exits.
    let pid_file = dir.join("helper.pid");
    let mut command = tokio::process::Command::new("sh");
    command
        .arg("-c")
        .arg(format!("sleep 30 & echo $! > {}", pid_file.display()));
    let prepared = Prepared {
        vsock: vm_dir.join("v.sock"),
        vm_dir,
        api_socket: None,
        cgroup: None,
        command,
        vmm: None,
    };
    let mut vm =
        RunningVm::spawn("hsbx-test".into(), prepared, Arc::clone(&launcher.tenancy)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while vm.exit_status().is_none() {
        assert!(Instant::now() < deadline, "the wrapper did not exit");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let helper: i32 = std::fs::read_to_string(&pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(is_alive(helper), "the helper must outlive the wrapper");
    vm.teardown().await;
    let deadline = Instant::now() + Duration::from_secs(2);
    while is_alive(helper) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        !is_alive(helper),
        "the teardown left a process of the VMM group"
    );
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_vmm_file_limit_too_small_is_a_config_error() {
    let dir = temp_dir();
    let with_limit = |limit: Option<u64>| {
        let mut config = jailed(&dir);
        let Confinement::Jailer(jail) = &mut config.confinement else {
            unreachable!("a jailed config");
        };
        jail.nofile_limit = limit;
        config
    };
    // The VMM could not open its image, its sockets or its vCPUs.
    for limit in [0, super::super::jailer::MIN_NOFILE_LIMIT - 1] {
        let err = new_launcher(with_limit(Some(limit))).expect_err("too few files");
        assert!(
            matches!(err, SandboxError::Config(ref m) if m.contains("no-file")),
            "{limit}: {err:?}"
        );
    }
    drop(new_launcher(with_limit(Some(super::super::jailer::MIN_NOFILE_LIMIT))).unwrap());
    drop(new_launcher(with_limit(None)).unwrap());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_vmm_file_limit_above_the_host_ceiling_is_a_config_error() {
    let dir = temp_dir();
    let with_limit = |limit: u64| {
        let mut config = jailed(&dir);
        let Confinement::Jailer(jail) = &mut config.confinement else {
            unreachable!("a jailed config");
        };
        jail.nofile_limit = Some(limit);
        config
    };
    // Linux refuses an `RLIMIT_NOFILE` above `fs.nr_open`, even to root.
    let nr_open: u64 = std::fs::read_to_string("/proc/sys/fs/nr_open")
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    for limit in [nr_open + 1, u64::MAX] {
        let err = new_launcher(with_limit(limit)).expect_err("over fs.nr_open");
        assert!(
            matches!(err, SandboxError::Config(ref m) if m.contains("nr_open")),
            "{limit}: {err:?}"
        );
    }
    drop(new_launcher(with_limit(nr_open)).unwrap());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_cgroup_scan_that_fails_keeps_the_dead_leases() {
    let dir = temp_dir();
    let config = jailed(&dir);
    let parent = cgroup_parent(&config);
    let launcher = new_launcher(config).unwrap();
    let lease = launcher.vm_root().join("hsbx-deadbeef.lease");
    std::fs::write(&lease, b"").unwrap();
    // A file in place of the cgroup parent makes the scan fail.
    let _ = std::fs::remove_dir_all(&parent);
    std::fs::create_dir_all(parent.parent().unwrap()).unwrap();
    std::fs::write(&parent, b"").unwrap();
    launcher.sweep_stale();
    assert!(lease.exists(), "a failed scan dropped a dead lease");
    // A cgroup parent that is absent holds no cgroup.
    std::fs::remove_file(&parent).unwrap();
    launcher.sweep_stale();
    assert!(!lease.exists(), "the sweep kept the lease of a dead owner");
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_dead_lease_stays_until_its_cgroups_are_gone() {
    let dir = temp_dir();
    let config = jailed(&dir);
    let dead = fake_cgroup(&cgroup_parent(&config), "deadbeef", 'b');
    let launcher = new_launcher(config).unwrap();
    let lease = launcher.vm_root().join("hsbx-deadbeef.lease");
    std::fs::write(&lease, b"").unwrap();
    launcher.sweep_stale();
    assert_eq!(std::fs::read(dead.join("cgroup.kill")).unwrap(), b"1");
    assert!(lease.exists(), "the lease went before its cgroup");
    std::fs::remove_dir_all(&dead).unwrap();
    launcher.sweep_stale();
    assert!(!lease.exists(), "the sweep kept the lease of a dead owner");
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_launcher_dropped_with_leftover_cgroups_keeps_its_lease() {
    let dir = temp_dir();
    let config = jailed(&dir);
    let parent = cgroup_parent(&config);
    let launcher = new_launcher(config).unwrap();
    let left = fake_cgroup(&parent, launcher.owner(), 'c');
    launcher.tenancy.keep_if_left(&left);
    let lease = launcher.lease_path().to_path_buf();
    drop(launcher);
    assert!(lease.exists(), "the lease went before a leftover cgroup");
    // The next launcher sees a dead owner and kills its cgroup.
    std::fs::write(left.join("cgroup.kill"), b"").unwrap();
    let sweeper = new_launcher(jailed(&dir)).unwrap();
    sweeper.sweep_stale();
    assert_eq!(std::fs::read(left.join("cgroup.kill")).unwrap(), b"1");
    drop(sweeper);
    std::fs::remove_dir_all(dir).unwrap();
}

/// A fork of another thread copies the descriptor of a lease until the child
/// calls `exec`. The copy must not keep the lock of a dropped owner.
#[test]
fn a_copied_descriptor_does_not_keep_a_dropped_lease_locked() {
    let dir = temp_dir();
    let config = jailed(&dir);
    let parent = cgroup_parent(&config);
    let launcher = new_launcher(config).unwrap();
    let left = fake_cgroup(&parent, launcher.owner(), 'e');
    launcher.tenancy.keep_if_left(&left);
    let copy = launcher.tenancy.lease.lock.copy();
    let other = new_launcher(jailed(&dir)).unwrap();
    std::fs::write(left.join("cgroup.kill"), b"").unwrap();
    other.sweep_stale();
    assert_eq!(
        std::fs::read(left.join("cgroup.kill")).unwrap(),
        b"",
        "the sweep killed the cgroup of a live owner"
    );
    drop(launcher);
    // The drop also kills the cgroup, so clear the mark of that kill.
    std::fs::write(left.join("cgroup.kill"), b"").unwrap();
    other.sweep_stale();
    assert_eq!(
        std::fs::read(left.join("cgroup.kill")).unwrap(),
        b"1",
        "the copy kept the lock"
    );
    drop((copy, other));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_cgroup_that_cannot_be_checked_is_kept() {
    let dir = temp_dir();
    let launcher = new_launcher(jailed(&dir)).unwrap();
    // A path below a file cannot be checked, so it may still be there.
    let file = dir.join("file");
    std::fs::write(&file, b"").unwrap();
    let unknown = file.join("cgroup");
    launcher.tenancy.keep_if_left(&unknown);
    assert!(!launcher.tenancy.is_empty(), "the cgroup was not kept");
    launcher.tenancy.retry();
    assert!(!launcher.tenancy.is_empty(), "the retry dropped the cgroup");
    let lease = launcher.lease_path().to_path_buf();
    drop(launcher);
    assert!(lease.exists(), "the lease went before the cgroup");
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_vm_that_outlives_its_launcher_keeps_the_lease() {
    let dir = temp_dir();
    let config = jailed(&dir);
    let parent = cgroup_parent(&config);
    let launcher = new_launcher(config).unwrap();
    // A fake cgroup holds files, so its removal fails.
    let left = fake_cgroup(&parent, launcher.owner(), 'd');
    let vm_dir = dir.join("vm");
    std::fs::create_dir_all(&vm_dir).unwrap();
    let mut command = tokio::process::Command::new("sleep");
    command.arg("30");
    let prepared = Prepared {
        vsock: vm_dir.join("v.sock"),
        vm_dir,
        api_socket: None,
        cgroup: Some(left.clone()),
        command,
        vmm: None,
    };
    let mut vm =
        RunningVm::spawn("hsbx-test".into(), prepared, Arc::clone(&launcher.tenancy)).unwrap();
    let lease = launcher.lease_path().to_path_buf();
    // A detached teardown can run after the launcher is gone.
    drop(launcher);
    assert!(
        lease.exists(),
        "the launcher removed the lease of a live VM"
    );
    vm.teardown().await;
    drop(vm);
    assert!(lease.exists(), "the lease went before a leftover cgroup");
    // The next launcher sees a dead owner and kills its cgroup.
    std::fs::write(left.join("cgroup.kill"), b"").unwrap();
    let sweeper = new_launcher(jailed(&dir)).unwrap();
    sweeper.sweep_stale();
    assert_eq!(std::fs::read(left.join("cgroup.kill")).unwrap(), b"1");
    drop(sweeper);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_nul_in_the_vmm_stderr_does_not_reach_the_report() {
    let dir = temp_dir();
    let launcher = new_launcher(jailed(&dir)).unwrap();
    let vm_dir = dir.join("vm");
    std::fs::create_dir_all(&vm_dir).unwrap();
    let mut command = tokio::process::Command::new("sh");
    command.args(["-c", "printf 'boom\\000bad' >&2; exit 3"]);
    let prepared = Prepared {
        vsock: vm_dir.join("v.sock"),
        vm_dir,
        api_socket: None,
        cgroup: None,
        command,
        vmm: None,
    };
    let mut vm =
        RunningVm::spawn("hsbx-test".into(), prepared, Arc::clone(&launcher.tenancy)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let report = loop {
        if let Some(report) = vm.exit_status() {
            break report;
        }
        assert!(Instant::now() < deadline, "the VMM did not exit");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(report.contains("boom"), "{report:?}");
    assert!(!report.contains('\0'), "{report:?}");
    vm.teardown().await;
    drop((vm, launcher));
    std::fs::remove_dir_all(dir).unwrap();
}

/// Replace `path` by a rename, as `cargo xtask sandbox publish-image`
/// does, and return the old bytes.
fn publish_over(path: &Path, bytes: &[u8]) -> Vec<u8> {
    let old = std::fs::read(path).unwrap();
    let next = path.with_extension("next");
    std::fs::write(&next, bytes).unwrap();
    std::fs::rename(&next, path).unwrap();
    old
}

#[tokio::test]
async fn a_launch_keeps_the_image_of_the_launcher_start() {
    let dir = temp_dir();
    let config = jailed(&dir);
    let (kernel, rootfs) = (config.image.kernel.clone(), config.image.rootfs.clone());
    let launcher = new_launcher(config).unwrap();
    // A new image lands one file at a time while the launcher runs.
    let old_kernel = publish_over(&kernel, b"new kernel");
    let old_rootfs = publish_over(&rootfs, b"new rootfs");
    let id = new_vm_id(launcher.owner());
    let vmm = launcher.check_versions().await.unwrap();
    let prepared = launcher
        .prepare(&id, &BootMethod::ConfigFile, &vmm)
        .await
        .unwrap();
    let root = prepared.vm_dir.join("root");
    assert_eq!(std::fs::read(root.join(KERNEL_FILE)).unwrap(), old_kernel);
    assert_eq!(std::fs::read(root.join(ROOTFS_FILE)).unwrap(), old_rootfs);
    drop(prepared);
    // The pinned image goes with the launcher and the last of its copies.
    let pinned = launcher
        .vm_root()
        .join(format!("hsbx-{}-image", launcher.owner()));
    assert!(pinned.is_dir(), "{}", pinned.display());
    drop(vmm);
    drop(launcher);
    assert!(!pinned.exists(), "the launcher left its pinned image");
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_write_in_place_after_the_pin_fails_each_launch() {
    let dir = temp_dir();
    let config = jailed(&dir);
    let kernel = config.image.kernel.clone();
    // The image is old, as at a worker start.
    let old = std::time::SystemTime::now() - Duration::from_secs(3600);
    std::fs::File::options()
        .write(true)
        .open(&kernel)
        .unwrap()
        .set_modified(old)
        .unwrap();
    let size = std::fs::metadata(&kernel).unwrap().len();
    let launcher = new_launcher(config).unwrap();
    // `cp` onto the kernel writes the pinned inode, with the same size.
    let bytes = vec![b'x'; usize::try_from(size).unwrap()];
    std::fs::write(&kernel, &bytes).unwrap();
    let id = new_vm_id(launcher.owner());
    let vmm = launcher.check_versions().await.unwrap();
    let err = launcher
        .prepare(&id, &BootMethod::ConfigFile, &vmm)
        .await
        .map(|_| ())
        .expect_err("the pinned kernel changed in place");
    assert!(
        matches!(&err, SandboxError::Config(m) if m.contains("in place")),
        "{err:?}"
    );
    drop((vmm, launcher));
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_write_in_place_that_keeps_the_stamp_fails_each_launch() {
    let dir = temp_dir();
    let config = jailed(&dir);
    let rootfs = config.image.rootfs.clone();
    let launcher = new_launcher(config).unwrap();
    // `cp -p` of a new image with the same size and modification time,
    // as two images from the Nix store have.
    let old = std::fs::metadata(&rootfs).unwrap();
    let stamp = FileStamp::of(&rootfs).unwrap();
    let bytes = vec![b'x'; usize::try_from(old.len()).unwrap()];
    std::fs::write(&rootfs, &bytes).unwrap();
    std::fs::File::options()
        .write(true)
        .open(&rootfs)
        .unwrap()
        .set_modified(old.modified().unwrap())
        .unwrap();
    // The stamp check passes, so only the watch can refuse the launch.
    assert_eq!(FileStamp::of(&rootfs).unwrap(), stamp);
    let vmm = launcher.check_versions().await.unwrap();
    // The watch keeps the write, so each later launch fails too.
    for _ in 0..2 {
        let id = new_vm_id(launcher.owner());
        let err = launcher
            .prepare(&id, &BootMethod::ConfigFile, &vmm)
            .await
            .map(|_| ())
            .expect_err("the pinned root file system changed in place");
        assert!(
            matches!(&err, SandboxError::Config(m) if m.contains("had a write in place")),
            "{err:?}"
        );
    }
    drop((vmm, launcher));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn concurrent_checks_after_a_write_both_see_it() {
    let dir = temp_dir();
    let file = dir.join("image");
    std::fs::write(&file, b"image").unwrap();
    // The read takes the event from the queue. A second check must not
    // pass before the first one sets the flag. The race lost about one
    // round in 30, and closing a watch takes a few milliseconds.
    for _ in 0..300 {
        let watch = WriteWatch::new(&[file.as_path()]).unwrap();
        std::fs::write(&file, b"IMAGE").unwrap();
        let barrier = std::sync::Barrier::new(2);
        let check = || {
            barrier.wait();
            watch.written()
        };
        let (a, b) = std::thread::scope(|scope| {
            let a = scope.spawn(check);
            let b = scope.spawn(check);
            (a.join().unwrap(), b.join().unwrap())
        });
        assert!(a && b, "a check passed after a write: {a} {b}");
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn the_watch_knows_a_hard_link_of_a_watched_file_from_another_file() {
    let dir = temp_dir();
    let (file, link, other) = (dir.join("a"), dir.join("b"), dir.join("c"));
    std::fs::write(&file, b"image").unwrap();
    std::fs::hard_link(&file, &link).unwrap();
    std::fs::write(&other, b"image").unwrap();
    let watch = WriteWatch::new(&[file.as_path()]).unwrap();
    assert!(watch.watches(&[link.as_path()]).unwrap());
    assert!(!watch.watches(&[other.as_path()]).unwrap());
    assert!(!watch.watches(&[]).unwrap());
    assert!(!watch.written());
    std::fs::write(&link, b"IMAGE").unwrap();
    assert!(watch.written());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_write_during_the_pin_that_keeps_the_stamp_fails_the_pin() {
    let dir = temp_dir();
    let config = jailed(&dir);
    let rootfs = config.image.rootfs.clone();
    let vm_root = dir.join("pins");
    std::fs::create_dir(&vm_root).unwrap();
    // The write lands after the stamps, while the pin checks and links.
    let err = PinnedImage::pin_with(&config, &vm_root, "owner", || {
        let old = std::fs::metadata(&rootfs).unwrap();
        let bytes = vec![b'x'; usize::try_from(old.len()).unwrap()];
        std::fs::write(&rootfs, &bytes).unwrap();
        std::fs::File::options()
            .write(true)
            .open(&rootfs)
            .unwrap()
            .set_modified(old.modified().unwrap())
            .unwrap();
    })
    .map(|_| ())
    .expect_err("the write keeps the stamp, but the watch sees it");
    assert!(
        matches!(&err, SandboxError::Config(m) if m.contains("in place")),
        "{err:?}"
    );
    assert_eq!(
        std::fs::read_dir(&vm_root).unwrap().count(),
        0,
        "the pin left files"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn launches_that_link_the_pinned_image_do_not_trip_the_write_check() {
    let dir = temp_dir();
    let launcher = new_launcher(jailed(&dir)).unwrap();
    let vmm = launcher.check_versions().await.unwrap();
    // Each launch links the pinned files into its jail, and its teardown
    // unlinks them. Neither counts as a write.
    for _ in 0..3 {
        let id = new_vm_id(launcher.owner());
        let prepared = launcher
            .prepare(&id, &BootMethod::ConfigFile, &vmm)
            .await
            .unwrap();
        let jail = prepared.vm_dir.clone();
        drop(prepared);
        crate::sandbox::exec::remove_work_dir(&jail).unwrap();
        assert!(!jail.exists(), "{}", jail.display());
    }
    launcher.tenancy.pinned.as_ref().unwrap().check().unwrap();
    drop((vmm, launcher));
    std::fs::remove_dir_all(dir).unwrap();
}

/// Lock `dir` with `op`, as a publish or a pin does.
fn hold_lock(dir: &Path, op: libc::c_int) -> std::fs::File {
    use std::os::fd::AsRawFd as _;
    let file = std::fs::File::open(dir).unwrap();
    // SAFETY: flock reads no memory, and the descriptor is open.
    assert_eq!(unsafe { libc::flock(file.as_raw_fd(), op) }, 0);
    file
}

#[test]
fn a_launcher_does_not_pin_half_a_publish() {
    let dir = temp_dir();
    let config = jailed(&dir);
    let (kernel, rootfs) = (config.image.kernel.clone(), config.image.rootfs.clone());
    // A publish holds the image directory and has moved one file.
    let publish = hold_lock(&dir, libc::LOCK_EX);
    publish_over(&kernel, b"new kernel");
    let start = std::thread::spawn(move || new_launcher(config).unwrap());
    std::thread::sleep(Duration::from_millis(200));
    publish_over(&rootfs, b"new rootfs");
    drop(publish);
    let launcher = start.join().unwrap();
    let pinned = launcher.tenancy.pinned.as_ref().unwrap();
    assert_eq!(std::fs::read(&pinned.kernel).unwrap(), b"new kernel");
    assert_eq!(std::fs::read(&pinned.rootfs).unwrap(), b"new rootfs");
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_lock_that_stays_held_ends_the_wait() {
    let dir = temp_dir();
    let file = dir.join("vmlinux");
    std::fs::write(&file, b"kernel").unwrap();
    let publish = hold_lock(&dir, libc::LOCK_EX);
    let started = Instant::now();
    let err = lock_dirs(&[&file], libc::LOCK_SH, Duration::from_millis(100))
        .expect_err("the directory stays locked");
    assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock, "{err}");
    assert!(started.elapsed() < Duration::from_secs(2));
    drop(publish);
    drop(lock_dirs(&[&file], libc::LOCK_SH, Duration::from_millis(100)).unwrap());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_snapshot_publish_waits_for_a_pin() {
    let dir = temp_dir();
    let out = dir.join("golden");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::write(out.join("state"), b"old state").unwrap();
    std::fs::write(out.join("memory"), b"old memory").unwrap();
    std::fs::write(dir.join("new-state"), b"new state").unwrap();
    std::fs::write(dir.join("new-memory"), b"new memory").unwrap();
    // SAFETY: getegid has no preconditions.
    let gid = unsafe { libc::getegid() };
    let copies = [
        (dir.join("new-state"), out.join("state")),
        (dir.join("new-memory"), out.join("memory")),
    ];
    let pin = hold_lock(&out, libc::LOCK_SH);
    let publish = std::thread::spawn(move || publish_snapshot(&copies, gid));
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(std::fs::read(out.join("state")).unwrap(), b"old state");
    assert_eq!(std::fs::read(out.join("memory")).unwrap(), b"old memory");
    drop(pin);
    publish.join().unwrap().unwrap();
    assert_eq!(std::fs::read(out.join("state")).unwrap(), b"new state");
    assert_eq!(std::fs::read(out.join("memory")).unwrap(), b"new memory");
    std::fs::remove_dir_all(dir).unwrap();
}

fn write_snapshot_meta(config: &LauncherConfig, files: &SnapshotFiles) {
    let image = (config.image.kernel.as_path(), config.image.rootfs.as_path());
    write_meta(files, &SnapshotMeta::of(config, image, (1, 17, 0)).unwrap());
}

fn write_meta(files: &SnapshotFiles, meta: &SnapshotMeta) {
    let meta = serde_json::to_vec(meta).unwrap();
    std::fs::write(SnapshotMeta::path(&files.state), meta).unwrap();
}

#[test]
fn a_snapshot_must_keep_the_boot_args_and_machine_of_the_launcher() {
    let dir = temp_dir();
    let files = SnapshotFiles {
        state: dir.join("snap.state"),
        memory: dir.join("snap.mem"),
    };
    std::fs::write(&files.state, b"state").unwrap();
    std::fs::write(&files.memory, b"memory").unwrap();
    let mut config = jailed(&dir);
    config.boot = BootMethod::Snapshot(files.clone());
    let refused = |what: &str| {
        let err = new_launcher(config.clone()).expect_err(what);
        assert!(
            matches!(err, SandboxError::Config(ref m) if m.contains("snapshot")),
            "{what}: {err:?}"
        );
    };
    refused("a snapshot without a manifest");
    // The guest agent of the snapshot listens on its own port.
    let mut other = config.clone();
    other.guest_port = GUEST_AGENT_PORT + 1;
    write_snapshot_meta(&other, &files);
    refused("a snapshot with another guest port");
    let mut other = config.clone();
    other.machine.mem_size_mib = 1024;
    write_snapshot_meta(&other, &files);
    refused("a snapshot with another machine");
    // The memory of the snapshot holds the kernel that booted it.
    let mut other = config.clone();
    other.image.kernel = dir.join("other-vmlinux");
    std::fs::write(&other.image.kernel, b"another kernel").unwrap();
    write_snapshot_meta(&other, &files);
    refused("a snapshot of another kernel");
    let mut other = config.clone();
    other.image.rootfs = dir.join("other-rootfs.ext4");
    std::fs::write(&other.image.rootfs, b"another rootfs").unwrap();
    write_snapshot_meta(&other, &files);
    refused("a snapshot of another root file system");
    // A snapshot holds CPU state, and the host kernel restores it.
    let image = (config.image.kernel.as_path(), config.image.rootfs.as_path());
    let meta = SnapshotMeta::of(&config, image, (1, 17, 0)).unwrap();
    write_meta(
        &files,
        &SnapshotMeta {
            cpu: "another CPU".into(),
            ..meta.clone()
        },
    );
    refused("a snapshot of another CPU model");
    write_meta(
        &files,
        &SnapshotMeta {
            host_kernel: "another kernel".into(),
            ..meta
        },
    );
    refused("a snapshot of another host kernel");
    write_snapshot_meta(&config, &files);
    drop(new_launcher(config).unwrap());
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_snapshot_launch_keeps_the_pair_of_the_launcher_start() {
    let dir = temp_dir();
    let files = SnapshotFiles {
        state: dir.join("snap.state"),
        memory: dir.join("snap.mem"),
    };
    std::fs::write(&files.state, b"old state").unwrap();
    std::fs::write(&files.memory, b"old memory").unwrap();
    let mut config = jailed(&dir);
    config.boot = BootMethod::Snapshot(files.clone());
    write_snapshot_meta(&config, &files);
    let launcher = new_launcher(config).unwrap();
    // Only the memory file of a new pair has landed.
    let old_memory = publish_over(&files.memory, b"new memory");
    let id = new_vm_id(launcher.owner());
    let boot = launcher.config().boot.clone();
    let vmm = launcher.check_versions().await.unwrap();
    let prepared = launcher.prepare(&id, &boot, &vmm).await.unwrap();
    let root = prepared.vm_dir.join("root");
    assert_eq!(
        std::fs::read(root.join(SNAPSHOT_MEMORY_FILE)).unwrap(),
        old_memory
    );
    assert_eq!(
        std::fs::read(root.join(SNAPSHOT_STATE_FILE)).unwrap(),
        b"old state"
    );
    drop((prepared, launcher));
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_golden_snapshot_needs_an_api_timeout() {
    // A config-file launcher may have no API timeout, but a golden
    // microVM always boots through the API.
    let dir = temp_dir();
    let mut config = jailed(&dir);
    config.boot = BootMethod::ConfigFile;
    config.api_timeout = Duration::ZERO;
    let launcher = new_launcher(config).unwrap();
    let result = launcher
        .create_golden_snapshot(&dir.join("golden"), Duration::from_secs(5))
        .await;
    assert!(
        matches!(result, Err(SandboxError::Config(ref m)) if m.contains("API timeout")),
        "{result:?}"
    );
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_golden_snapshot_needs_room_for_the_guest_memory() {
    let dir = temp_dir();
    let mut config = jailed(&dir);
    let Confinement::Jailer(jail) = &mut config.confinement else {
        unreachable!("a jailed config");
    };
    // The memory file of a 2176 MiB guest does not fit 1 GiB.
    jail.fsize_limit = Some(1 << 30);
    let launcher = new_launcher(config).unwrap();
    let result = launcher
        .create_golden_snapshot(&dir.join("golden"), Duration::from_secs(5))
        .await;
    assert!(
        matches!(result, Err(SandboxError::Config(ref m)) if m.contains("fsize")),
        "{result:?}"
    );
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_golden_snapshot_needs_a_boot_timeout() {
    let dir = temp_dir();
    let launcher = new_launcher(jailed(&dir)).unwrap();
    let result = launcher
        .create_golden_snapshot(&dir.join("golden"), Duration::ZERO)
        .await;
    assert!(
        matches!(result, Err(SandboxError::Config(ref m)) if m.contains("boot timeout")),
        "{result:?}"
    );
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_golden_snapshot_needs_the_jailer() {
    let dir = temp_dir();
    let fc = script(&dir, "firecracker", "exit 0");
    let launcher = new_launcher(unjailed(&dir, fc, BootMethod::Api)).unwrap();
    let result = launcher
        .create_golden_snapshot(&dir.join("golden"), Duration::from_secs(5))
        .await;
    assert!(
        matches!(result, Err(SandboxError::Config(ref m)) if m.contains("jailer")),
        "{result:?}"
    );
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
#[ignore = "needs root; the Sandbox (KVM) workflow runs it with sudo"]
async fn root_golden_snapshot_boots_pings_pauses_and_copies_the_files_out() {
    use std::os::unix::fs::MetadataExt as _;
    // SAFETY: geteuid has no preconditions.
    assert_eq!(unsafe { libc::geteuid() }, 0, "run this test as root");
    let dir = temp_dir();
    let server = dir.join("fake_api.py");
    std::fs::write(&server, FAKE_GOLDEN_API_PY).unwrap();
    let jailer = script(
        &dir,
        "jailer",
        &format!(
            "cd root && mkdir -p run && exec python3 {} --api-sock run/firecracker.socket",
            server.display()
        ),
    );
    let fc = script(&dir, "firecracker", "exit 0");
    let mut jail = JailerConfig::new(jailer, 12_345, 23_456);
    jail.chroot_base = dir.join("jail");
    jail.cgroup_root = dir.join("cgroup");
    let config = LauncherConfig {
        firecracker_bin: fc,
        image: image(&dir),
        machine: MachineSpec::default(),
        boot: BootMethod::ConfigFile,
        confinement: Confinement::Jailer(jail),
        guest_port: GUEST_AGENT_PORT,
        api_timeout: Duration::from_secs(5),
    };
    let launcher = new_launcher(config.clone()).unwrap();
    let out = dir.join("golden");
    let files = launcher
        .create_golden_snapshot(&out, Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(files.state, out.join("snapshot.state"));
    assert_eq!(files.memory, out.join("snapshot.mem"));
    assert_eq!(std::fs::read(&files.state).unwrap(), b"state");
    assert_eq!(std::fs::read(&files.memory).unwrap(), b"memory");
    // The manifest lands with the pair, and a restore with this config
    // passes its check.
    let meta = SnapshotMeta::check(&config, &files).unwrap();
    meta.check_firecracker((1, 17, 0)).unwrap();
    let manifest = SnapshotMeta::path(&files.state);
    for file in [&files.state, &files.memory, &manifest] {
        let meta = std::fs::metadata(file).unwrap();
        assert_eq!(meta.mode() & 0o777, 0o640, "{}", file.display());
        assert_eq!(meta.gid(), 23_456, "the jailed VMM reads it by group");
    }
    // The pinned image and the checked binaries are not jails.
    let pinned = format!("hsbx-{}-image", launcher.owner());
    let jails = std::fs::read_dir(launcher.vm_root())
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()) && e.file_name() != *pinned)
        .filter(|e| !e.file_name().to_string_lossy().ends_with(VMM_COPIES_SUFFIX))
        .count();
    assert_eq!(jails, 0, "the golden VM is torn down");
    drop(launcher);
    std::fs::remove_dir_all(dir).unwrap();
}

/// A fake jailed Firecracker for a golden snapshot. It answers the API
/// with 204, starts a fake guest agent on `PUT /actions`, refuses a
/// snapshot of a running VM, and writes the snapshot files.
const FAKE_GOLDEN_API_PY: &str = r#"
import json, os, socket, struct, sys, threading
args = sys.argv[1:]
sock_path = args[args.index("--api-sock") + 1]
state = {"paused": False}

def guest():
    srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    srv.bind("v.sock")
    srv.listen(8)
    while True:
        conn, _ = srv.accept()
        line = b""
        while not line.endswith(b"\n"):
            chunk = conn.recv(1)
            if not chunk:
                break
            line += chunk
        if line != b"CONNECT 52\n":
            conn.close()
            continue
        conn.sendall(b"OK 1\n")
        head = conn.recv(4, socket.MSG_WAITALL)
        conn.recv(struct.unpack(">I", head)[0], socket.MSG_WAITALL)
        body = json.dumps({"version": 1, "message": {"type": "pong"}}).encode()
        conn.sendall(struct.pack(">I", len(body)) + body)
        conn.close()

srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
srv.bind(sock_path)
srv.listen(8)
while True:
    conn, _ = srv.accept()
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = conn.recv(4096)
        if not chunk:
            break
        data += chunk
    if not data:
        conn.close()
        continue
    head, _, body = data.partition(b"\r\n\r\n")
    length = 0
    for line in head.split(b"\r\n")[1:]:
        k, _, v = line.partition(b":")
        if k.strip().lower() == b"content-length":
            length = int(v.strip())
    while len(body) < length:
        body += conn.recv(4096)
    method, path = head.split(b"\r\n")[0].split(b" ")[:2]
    reply = b"HTTP/1.1 204 No Content\r\n\r\n"
    if path == b"/actions":
        threading.Thread(target=guest, daemon=True).start()
    elif path == b"/vm":
        state["paused"] = json.loads(body)["state"] == "Paused"
    elif path == b"/snapshot/create":
        if not state["paused"]:
            fault = b'{"fault_message":"the VM is not paused"}'
            reply = b"HTTP/1.1 400 Bad Request\r\nContent-Length: %d\r\n\r\n%s" % (len(fault), fault)
        else:
            request = json.loads(body)
            open(request["snapshot_path"], "w").write("state")
            open(request["mem_file_path"], "w").write("memory")
    conn.sendall(reply)
    conn.close()
"#;
