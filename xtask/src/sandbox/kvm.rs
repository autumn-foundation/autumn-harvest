//! `cargo xtask sandbox kvm`: the steps of `sandbox-kvm.yml`.
//!
//! The workflow boots real Firecracker microVMs on a hosted runner. Each
//! step changes the host, and most use `sudo`. So each step refuses to run
//! outside CI.

use std::path::PathBuf;
use std::process::ExitCode;

use smop::prelude::*;

use crate::ci::runner::append_github_env;
use crate::ci::tools::fetch_tar_gz;
use crate::util::repo_root;

/// The udev rule that gives every user `/dev/kvm`.
pub const KVM_RULE: &str =
    "KERNEL==\"kvm\", GROUP=\"kvm\", MODE=\"0666\", OPTIONS+=\"static_node=kvm\"\n";

/// The directory with the root-owned copies of the binaries and the image.
///
/// A jailed launcher refuses a binary or an image that a non-root user
/// could replace, so the root tests use copies that root owns.
pub const ROOT_DIR: &str = "/srv/harvest-image";

/// The variable that makes a missing namespace fail a root test.
///
/// `sudo` clears the environment, so the root tests set it inside
/// `sudo env` (issue #2757).
pub const REQUIRE_ISOLATION: &str = "HARVEST_TEST_REQUIRE_ISOLATION=1";

/// The cargo arguments of the sandbox lib tests.
pub const TEST_ARGS: &[&str] = &[
    "test",
    "-p",
    "autumn-harvest",
    "--no-default-features",
    "--features",
    "sandbox-activities",
    "--lib",
];

/// Each step of `cargo xtask sandbox kvm`.
#[derive(Debug, Clone, Copy, Subcommand)]
pub enum Step {
    /// Give every user on the runner `/dev/kvm` with a udev rule.
    GrantDevice,
    /// Download the pinned Firecracker release, check its SHA-256, and
    /// install `firecracker` and `jailer`.
    ///
    /// Reads `FIRECRACKER_VERSION` and `FIRECRACKER_SHA256`. Writes
    /// `HARVEST_FIRECRACKER_BIN` and `HARVEST_JAILER_BIN` to `GITHUB_ENV`.
    InstallFirecracker,
    /// Build the guest image with fakeroot, and write `HARVEST_GUEST_KERNEL`
    /// and `HARVEST_GUEST_ROOTFS` to `GITHUB_ENV`.
    GuestImage,
    /// Run the ignored `root_` tests as root, on root-owned copies.
    RootTests,
}

/// Runs one step of `cargo xtask sandbox kvm`.
pub fn run(step: Step) -> Result<ExitCode> {
    ensure!(
        env::is_ci(),
        "`cargo xtask sandbox kvm` changes the host; it runs only in CI"
    );
    match step {
        Step::GrantDevice => grant_device()?,
        Step::InstallFirecracker => install_firecracker()?,
        Step::GuestImage => guest_image()?,
        Step::RootTests => root_tests()?,
    }
    Ok(ExitCode::SUCCESS)
}

fn sudo() -> sh::CommandBuilder {
    sh::cmd("sudo").echo()
}

fn runner_temp() -> Result<PathBuf> {
    env::var("RUNNER_TEMP")
}

fn grant_device() -> Result<()> {
    let rule = runner_temp()?.join("99-kvm4all.rules");
    std::fs::write(&rule, KVM_RULE)?;
    sudo()
        .args(["install", "-m", "0644"])
        .arg(&rule)
        .arg("/etc/udev/rules.d/99-kvm4all.rules")
        .run()?;
    sudo()
        .args(["udevadm", "control", "--reload-rules"])
        .run()?;
    sudo()
        .args(["udevadm", "trigger", "--name-match=kvm"])
        .run()?;
    sh::cmd("ls").args(["-l", "/dev/kvm"]).run()
}

/// The download URL of a Firecracker release.
pub fn firecracker_url(version: &str) -> String {
    format!(
        "https://github.com/firecracker-microvm/firecracker/releases/download/{version}/firecracker-{version}-x86_64.tgz"
    )
}

fn install_firecracker() -> Result<()> {
    let version: String = env::var("FIRECRACKER_VERSION")?;
    let sha256: String = env::var("FIRECRACKER_SHA256")?;
    let dir = runner_temp()?.join("fc");
    fetch_tar_gz(&firecracker_url(&version), &sha256, &dir.join("release"))?;
    let release = dir
        .join("release")
        .join(format!("release-{version}-x86_64"));
    // Short names keep the jailed socket paths below the AF_UNIX limit.
    let firecracker = dir.join("firecracker");
    let jailer = dir.join("jailer");
    for (name, dest) in [("firecracker", &firecracker), ("jailer", &jailer)] {
        sh::cmd("install")
            .args(["-m", "0755"])
            .arg(release.join(format!("{name}-{version}-x86_64")))
            .arg(dest)
            .echo()
            .run()?;
    }
    sh::cmd(&firecracker).arg("--version").run()?;
    append_github_env("HARVEST_FIRECRACKER_BIN", &firecracker.to_string_lossy())?;
    append_github_env("HARVEST_JAILER_BIN", &jailer.to_string_lossy())
}

fn guest_image() -> Result<()> {
    // fakeroot keeps root as the owner of the image files.
    sudo().args(["apt-get", "update", "-q"]).run()?;
    sudo()
        .args([
            "apt-get",
            "install",
            "-y",
            "--no-install-recommends",
            "fakeroot",
        ])
        .run()?;
    let image = runner_temp()?.join("image");
    sh::cmd(std::env::current_exe()?)
        .args(["sandbox", "build-guest-image"])
        .arg(&image)
        .dir(repo_root())
        .echo()
        .run()?;
    append_github_env(
        "HARVEST_GUEST_KERNEL",
        &image.join("vmlinux").to_string_lossy(),
    )?;
    append_github_env(
        "HARVEST_GUEST_ROOTFS",
        &image.join("rootfs.ext4").to_string_lossy(),
    )
}

/// Finds the lib test executable in the JSON messages of `cargo test
/// --no-run --message-format=json`.
pub fn lib_test_executable(messages: &str) -> Option<String> {
    messages
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|m| {
            m.pointer("/profile/test")
                .and_then(serde_json::Value::as_bool)
                == Some(true)
                && m.pointer("/target/kind") == Some(&serde_json::json!(["lib"]))
        })
        .find_map(|m| m.get("executable")?.as_str().map(str::to_owned))
}

/// The `sudo` arguments that run the root tests on the copies in
/// [`ROOT_DIR`].
pub fn root_test_args(binary: &str) -> Vec<String> {
    let mut args: Vec<String> = vec![
        "env".into(),
        REQUIRE_ISOLATION.into(),
        format!("HARVEST_FIRECRACKER_BIN={ROOT_DIR}/firecracker"),
        format!("HARVEST_JAILER_BIN={ROOT_DIR}/jailer"),
        format!("HARVEST_GUEST_KERNEL={ROOT_DIR}/vmlinux"),
        format!("HARVEST_GUEST_ROOTFS={ROOT_DIR}/rootfs.ext4"),
        binary.into(),
    ];
    args.extend(["root_", "--ignored", "--test-threads=1"].map(String::from));
    args
}

fn root_tests() -> Result<()> {
    let messages = sh::cargo()
        .args(TEST_ARGS)
        .args(["--no-run", "--message-format=json"])
        .dir(repo_root())
        .echo()
        .output()?;
    let binary = lib_test_executable(&messages).context("cargo built no lib test executable")?;
    let var = |name: &str| -> Result<PathBuf> { env::var(name) };
    sudo()
        .args(["install", "-d", "-m", "0755", ROOT_DIR])
        .run()?;
    sudo()
        .args(["install", "-m", "0644"])
        .arg(var("HARVEST_GUEST_KERNEL")?)
        .arg(var("HARVEST_GUEST_ROOTFS")?)
        .arg(format!("{ROOT_DIR}/"))
        .run()?;
    sudo()
        .args(["install", "-m", "0755"])
        .arg(var("HARVEST_FIRECRACKER_BIN")?)
        .arg(var("HARVEST_JAILER_BIN")?)
        .arg(format!("{ROOT_DIR}/"))
        .run()?;
    sudo().args(root_test_args(&binary)).dir(repo_root()).run()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_root_tests_require_isolation_inside_sudo_env() {
        let args = root_test_args("/t/lib-123");
        assert_eq!(args[0], "env");
        assert!(args.contains(&REQUIRE_ISOLATION.to_owned()));
        let at = |s: &str| args.iter().position(|a| a == s).unwrap();
        assert!(at("/t/lib-123") < at("root_"));
        assert_eq!(
            &args[at("root_")..],
            ["root_", "--ignored", "--test-threads=1"]
        );
    }

    #[test]
    fn the_lib_test_executable_is_found_among_the_messages() {
        let messages = [
            r#"{"reason":"compiler-artifact","profile":{"test":false},"target":{"kind":["lib"]},"executable":null}"#,
            r#"{"reason":"compiler-artifact","profile":{"test":true},"target":{"kind":["test"]},"executable":"/x/it"}"#,
            r#"{"reason":"compiler-artifact","profile":{"test":true},"target":{"kind":["lib"]},"executable":"/x/lib"}"#,
            "not json",
        ]
        .join("\n");
        assert_eq!(lib_test_executable(&messages).as_deref(), Some("/x/lib"));
        assert_eq!(lib_test_executable(""), None);
    }

    #[test]
    fn the_url_names_the_version() {
        assert!(firecracker_url("v1.17.0").ends_with("/v1.17.0/firecracker-v1.17.0-x86_64.tgz"));
    }
}
