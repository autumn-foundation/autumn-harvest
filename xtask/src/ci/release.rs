//! `cargo xtask ci release`: the unprivileged steps of `release.yml`.
//!
//! Each step runs in a job that holds no write token and no OIDC token. The
//! sign, publish and release jobs keep their steps in the workflow. They hold
//! `id-token: write` or `packages: write`, so they run no repository code,
//! and `cargo xtask` is repository code.

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use smop::prelude::*;

use super::runner::append_github_output;
use crate::util::repo_root;

/// The pinned `cargo auditable` release.
pub const CARGO_AUDITABLE: &str = "0.7.7";
/// The pinned `cargo cyclonedx` release.
pub const CARGO_CYCLONEDX: &str = "0.5.9";
/// The package of the `harvest` CLI.
pub const CLI_PACKAGE: &str = "autumn-harvest-cli";
/// The build command of each CLI archive. `cargo audit bin` reads the
/// dependency list that `cargo auditable` embeds.
pub const AUDITABLE_BUILD: [&str; 6] = [
    "auditable",
    "build",
    "--release",
    "--locked",
    "-p",
    CLI_PACKAGE,
];
/// The files of each CLI archive after the two binaries. The archive ships
/// both license texts (issue #1990).
pub const ARCHIVE_DOCS: [&str; 3] = ["README.md", "LICENSE-MIT", "LICENSE-APACHE"];
/// The migrations directory inside the worker image.
pub const IMAGE_MIGRATIONS: &str = "/usr/share/autumn-harvest/migrations/harvest";
/// The user of the worker image: distroless `nonroot`.
pub const IMAGE_USER: &str = "65532:65532";
/// The readiness probe of the worker.
pub const READY_URL: &str = "http://127.0.0.1:8082/api/harvest/health/ready";
/// The liveness probe of the worker.
pub const LIVE_URL: &str = "http://127.0.0.1:8082/api/harvest/health/live";

/// Each step of `cargo xtask ci release`.
#[derive(Debug, Clone, Copy, Subcommand)]
pub enum Step {
    /// Check that CHANGELOG.md has a section for the tag, and that the
    /// TypeScript client version equals the tag.
    CheckTag,
    /// Resolve the release version and write the step output `version`.
    ///
    /// A tag release must match the CLI version. A dry run gets a version
    /// that cannot pass for a real release.
    Version,
    /// Install the pinned `cargo auditable` and `cargo cyclonedx` with
    /// `cargo install`, for the Windows leg.
    InstallTools,
    /// Build the CLI for `TARGET` with `cargo auditable`, and check the
    /// embedded dependency list on ELF.
    Build,
    /// Pack the binaries and both license texts into `dist/<NAME>.tar.gz`.
    Package,
    /// Write the `CycloneDX` SBOM of the CLI to `dist/<NAME>.cdx.json`.
    Sbom,
    /// Build the TypeScript client and its SBOM into `client-dist/`, and
    /// write the step output `tarball`.
    Client,
    /// Build, smoke test or save the worker image `LOCAL`.
    #[command(subcommand)]
    Image(ImageStep),
}

/// Each step of `cargo xtask ci release image`.
#[derive(Debug, Clone, Copy, Subcommand)]
pub enum ImageStep {
    /// Build the image with no cache.
    Build,
    /// Run both binaries and check the image user.
    Smoke,
    /// Migrate, gate, start the worker, wait for readiness, then stop it as
    /// the kubelet does.
    Worker,
    /// Save the image to `dist/worker-image.tar`.
    Save,
}

/// Runs one step of `cargo xtask ci release`.
pub fn run(step: Step) -> Result<ExitCode> {
    let root = repo_root();
    match step {
        Step::CheckTag => check_tag(&root)?,
        Step::Version => version(&root)?,
        Step::InstallTools => install_tools()?,
        Step::Build => build(&root)?,
        Step::Package => package(&root)?,
        Step::Sbom => sbom(&root)?,
        Step::Client => client(&root)?,
        Step::Image(step) => image(&root, step)?,
    }
    Ok(ExitCode::SUCCESS)
}

/// The CHANGELOG.md heading of a tag, without its date.
pub fn changelog_heading(tag: &str) -> String {
    format!("## [{}] - ", tag.strip_prefix('v').unwrap_or(tag))
}

/// Checks the changelog section and the client version against the tag.
fn check_tag(root: &Path) -> Result<()> {
    let tag: String = env::var("GITHUB_REF_NAME")?;
    let changelog = std::fs::read_to_string(root.join("CHANGELOG.md"))?;
    let heading = changelog_heading(&tag);
    ensure!(
        changelog.contains(&heading),
        "CHANGELOG.md has no '{heading}YYYY-MM-DD' section for {tag}. \
         Collate the fragments in docs/changelog.d/ into it before you tag."
    );
    client_version_for(root, &tag)?;
    Ok(())
}

/// Returns the client package version, and fails when it differs from the
/// tag (issue #1616).
fn client_version_for(root: &Path, tag: &str) -> Result<String> {
    let text = std::fs::read_to_string(root.join("clients/typescript/package.json"))?;
    let package: serde_json::Value = serde_json::from_str(&text)?;
    let version = package["version"]
        .as_str()
        .context("clients/typescript/package.json has no version")?
        .to_owned();
    ensure!(
        format!("v{version}") == tag,
        "clients/typescript/package.json is {version}, the tag is {tag}"
    );
    Ok(version)
}

/// The release version of an event.
///
/// A tag push must name the CLI version. Any other event gets a dry-run
/// version from the first seven characters of the commit.
pub fn release_version(event: &str, cli: &str, tag: &str, sha: &str) -> Result<String> {
    if event == "push" {
        ensure!(
            format!("v{cli}") == tag,
            "{CLI_PACKAGE} is {cli}, the tag is {tag}"
        );
        return Ok(cli.to_owned());
    }
    let short = sha.get(..7).context("the commit sha is too short")?;
    Ok(format!("{cli}-dryrun.{short}"))
}

/// Returns the version of `package` from `cargo metadata` output.
pub fn package_version(metadata: &str, package: &str) -> Result<String> {
    let doc: serde_json::Value = serde_json::from_str(metadata)?;
    doc["packages"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|p| p["name"] == package)
        .and_then(|p| p["version"].as_str())
        .map(ToOwned::to_owned)
        .with_context(|| format!("cargo metadata has no package {package}"))
}

fn version(root: &Path) -> Result<()> {
    let metadata = sh::cargo()
        .args(["metadata", "--no-deps", "--format-version", "1"])
        .dir(root)
        .output()?;
    let cli = package_version(&metadata, CLI_PACKAGE)?;
    let event: String = env::var("GITHUB_EVENT_NAME")?;
    let tag: String = env::var_or("GITHUB_REF_NAME", String::new())?;
    let sha: String = env::var("GITHUB_SHA")?;
    let version = release_version(&event, &cli, &tag, &sha)?;
    println!("version={version}");
    append_github_output("version", &version)
}

/// Installs the pinned tools from crates.io.
///
/// The other legs use install-action with the same versions. On the Windows
/// image its wrapper cannot start bash (actions/partner-runner-images#169).
fn install_tools() -> Result<()> {
    for (tool, version) in [
        ("cargo-auditable", CARGO_AUDITABLE),
        ("cargo-cyclonedx", CARGO_CYCLONEDX),
    ] {
        sh::cargo()
            .args(["install", "--locked", tool, "--version", version])
            .echo()
            .run()?;
    }
    Ok(())
}

/// The release directory of `target`.
fn release_dir(root: &Path, target: &str) -> PathBuf {
    root.join("target").join(target).join("release")
}

fn build(root: &Path) -> Result<()> {
    let target: String = env::var("TARGET")?;
    sh::cargo()
        .args(AUDITABLE_BUILD)
        .args(["--target", &target])
        .dir(root)
        .echo()
        .run()?;
    // The dependency list is in the `.dep-v0` section. Check it on ELF only.
    // The other targets use the same build command.
    if target.contains("linux") {
        let sections = sh::cmd("readelf")
            .arg("-S")
            .arg(release_dir(root, &target).join("harvest"))
            .output()?;
        ensure!(
            sections.contains(".dep-v0"),
            "the harvest binary has no .dep-v0 section"
        );
    }
    Ok(())
}

/// The files of the archive of `target`, relative to the repository root.
pub fn archive_files(target: &str, exe_suffix: &str) -> Vec<PathBuf> {
    let release = Path::new("target").join(target).join("release");
    ["harvest", "harvest-replay"]
        .iter()
        .map(|bin| release.join(format!("{bin}{exe_suffix}")))
        .chain(ARCHIVE_DOCS.iter().map(PathBuf::from))
        .collect()
}

fn package(root: &Path) -> Result<()> {
    let target: String = env::var("TARGET")?;
    let name: String = env::var("NAME")?;
    let dist = root.join("dist");
    let staging = dist.join(&name);
    std::fs::create_dir_all(&staging)?;
    // A missing file fails the step, a missing license text too.
    for file in archive_files(&target, std::env::consts::EXE_SUFFIX) {
        let from = root.join(&file);
        let to = staging.join(file.file_name().context("a file name")?);
        std::fs::copy(&from, &to).with_context(|| format!("copying {}", from.display()))?;
    }
    sh::cmd("tar")
        .args(["-C", "dist", "-czf"])
        .arg(format!("dist/{name}.tar.gz"))
        .arg(&name)
        .dir(root)
        .echo()
        .run()?;
    std::fs::remove_dir_all(&staging)?;
    Ok(())
}

/// Writes the SBOM of the CLI.
///
/// The SBOM describes the package, features and target of the build.
/// `cargo cyclonedx` writes one file per workspace member, so the step keeps
/// the CLI file only. The step does not set `SOURCE_DATE_EPOCH`. It drops
/// `serialNumber`, and `actions/attest` then rejects the SBOM.
fn sbom(root: &Path) -> Result<()> {
    let target: String = env::var("TARGET")?;
    let name: String = env::var("NAME")?;
    sh::cargo()
        .args(["cyclonedx", "--manifest-path"])
        .arg(format!("crates/{CLI_PACKAGE}/Cargo.toml"))
        .args(["--format", "json", "--spec-version", "1.5", "--target"])
        .arg(&target)
        .args(["--override-filename"])
        .arg(format!("{name}.cdx"))
        .env_remove("SOURCE_DATE_EPOCH")
        .dir(root)
        .echo()
        .run()?;
    let file = format!("{name}.cdx.json");
    let dist = root.join("dist");
    std::fs::create_dir_all(&dist)?;
    std::fs::rename(
        root.join("crates").join(CLI_PACKAGE).join(&file),
        dist.join(&file),
    )?;
    Ok(())
}

/// The file name of the packed client of `version`.
pub fn client_tarball(version: &str) -> String {
    format!("autumn-harvest-client-{version}.tgz")
}

fn client(root: &Path) -> Result<()> {
    let tag: String = env::var("GITHUB_REF_NAME")?;
    let version = client_version_for(root, &tag)?;
    // The command logs to stderr. Its stdout is the tarball path only.
    let exe = std::env::current_exe()?;
    let packed = sh::cmd(&exe)
        .args(["dev", "build-typescript-client"])
        .dir(root)
        .output()?;
    let packed = PathBuf::from(packed.trim());
    let base = packed
        .file_name()
        .and_then(|n| n.to_str())
        .context("the client build printed no tarball path")?
        .to_owned();
    let expected = client_tarball(&version);
    ensure!(
        base == expected,
        "the client packed as {base}, not {expected}"
    );
    let out = root.join("client-dist");
    std::fs::create_dir_all(&out)?;
    std::fs::copy(&packed, out.join(&base))?;
    // The SBOM lists the runtime dependencies that a user installs.
    let sbom = sh::cmd("npm")
        .args([
            "sbom",
            "--sbom-format",
            "cyclonedx",
            "--sbom-type",
            "library",
            "--omit",
            "dev",
        ])
        .dir(root.join("clients/typescript"))
        .output()?;
    std::fs::write(out.join(format!("{base}.cdx.json")), sbom)?;
    append_github_output("tarball", &base)
}

fn image(root: &Path, step: ImageStep) -> Result<()> {
    let local: String = env::var("LOCAL")?;
    match step {
        ImageStep::Build => {
            let version: String = env::var("VERSION")?;
            let sha: String = env::var("GITHUB_SHA")?;
            sh::cmd("docker")
                .args(["build", "--pull", "--no-cache", "--build-arg"])
                .arg(format!("VERSION={version}"))
                .arg("--build-arg")
                .arg(format!("REVISION={sha}"))
                .args(["--tag", &local, "."])
                .dir(root)
                .echo()
                .run()
        }
        ImageStep::Smoke => image_smoke(&local),
        ImageStep::Worker => image_worker(&local),
        ImageStep::Save => {
            std::fs::create_dir_all(root.join("dist"))?;
            sh::cmd("docker")
                .args(["save", "--output", "dist/worker-image.tar", &local])
                .dir(root)
                .echo()
                .run()
        }
    }
}

/// The runtime image has no shell. A missing library, a missing file or a
/// root user fails here, not in a cluster.
fn image_smoke(local: &str) -> Result<()> {
    sh::cmd("docker")
        .args(["run", "--rm", local, "harvest", "--version"])
        .echo()
        .run()?;
    sh::cmd("docker")
        .args(["run", "--rm", local, "harvest-replay", "--help"])
        .echo()
        .quiet()
        .run()?;
    let user = sh::cmd("docker")
        .args(["image", "inspect", "--format", "{{.Config.User}}", local])
        .output()?;
    ensure!(
        user.trim() == IMAGE_USER,
        "the image runs as '{}', not {IMAGE_USER}",
        user.trim()
    );
    Ok(())
}

/// The `docker run` arguments of one `harvest migrate` command.
pub fn migrate_args(database_url: &str, local: &str, command: &[&str]) -> Vec<String> {
    let mut args: Vec<String> = ["run", "--rm", "--network", "host", "-e"]
        .map(String::from)
        .to_vec();
    args.push(format!("HARVEST_DATABASE_URL={database_url}"));
    args.push(local.to_owned());
    args.extend(["harvest", "migrate"].map(String::from));
    args.extend(command.iter().map(|s| (*s).to_owned()));
    args.extend(["--include-dir", IMAGE_MIGRATIONS].map(String::from));
    args
}

/// Runs the three commands of the chart: migrate, gate, then the worker.
fn image_worker(local: &str) -> Result<()> {
    let url: String = env::var("DATABASE_URL")?;
    sh::cmd("docker")
        .args(migrate_args(&url, local, &["run"]))
        .echo()
        .run()?;
    sh::cmd("docker")
        .args(migrate_args(&url, local, &["status", "--check"]))
        .echo()
        .run()?;
    sh::cmd("docker")
        .args(["run", "-d", "--name", "worker", "--network", "host", "-e"])
        .arg(format!("DATABASE_URL={url}"))
        .args(["-e", "AUTUMN_PROFILE=prod", local])
        .echo()
        .run()?;
    let ready = (0..60).any(|attempt| {
        if attempt > 0 {
            std::thread::sleep(Duration::from_secs(2));
        }
        matches!(
            sh::cmd("curl").args(["-fsS", READY_URL]).success(),
            Ok(true)
        )
    });
    if !ready {
        let _ = sh::cmd("docker").args(["logs", "worker"]).run();
        bail!("the worker did not become ready");
    }
    sh::cmd("curl").args(["-fsS", LIVE_URL]).run()?;
    sh::cmd("docker")
        .args(["stop", "--timeout", "60", "worker"])
        .echo()
        .run()?;
    let code = sh::cmd("docker")
        .args(["inspect", "--format", "{{.State.ExitCode}}", "worker"])
        .output()?;
    let logs = sh::cmd("docker")
        .args(["logs", "worker"])
        .capture()
        .map(|out| format!("{}{}", out.stdout(), out.stderr()))
        .unwrap_or_default();
    let tail: Vec<&str> = logs.lines().rev().take(20).collect();
    for line in tail.iter().rev() {
        println!("{line}");
    }
    ensure!(
        code.trim() == "0",
        "the worker exited with {} after SIGTERM",
        code.trim()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_changelog_heading_drops_the_v() {
        assert_eq!(changelog_heading("v0.11.0"), "## [0.11.0] - ");
    }

    #[test]
    fn a_tag_push_must_name_the_cli_version() {
        assert_eq!(
            release_version("push", "0.11.0", "v0.11.0", "abcdef0123").unwrap(),
            "0.11.0"
        );
        let err = release_version("push", "0.11.0", "v0.12.0", "abcdef0123").unwrap_err();
        assert!(err.to_string().contains("the tag is v0.12.0"), "{err}");
    }

    #[test]
    fn a_dry_run_gets_a_version_that_no_tag_matches() {
        assert_eq!(
            release_version("pull_request", "0.11.0", "", "abcdef0123").unwrap(),
            "0.11.0-dryrun.abcdef0"
        );
        assert!(release_version("workflow_dispatch", "0.11.0", "", "abc").is_err());
    }

    #[test]
    fn the_version_comes_from_the_named_package() {
        let metadata = r#"{"packages":[
            {"name":"autumn-harvest","version":"9.9.9"},
            {"name":"autumn-harvest-cli","version":"0.11.0"}]}"#;
        assert_eq!(package_version(metadata, CLI_PACKAGE).unwrap(), "0.11.0");
        assert!(package_version(metadata, "missing").is_err());
    }

    #[test]
    fn the_archive_ships_both_binaries_and_both_license_texts() {
        let files = archive_files("x86_64-pc-windows-msvc", ".exe");
        let names: Vec<String> = files
            .iter()
            .map(|f| f.file_name().unwrap().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            names,
            [
                "harvest.exe",
                "harvest-replay.exe",
                "README.md",
                "LICENSE-MIT",
                "LICENSE-APACHE"
            ]
        );
        assert!(files[0].starts_with("target/x86_64-pc-windows-msvc/release"));
    }

    #[test]
    fn the_client_tarball_names_its_version() {
        assert_eq!(client_tarball("0.11.0"), "autumn-harvest-client-0.11.0.tgz");
    }

    #[test]
    fn each_migrate_command_reads_the_image_migrations() {
        let args = migrate_args("postgres://x", "img:1", &["status", "--check"]);
        assert_eq!(
            args,
            [
                "run",
                "--rm",
                "--network",
                "host",
                "-e",
                "HARVEST_DATABASE_URL=postgres://x",
                "img:1",
                "harvest",
                "migrate",
                "status",
                "--check",
                "--include-dir",
                IMAGE_MIGRATIONS
            ]
        );
    }
}
