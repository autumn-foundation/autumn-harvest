//! `cargo xtask ci promtool`, `ci worker-chart` and `ci openapi-validate`:
//! gates that run a pinned outside tool.
//!
//! Each download is pinned by version and SHA-256. A mismatch fails before
//! the tool runs.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use smop::prelude::*;

use crate::util::repo_root;

/// The pinned Prometheus release. `promtool` comes from its archive.
pub const PROMETHEUS_VERSION: &str = "3.5.0";
/// The SHA-256 of `prometheus-<version>.linux-amd64.tar.gz`.
pub const PROMETHEUS_SHA256: &str =
    "e811827af26d822afb09a4f28314f61b618b12cff5369835a67f674d8b46f39a";

/// The pinned Helm release.
pub const HELM_VERSION: &str = "3.21.0";
/// The SHA-256 of `helm-v<version>-linux-amd64.tar.gz`.
pub const HELM_SHA256: &str = "0093eb572e3d2380f094df162ddb525e219249de88957afe24cfbb19632acd36";

/// The pinned `OpenAPI` validator. It is a Python package.
pub const OPENAPI_VALIDATOR: &str = "openapi-spec-validator==0.9.0";

/// Each rule file that promtool checks, then the test file that it runs.
///
/// The guard `alert_pack_docs::the_backlog_rule_file_matches_the_starter_pack`
/// keeps the backlog rule file equal to the pack.
pub const PROMTOOL_RULES: &[(&str, &str)] = &[
    (
        "docs/alerts/slo-pack-v0.1.0.rules.yml",
        "docs/alerts/slo-pack-v0.1.0.test.yml",
    ),
    (
        "docs/alerts/starter-pack-v0.1.0.backlog-growth.rules.yml",
        "docs/alerts/starter-pack-v0.1.0.backlog-growth.test.yml",
    ),
];

/// The chart that `helm lint --strict` checks, and its lint values.
pub const WORKER_CHART: &str = "charts/autumn-harvest-worker";
/// The values file of the chart lint.
pub const WORKER_CHART_VALUES: &str = "charts/autumn-harvest-worker/ci/lint-values.yaml";

/// Each `OpenAPI` document that the validator checks.
pub const OPENAPI_DOCUMENTS: &[&str] = &[
    "docs/openapi.json",
    "crates/autumn-harvest-plugin/openapi.json",
];

/// The directory for downloaded tools: `RUNNER_TEMP` in Actions, else
/// `target/ci-tools`.
fn tool_dir() -> Result<PathBuf> {
    let dir = env::var_opt::<PathBuf>("RUNNER_TEMP")?
        .unwrap_or_else(|| repo_root().join("target").join("ci-tools"));
    std::fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
    Ok(dir)
}

/// The download path of the archive that unpacks into `dest`. Its parent
/// directory exists on return, so a fresh `RUNNER_TEMP` subdirectory works.
pub fn archive_path(dest: &Path) -> Result<PathBuf> {
    let archive = dest.with_extension("tar.gz");
    if let Some(parent) = archive.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("creating {}", parent.display()))?;
    }
    Ok(archive)
}

/// Downloads `url`, checks its SHA-256, and unpacks the archive into `dest`.
pub fn fetch_tar_gz(url: &str, sha256: &str, dest: &Path) -> Result<()> {
    let archive = archive_path(dest)?;
    println!("$ download {url}");
    http::download(url, &archive)?;
    hash::verify_sha256_file(&archive, sha256)
        .with_context(|| format!("the SHA-256 of {url} does not match the pin"))?;
    std::fs::create_dir_all(dest)?;
    // `tar` and not `smop::archive`: that feature also pulls in `zip` with
    // its bzip2 and ppmd codecs, whose licenses cargo-deny refuses.
    sh::cmd("tar")
        .arg("-xzf")
        .arg(&archive)
        .arg("-C")
        .arg(dest)
        .echo()
        .run()
}

/// The download URL of the pinned Prometheus archive.
pub fn prometheus_url() -> String {
    format!(
        "https://github.com/prometheus/prometheus/releases/download/v{PROMETHEUS_VERSION}/prometheus-{PROMETHEUS_VERSION}.linux-amd64.tar.gz"
    )
}

/// The download URL of the pinned Helm archive.
pub fn helm_url() -> String {
    format!("https://get.helm.sh/helm-v{HELM_VERSION}-linux-amd64.tar.gz")
}

/// Runs `promtool check rules` and `promtool test rules` on each pair of
/// [`PROMTOOL_RULES`].
pub fn promtool() -> Result<ExitCode> {
    let dest = tool_dir()?.join(format!("prometheus-{PROMETHEUS_VERSION}"));
    fetch_tar_gz(&prometheus_url(), PROMETHEUS_SHA256, &dest)?;
    let promtool = dest
        .join(format!("prometheus-{PROMETHEUS_VERSION}.linux-amd64"))
        .join("promtool");
    for (rules, test) in PROMTOOL_RULES {
        sh::cmd(&promtool)
            .args(["check", "rules", rules])
            .dir(repo_root())
            .echo()
            .run()?;
        sh::cmd(&promtool)
            .args(["test", "rules", test])
            .dir(repo_root())
            .echo()
            .run()?;
    }
    Ok(ExitCode::SUCCESS)
}

/// Lints the worker chart, then runs the worker image contract audit.
///
/// `helm lint --strict` checks the chart with its lint values. The audit
/// renders the chart with `helm template`, and `HELM` points it at the
/// pinned binary. The pin stops a new Helm release from failing the lint job
/// (issue #1989).
pub fn worker_chart() -> Result<ExitCode> {
    let dest = tool_dir()?.join(format!("helm-{HELM_VERSION}"));
    fetch_tar_gz(&helm_url(), HELM_SHA256, &dest)?;
    let helm = dest.join("linux-amd64").join("helm");
    sh::cmd(&helm)
        .args(["lint", "--strict", WORKER_CHART, "-f", WORKER_CHART_VALUES])
        .dir(repo_root())
        .echo()
        .run()?;
    for args in [
        &["audit", "worker-image-contract", "--self-test"][..],
        &["audit", "worker-image-contract"][..],
    ] {
        sh::cmd(std::env::current_exe()?)
            .args(args)
            .env("HELM", &helm)
            .dir(repo_root())
            .echo()
            .run()?;
    }
    Ok(ExitCode::SUCCESS)
}

/// Installs the pinned validator with pip, then validates each document of
/// [`OPENAPI_DOCUMENTS`].
pub fn openapi_validate() -> Result<ExitCode> {
    let python = if path::which("python3").is_ok() {
        "python3"
    } else {
        "python"
    };
    sh::cmd(python)
        .args([
            "-m",
            "pip",
            "install",
            "--quiet",
            "--disable-pip-version-check",
            OPENAPI_VALIDATOR,
        ])
        .echo()
        .run()?;
    for document in OPENAPI_DOCUMENTS {
        sh::cmd(python)
            .args(["-m", "openapi_spec_validator", document])
            .dir(repo_root())
            .echo()
            .run()?;
    }
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_archive_directory_is_created() {
        let dir = fs::temp_dir().unwrap();
        let dest = dir.path().join("fc").join("release");
        let archive = archive_path(&dest).unwrap();
        assert_eq!(archive, dir.path().join("fc").join("release.tar.gz"));
        assert!(archive.parent().unwrap().is_dir());
    }

    #[test]
    fn each_pinned_sha_is_a_sha256() {
        for sha in [PROMETHEUS_SHA256, HELM_SHA256] {
            assert_eq!(sha.len(), 64, "{sha}");
            assert!(sha.chars().all(|c| c.is_ascii_hexdigit()), "{sha}");
        }
    }

    #[test]
    fn each_checked_file_exists() {
        let files = PROMTOOL_RULES
            .iter()
            .flat_map(|(rules, test)| [*rules, *test])
            .chain(OPENAPI_DOCUMENTS.iter().copied())
            .chain([WORKER_CHART_VALUES]);
        for file in files {
            assert!(repo_root().join(file).is_file(), "{file}");
        }
        assert!(repo_root().join(WORKER_CHART).is_dir());
    }

    #[test]
    fn the_urls_name_the_pinned_versions() {
        assert!(prometheus_url().contains("/v3.5.0/prometheus-3.5.0.linux-amd64.tar.gz"));
        assert!(helm_url().ends_with("helm-v3.21.0-linux-amd64.tar.gz"));
    }
}
