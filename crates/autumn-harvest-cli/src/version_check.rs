//! Warns when this CLI is older than the app that it operates.
//!
//! The CLI embeds the Harvest migrations of its own version. An older CLI does
//! not know the newer ones. So `migrate status --check` found nothing pending
//! and exited `0`, while the app still needed 13 migrations. The database
//! cannot show this, because no process has applied them yet.
//!
//! Two places name the version of the app:
//!
//! - `migrate` reads the nearest `Cargo.lock`, from the current directory up,
//!   as Cargo does. A deploy host with no source tree has none. The check is
//!   then silent.
//! - `preflight` reads the `version` of the report that the server sends.
//!
//! A newer CLI is correct for both, so only an older one gives a warning.

use serde_json::Value;
use std::path::Path;

/// The version of this CLI. The workspace releases every crate at one version.
pub const CLI_VERSION: &str = env!("CARGO_PKG_VERSION");

/// A CLI that is older than the app.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaleCli {
    /// The version of this CLI.
    pub cli: String,
    /// The version of `autumn-harvest` in the app.
    pub app: String,
    /// Where the app version comes from: a lock file or the server.
    pub source: String,
}

impl std::fmt::Display for StaleCli {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { cli, app, source } = self;
        write!(
            f,
            "this harvest CLI is {cli}, but the app uses autumn-harvest {app} (from {source}). \
             Install the matching CLI: cargo install autumn-harvest-cli --locked --version {app}"
        )
    }
}

/// Reads `major.minor.patch`, with no pre-release or build part.
fn release(version: &str) -> Option<[u64; 3]> {
    let core = version.split(['-', '+']).next()?;
    let mut parts = core.split('.').map(|part| part.parse().ok());
    let release = [parts.next()??, parts.next()??, parts.next()??];
    parts.next().is_none().then_some(release)
}

/// Compares the CLI version `cli` with the app version `app`.
///
/// Returns `None` when the CLI is not older, or when a version does not parse.
/// A pre-release counts as its release.
pub fn stale_cli(cli: &str, app: &str, source: &str) -> Option<StaleCli> {
    (release(cli)? < release(app)?).then(|| StaleCli {
        cli: cli.to_owned(),
        app: app.to_owned(),
        source: source.to_owned(),
    })
}

/// Returns the newest `autumn-harvest` version in the text of a `Cargo.lock`.
///
/// Cargo writes one `name` line and then one `version` line for each package.
fn locked_version(lock: &str) -> Option<String> {
    let mut lines = lock.lines().map(str::trim);
    let mut newest = None;
    while let Some(line) = lines.next() {
        if line != r#"name = "autumn-harvest""# {
            continue;
        }
        let version = lines
            .next()
            .and_then(|line| line.strip_prefix(r#"version = ""#))
            .and_then(|rest| rest.strip_suffix('"'));
        if let Some(version) = version {
            newest = newest.max(release(version).map(|key| (key, version)));
        }
    }
    newest.map(|(_, version)| version.to_owned())
}

/// Checks the CLI version `cli` against the nearest `Cargo.lock` of `dir`.
///
/// A file that is absent, unreadable or without `autumn-harvest` gives `None`.
/// The check never fails a command on its own.
pub fn stale_for_app_in(dir: &Path, cli: &str) -> Option<StaleCli> {
    let lock = dir
        .ancestors()
        .map(|dir| dir.join("Cargo.lock"))
        .find(|lock| lock.is_file())?;
    let app = locked_version(&std::fs::read_to_string(&lock).ok()?)?;
    stale_cli(cli, &app, &lock.display().to_string())
}

/// Checks the CLI version `cli` against the server of a preflight report.
pub fn stale_for_preflight(report: &Value, cli: &str) -> Option<StaleCli> {
    let app = report.pointer("/version/version")?.as_str()?;
    stale_cli(cli, app, "the preflight report of the server")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const LOCK: &str = r#"
[[package]]
name = "autumn-harvest-macros"
version = "9.0.0"

[[package]]
name = "autumn-harvest"
version = "0.11.0"

[[package]]
name = "autumn-harvest"
version = "0.12.0"
source = "registry+https://github.com/rust-lang/crates.io-index"
"#;

    #[test]
    fn only_an_older_cli_is_stale() {
        for (cli, app, stale) in [
            ("0.11.0", "0.12.0", true),
            ("0.12.0", "0.12.1", true),
            ("0.9.0", "0.10.0", true),
            ("0.12.0", "0.12.0", false),
            ("0.13.0", "0.12.0", false),
            ("0.12.0", "0.12.0-rc.1", false),
            ("0.12.0", "main", false),
            ("0.12.0", "1.2.3.4", false),
        ] {
            assert_eq!(stale_cli(cli, app, "x").is_some(), stale, "{cli} vs {app}");
        }
    }

    #[test]
    fn the_message_names_both_versions_the_source_and_the_fix() {
        let text = stale_cli("0.11.0", "0.12.0", "/app/Cargo.lock")
            .expect("an older CLI is stale")
            .to_string();
        for part in [
            "0.11.0",
            "0.12.0",
            "/app/Cargo.lock",
            "cargo install autumn-harvest-cli --locked --version 0.12.0",
        ] {
            assert!(text.contains(part), "{text}");
        }
    }

    #[test]
    fn the_lock_file_gives_the_newest_engine_and_no_other_crate() {
        assert_eq!(locked_version(LOCK).as_deref(), Some("0.12.0"));
        assert_eq!(locked_version("[[package]]\nname = \"serde\"\n"), None);
        assert_eq!(locked_version("name = \"autumn-harvest\""), None);
    }

    #[test]
    fn the_nearest_lock_file_of_a_parent_directory_counts() {
        let app = tempfile::tempdir().expect("temp dir");
        let deep = app.path().join("deploy/scripts");
        std::fs::create_dir_all(&deep).expect("mkdir");
        assert_eq!(stale_for_app_in(&deep, "0.0.1"), None);
        std::fs::write(app.path().join("Cargo.lock"), LOCK).expect("write");
        assert!(stale_for_app_in(&deep, "0.11.0").is_some());
        assert_eq!(stale_for_app_in(&deep, "0.12.0"), None);
    }

    #[test]
    fn the_preflight_report_names_the_server_version() {
        let report = json!({ "version": { "package": "p", "version": "0.12.0" } });
        assert!(stale_for_preflight(&report, "0.11.0").is_some());
        assert_eq!(stale_for_preflight(&report, "0.12.0"), None);
        assert_eq!(stale_for_preflight(&json!({}), "0.11.0"), None);
    }
}
