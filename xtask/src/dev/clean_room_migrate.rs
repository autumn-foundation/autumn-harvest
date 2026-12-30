//! `cargo xtask dev clean-room-migrate`: the clean-room run of the
//! production migration step (Onramp harness).
//!
//! The `dev` profile applies migrations at boot. Every other profile only
//! warns, so a deploy needs one command that applies them. Chapter 10 names
//! that command. This harness runs it as written, against an empty database,
//! and then looks for the tables.
//!
//! The steps:
//!
//! 1. `extract`: read the command from the "Every other profile" item of the
//!    "Migrations" section of Chapter 10. The first bash block of the item is
//!    the command. An item with no block gives its first inline `autumn ...`
//!    command.
//! 2. `build`: paste the Chapter 1 and 2 app, and build it against crates.io.
//!    `--app-bin` skips this step and uses a binary that exists.
//! 3. `migrate`: run the command with `bash` in a deploy directory. That
//!    directory holds the binary, as `./harvest-tutorial`, and nothing else.
//!    `AUTUMN_DATABASE__URL` and `AUTUMN_PROFILE=prod` describe the deploy.
//! 4. `verify`: ask Postgres for one table of each set that `HarvestPlugin`
//!    registers in the `embedded` mode.
//!
//! A command that exits 0 and creates no Harvest table fails at step 4. That
//! is the defect that this harness found: `autumn migrate` cannot see the
//! migrations of a plugin, because they live in the compiled app.
//!
//! The database must hold no Harvest table, or the run proves nothing. Step 3
//! does not start then. `psql` must be on `PATH`.
//!
//! Usage: `cargo xtask dev clean-room-migrate --database-url URL
//! [--app-bin FILE] [--log FILE]`.
//!
//! Exit code: 0 when every step passes, 1 otherwise, 2 for a usage error.

use std::fs::File;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

use regex::Regex;
use smop::prelude::*;

use super::clean_room_getting_started::{Steps, paste, read_chapter, step_cargo};
use crate::util::repo_root;

const CH1: &str = "docs/getting-started/01-project-skeleton.md";
const CH2: &str = "docs/getting-started/02-first-workflow.md";
const CH10: &str = "docs/getting-started/10-operations.md";

/// The package name of the Chapter 1 app, and so the name of its binary.
const APP: &str = "harvest-tutorial";

/// One table of each migration set that the plugin registers when Harvest
/// shares the application database: the core, the outbox and the connector
/// dead letters.
const TABLES: [&str; 3] = [
    "harvest_workflow_executions",
    "harvest_workflow_outbox",
    "harvest_connector_dead_letters",
];

/// Arguments of `cargo xtask dev clean-room-migrate`.
#[derive(Debug, Args)]
pub struct Args {
    /// An empty Postgres database.
    #[arg(long)]
    pub database_url: String,
    /// A built app that mounts `HarvestPlugin`. The default builds the
    /// Chapter 1 and 2 app from crates.io.
    #[arg(long)]
    pub app_bin: Option<PathBuf>,
    /// The TSV step log. The default is a file in the temporary work
    /// directory.
    #[arg(long)]
    pub log: Option<String>,
}

/// Returns the production migration command of Chapter 10.
///
/// # Errors
///
/// Returns a message when the chapter has no such item, or when the item
/// names no command.
pub fn documented_command(chapter: &str) -> Result<String> {
    let item: Vec<&str> = chapter
        .lines()
        .skip_while(|line| *line != "## Migrations")
        .skip_while(|line| !line.starts_with("- **Every other profile**"))
        .enumerate()
        .take_while(|(index, line)| *index == 0 || line.is_empty() || line.starts_with("  "))
        .map(|(_, line)| line.strip_prefix("  ").unwrap_or(line))
        .collect();
    ensure!(
        !item.is_empty(),
        "{CH10} has no \"Every other profile\" item under \"## Migrations\""
    );
    let item = item.join("\n");
    let fence = Regex::new(r"(?s)```bash\n(.*?)```")?;
    let inline = Regex::new(r"`(autumn [^`]+)`")?;
    fence
        .captures(&item)
        .or_else(|| inline.captures(&item))
        .map(|found| found[1].trim().to_owned())
        .with_context(|| format!("the \"Every other profile\" item of {CH10} names no command"))
}

/// Returns each table of `tables` that `url` does not hold.
pub fn missing_tables(url: &str, tables: &[&'static str]) -> Result<Vec<&'static str>> {
    let mut missing = Vec::new();
    for &table in tables {
        let output = Command::new("psql")
            .env("PGCONNECT_TIMEOUT", "10")
            .args(["-XtAc", &format!("SELECT to_regclass('{table}') IS NULL")])
            .arg(url)
            .output()
            .context("cannot run psql")?;
        ensure!(
            output.status.success(),
            "psql failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
        if String::from_utf8_lossy(&output.stdout).trim() == "t" {
            missing.push(table);
        }
    }
    Ok(missing)
}

/// Pastes the Chapter 1 and 2 app into `krate`.
fn paste_app(repo: &Path, krate: &Path) -> Result<()> {
    let pasted = paste(
        &read_chapter(&repo.join(CH1))?,
        &read_chapter(&repo.join(CH2))?,
    )?;
    std::fs::create_dir_all(krate.join("src")).context("cannot create the crate")?;
    std::fs::write(krate.join("Cargo.toml"), &pasted.cargo_toml)?;
    std::fs::write(krate.join("src/main.rs"), &pasted.main_rs)?;
    Ok(())
}

/// Runs `cargo xtask dev clean-room-migrate`.
pub fn run(args: Args) -> Result<ExitCode> {
    let repo = repo_root();
    let missing = missing_tables(&args.database_url, &TABLES)?;
    if missing.len() != TABLES.len() {
        eprintln!("--database-url must name a database with no Harvest table");
        return Ok(ExitCode::from(2));
    }
    let work = smop::fs::temp_dir()?;
    let log = args
        .log
        .filter(|file| !file.is_empty())
        .unwrap_or_else(|| work.path().join("steps.tsv").display().to_string());
    if File::create(&log)
        .and_then(|mut file| file.write_all(b"step\texit\tseconds\tcommand\n"))
        .is_err()
    {
        eprintln!("cannot create the log file: {log}");
        return Ok(ExitCode::from(2));
    }
    let mut steps = Steps {
        work: work.path().to_path_buf(),
        log: PathBuf::from(&log),
        count: 0,
        failures: 0,
        seconds: 0,
    };
    let krate = work.path().join("crate");
    let deploy = work.path().join("deploy");
    std::fs::create_dir_all(&deploy).context("cannot create the deploy directory")?;

    let mut command = String::new();
    let mut ok = steps.record(
        "extract",
        &format!("read the production migration command of {CH10}"),
        |_| {
            command = documented_command(&read_chapter(&repo.join(CH10))?)?;
            Ok(())
        },
    )?;
    let mut binary = args.app_bin.clone();
    if ok && binary.is_none() {
        paste_app(&repo, &krate)?;
        // A fixed target directory gives the binary a known path.
        let target = work.path().join("target");
        ok = steps.command(
            "build",
            step_cargo(&repo, &krate)
                .env("CARGO_TARGET_DIR", &target)
                .args(["build", "--quiet", "--message-format=short"]),
        )?;
        binary = Some(target.join("debug").join(APP));
    }
    if ok && let Some(binary) = binary {
        std::fs::copy(&binary, deploy.join(APP))
            .with_context(|| format!("cannot copy {}", binary.display()))?;
        ok = steps.command(
            "migrate",
            Command::new("bash")
                .current_dir(&deploy)
                .env_remove("AUTUMN_MANIFEST_DIR")
                .env("AUTUMN_PROFILE", "prod")
                .env("AUTUMN_DATABASE__URL", &args.database_url)
                .args(["-euc", &command]),
        )?;
        ok = ok
            && steps.record("verify", &format!("find {}", TABLES.join(" ")), |_| {
                let missing = missing_tables(&args.database_url, &TABLES)?;
                ensure!(
                    missing.is_empty(),
                    "the documented command exited 0, but these tables do not exist: {}",
                    missing.join(", ")
                );
                Ok(())
            })?;
    }

    println!(
        "clean-room mode=migrate steps={} failures={} seconds={} log={log}",
        steps.count, steps.failures, steps.seconds
    );
    let text = std::fs::read(&log).with_context(|| format!("cannot read {log}"))?;
    std::io::stdout()
        .write_all(&text)
        .context("cannot print the log")?;
    drop(work);
    Ok(crate::util::gate_exit(steps.failures == 0 && ok))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bash_block_of_the_item_is_the_command() {
        let chapter = "## Migrations\n\n- **`dev` profile** — `autumn dev`.\n- **Every other profile** — not `autumn migrate`:\n\n  ```bash\n  X=1 ./app\n  ```\n\n  More.\n\nTwo cases:\n\n```bash\nother\n```\n";
        assert_eq!(documented_command(chapter).unwrap(), "X=1 ./app");
    }

    #[test]
    fn an_item_with_no_block_gives_its_inline_command() {
        let chapter = "## Migrations\n- **Every other profile** — run\n  `autumn migrate` first.\n\nNext\n\n```bash\nother\n```\n";
        assert_eq!(documented_command(chapter).unwrap(), "autumn migrate");
    }

    #[test]
    fn a_chapter_with_no_item_or_no_command_fails() {
        assert!(documented_command("## Migrations\n").is_err());
        let err = documented_command("## Migrations\n- **Every other profile** — no command.\n")
            .unwrap_err()
            .to_string();
        assert!(err.contains("names no command"), "{err}");
    }

    #[test]
    fn this_checkout_documents_the_one_shot_run_of_the_app() {
        let chapter = read_chapter(&repo_root().join(CH10)).unwrap();
        assert_eq!(
            documented_command(&chapter).unwrap(),
            format!("AUTUMN_MIGRATE=1 ./{APP}")
        );
    }
}
