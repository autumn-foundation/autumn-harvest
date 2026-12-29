//! `cargo xtask dev clean-room-cli`: the clean-room run of the documented
//! `harvest` CLI steps (Onramp harness).
//!
//! The getting-started chapters tell the reader to run `harvest ...`. A
//! reader who builds an app from crates.io has no checkout of this
//! repository, so `cargo run -p autumn-harvest-cli` is not available. This
//! harness follows the chapters from an empty directory, as that reader does.
//!
//! The steps:
//!
//! 1. `extract`: read the `cargo install autumn-harvest-cli` command from
//!    Chapter 10.
//! 2. `install`: run that command, with a temporary install root on `PATH`.
//!    `--cli-bin` skips this step and uses a binary that exists.
//! 3. `new`: run the `harvest new` shortcut of Chapter 1.
//! 4. `migrate`: run the Chapter 10 blocks that pass `--include-dir`, in the
//!    new app. `HARVEST_DATABASE_URL` names the database.
//! 5. `verify`: ask Postgres for a core table and the connector table.
//!
//! A failed step does not stop the run. A reader who finds no install
//! command goes on to type the next command, and gets `command not found`.
//!
//! The database must hold no Harvest table, or the run proves nothing.
//! `bash`, `jq` and `psql` must be on `PATH`. Remove an installed `harvest`
//! from `PATH` first, because it hides a missing install step.
//!
//! The run needs the version in `harvest new` on crates.io. A release pull
//! request names a version that is not published yet, so CI does not run
//! this harness. The `doc_commands` tests of the CLI crate run in CI.
//!
//! Usage: `cargo xtask dev clean-room-cli --database-url URL
//! [--cli-bin FILE] [--log FILE]`.
//!
//! Exit code: 0 when every step passes, 1 otherwise, 2 for a usage error.

use std::ffi::OsString;
use std::fs::File;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

use regex::Regex;
use smop::prelude::*;

use super::clean_room_getting_started::{Steps, read_chapter, step_cargo};
use super::clean_room_migrate::missing_tables;
use crate::util::repo_root;

const CH1: &str = "docs/getting-started/01-project-skeleton.md";
const CH10: &str = "docs/getting-started/10-operations.md";

/// The project name that replaces `<name>` in the Chapter 1 command.
const APP: &str = "harvest-demo";

/// One table of the set that the CLI embeds, and the table of the set that
/// `--include-dir` adds.
const TABLES: [&str; 2] = [
    "harvest_workflow_executions",
    "harvest_connector_dead_letters",
];

/// Arguments of `cargo xtask dev clean-room-cli`.
#[derive(Debug, Args)]
pub struct Args {
    /// An empty Postgres database.
    #[arg(long)]
    pub database_url: String,
    /// A built `harvest` binary. The default runs the documented install
    /// command.
    #[arg(long)]
    pub cli_bin: Option<PathBuf>,
    /// The TSV step log. The default is a file in the temporary work
    /// directory.
    #[arg(long)]
    pub log: Option<String>,
}

/// Returns the body of each `bash` block of `chapter`. The body loses the
/// indentation of its fence.
fn bash_blocks(chapter: &str) -> Result<Vec<String>> {
    let fence = Regex::new(r"(?ms)^( *)```bash\n(.*?)^ *```")?;
    Ok(fence
        .captures_iter(chapter)
        .map(|caps| {
            let indent = &caps[1];
            caps[2]
                .lines()
                .map(|line| line.strip_prefix(indent).unwrap_or(line))
                .collect::<Vec<_>>()
                .join("\n")
        })
        .collect())
}

/// Returns the install command of `chapter`.
///
/// # Errors
///
/// Returns a message when no `bash` block installs the CLI.
fn install_command(chapter: &str) -> Result<String> {
    bash_blocks(chapter)?
        .iter()
        .flat_map(|block| block.lines())
        .find(|line| line.starts_with("cargo install") && line.contains("autumn-harvest-cli"))
        .map(str::to_owned)
        .with_context(|| format!("{CH10} has no `cargo install autumn-harvest-cli` command"))
}

/// Returns the `harvest new` command of `chapter`, with [`APP`] as the name.
///
/// # Errors
///
/// Returns a message when the chapter does not name the command.
fn new_command(chapter: &str) -> Result<String> {
    ensure!(
        chapter.contains("`harvest new <name>`"),
        "{CH1} has no `harvest new <name>` command"
    );
    Ok(format!("harvest new {APP}"))
}

/// Joins the `--include-dir` blocks of `chapter` into one script. A reader
/// pastes them into one terminal, so a later block sees earlier variables.
///
/// # Errors
///
/// Returns a message when no block passes `--include-dir`.
fn migrate_script(chapter: &str) -> Result<String> {
    let found: Vec<String> = bash_blocks(chapter)?
        .into_iter()
        .filter(|block| block.contains("harvest migrate") && block.contains("--include-dir"))
        .collect();
    ensure!(
        !found.is_empty(),
        "{CH10} has no `harvest migrate` block with `--include-dir`"
    );
    Ok(found.join("\n"))
}

/// Returns `PATH` with `bin` in front.
fn path_with(bin: &Path) -> Result<OsString> {
    let old = std::env::var_os("PATH").unwrap_or_default();
    std::env::join_paths(std::iter::once(bin.to_path_buf()).chain(std::env::split_paths(&old)))
        .context("cannot build PATH")
}

/// Runs `cargo xtask dev clean-room-cli`.
pub fn run(args: Args) -> Result<ExitCode> {
    let repo = repo_root();
    if missing_tables(&args.database_url, &TABLES)?.len() != TABLES.len() {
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
    let root = work.path().join("root");
    let bin = root.join("bin");
    let desk = work.path().join("desk");
    for dir in [&bin, &desk] {
        std::fs::create_dir_all(dir).with_context(|| format!("cannot create {}", dir.display()))?;
    }
    let path = path_with(&bin)?;
    let ch1 = read_chapter(&repo.join(CH1))?;
    let ch10 = read_chapter(&repo.join(CH10))?;

    // The shell inherits the toolchain rule of `step_cargo`.
    let shell = |dir: &Path, script: &str| {
        let mut command = Command::new("bash");
        command.current_dir(dir);
        for (key, value) in step_cargo(&repo, dir).get_envs() {
            match value {
                Some(value) => command.env(key, value),
                None => command.env_remove(key),
            };
        }
        command
            .env("PATH", &path)
            .env("CARGO_INSTALL_ROOT", &root)
            .env("HARVEST_DATABASE_URL", &args.database_url)
            .args(["-euc", script]);
        command
    };

    let mut install = None;
    steps.record(
        "extract",
        &format!("read the CLI install command of {CH10}"),
        |_| {
            install = Some(install_command(&ch10)?);
            Ok(())
        },
    )?;
    if let Some(binary) = &args.cli_bin {
        std::fs::copy(binary, bin.join("harvest"))
            .with_context(|| format!("cannot copy {}", binary.display()))?;
    } else if let Some(command) = install {
        steps.command("install", &mut shell(&desk, &command))?;
    }
    steps.command("new", &mut shell(&desk, &new_command(&ch1)?))?;
    let app = desk.join(APP);
    std::fs::create_dir_all(&app).context("cannot create the app directory")?;
    steps.command("migrate", &mut shell(&app, &migrate_script(&ch10)?))?;
    steps.record("verify", &format!("find {}", TABLES.join(" ")), |_| {
        let missing = missing_tables(&args.database_url, &TABLES)?;
        ensure!(
            missing.is_empty(),
            "these tables do not exist: {}",
            missing.join(", ")
        );
        Ok(())
    })?;

    println!(
        "clean-room mode=cli steps={} failures={} seconds={} log={log}",
        steps.count, steps.failures, steps.seconds
    );
    let text = std::fs::read(&log).with_context(|| format!("cannot read {log}"))?;
    std::io::stdout()
        .write_all(&text)
        .context("cannot print the log")?;
    drop(work);
    Ok(crate::util::gate_exit(steps.failures == 0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_indented_block_loses_the_indent_of_its_fence() {
        let chapter = "- item\n\n  ```bash\n  a \\\n    b\n  ```\n\n```bash\nc\n```\n";
        assert_eq!(bash_blocks(chapter).unwrap(), ["a \\\n  b", "c"]);
    }

    #[test]
    fn the_install_command_comes_from_a_block_and_not_from_prose() {
        let prose = "Run `cargo install autumn-harvest-cli`.\n";
        assert!(install_command(prose).is_err());
        let block = "```bash\ncargo install autumn-harvest-cli --locked\n```\n";
        assert_eq!(
            install_command(block).unwrap(),
            "cargo install autumn-harvest-cli --locked"
        );
    }

    #[test]
    fn the_migrate_script_joins_only_the_include_dir_blocks() {
        let chapter = "```bash\nharvest migrate run\n```\n```bash\nd=x\nharvest migrate run --include-dir $d\n```\n```bash\nharvest migrate status --include-dir $d\n```\n";
        assert_eq!(
            migrate_script(chapter).unwrap(),
            "d=x\nharvest migrate run --include-dir $d\nharvest migrate status --include-dir $d"
        );
        assert!(migrate_script("no block").is_err());
    }

    #[test]
    fn this_checkout_documents_each_step() {
        let repo = repo_root();
        assert!(new_command(&read_chapter(&repo.join(CH1)).unwrap()).is_ok());
        assert!(migrate_script(&read_chapter(&repo.join(CH10)).unwrap()).is_ok());
    }
}
