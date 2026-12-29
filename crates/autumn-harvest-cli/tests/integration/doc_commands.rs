//! Guards that every `harvest` command line in the docs parses against the
//! real CLI.
//!
//! A runbook is read during an incident. A command that names a removed
//! subcommand or a wrong flag costs the reader time at the worst moment. Four
//! such commands were in the docs: `build-routing compat declare`,
//! `workflow history`, `workflow cancel --dry-run` and
//! `workflow list --workflow`.
//!
//! The test parses each command and never runs it. It reads two forms:
//!
//! - A command in a fenced shell block must parse in full.
//! - An inline code span can be a mention, such as `harvest migrate`. So it
//!   can lack arguments. A subcommand or a flag that does not exist fails.
//!
//! History pages are out of scope: design records, ADRs, R&D notes, plans,
//! audits, assays, changelog fragments and performance reports. They record
//! the CLI of their own day.

use std::path::{Path, PathBuf};

use autumn_harvest_cli::Cli;
use clap::Parser as _;
use clap::error::ErrorKind;

/// Directories under `docs/` that hold records, not instructions.
const RECORDS: [&str; 10] = [
    "adr",
    "assays",
    "audits",
    "benchmarks",
    "changelog.d",
    "design",
    "ledger",
    "perf-artifacts",
    "plans",
    "rnd",
];

/// One documented command.
#[derive(Debug, PartialEq, Eq)]
struct Documented {
    line: usize,
    /// The arguments after `harvest`, as the page shows them.
    args: String,
    /// `true` for a fenced block, `false` for an inline code span.
    fenced: bool,
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("the crate is two levels below the root")
        .to_path_buf()
}

fn collect(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap_or_else(|e| panic!("read {}: {e}", dir.display())) {
        let path = entry.expect("read a directory entry").path();
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        if path.is_dir() {
            if !RECORDS.contains(&name) && name != "target" && name != "node_modules" {
                collect(&path, out);
            }
        } else if path.extension().is_some_and(|ext| ext == "md")
            && !name.starts_with("performance-")
            && name != "shipped-work.md"
        {
            out.push(path);
        }
    }
}

/// The instruction pages: the root README, `docs/` and `examples/`.
fn pages() -> Vec<PathBuf> {
    let root = repo_root();
    let mut out = vec![root.join("README.md")];
    collect(&root.join("docs"), &mut out);
    collect(&root.join("examples"), &mut out);
    out.sort();
    out
}

/// Returns the text after the `harvest` program name, when `line` runs it.
fn harvest_args(line: &str) -> Option<&str> {
    let mut rest = line.trim().trim_start_matches("$ ");
    // Skip `NAME=value` words in front of the program.
    while let Some((word, tail)) = rest.split_once(' ') {
        let is_env = word.split_once('=').is_some_and(|(name, _)| {
            !name.is_empty() && name.chars().all(|c| c.is_ascii_uppercase() || c == '_')
        });
        if !is_env {
            break;
        }
        rest = tail.trim_start();
    }
    if let Some(args) = rest.strip_prefix("harvest ") {
        return Some(args.trim());
    }
    let run = rest.strip_prefix("cargo run ")?;
    let (cargo, args) = run.split_once(" -- ")?;
    (cargo.contains("autumn-harvest-cli") && !cargo.contains("harvest-replay")).then(|| args.trim())
}

/// Returns each documented command of one page.
fn commands(page: &str) -> Vec<Documented> {
    let mut out = Vec::new();
    let mut fence: Option<bool> = None;
    let mut joined = String::new();
    let mut start = 0;
    // The prose keeps the line count, so an inline span can wrap.
    let mut prose = String::new();
    for (index, line) in page.lines().enumerate() {
        let text = line.trim();
        if let Some(lang) = text.strip_prefix("```") {
            fence = match fence {
                Some(_) => None,
                None => Some(matches!(
                    lang.trim(),
                    "" | "bash" | "sh" | "shell" | "console"
                )),
            };
            joined.clear();
            prose.push('\n');
            continue;
        }
        match fence {
            None => prose.push_str(line),
            Some(true) => {
                if joined.is_empty() {
                    start = index + 1;
                }
                if let Some(part) = text.strip_suffix('\\') {
                    joined.push_str(part);
                    joined.push(' ');
                } else {
                    joined.push_str(text);
                    if let Some(args) = harvest_args(&joined) {
                        out.push(Documented {
                            line: start,
                            args: args.to_owned(),
                            fenced: true,
                        });
                    }
                    joined.clear();
                }
            }
            Some(false) => {}
        }
        prose.push('\n');
    }
    let mut line = 1;
    for (index, span) in prose.split('`').enumerate() {
        if index % 2 == 1 && span.starts_with("harvest ") {
            let args = span.split_whitespace().skip(1).collect::<Vec<_>>();
            // `harvest is behind` is prose. A subcommand is lower case.
            if args[0].starts_with(|c: char| c.is_ascii_lowercase() || c == '-') {
                out.push(Documented {
                    line,
                    args: args.join(" "),
                    fenced: false,
                });
            }
        }
        line += span.matches('\n').count();
    }
    out
}

/// Splits `text` into words, as a shell does for quotes.
///
/// The scan stops at a comment, a pipe, a redirect or a second command.
/// Placeholders such as `<execution-id>` become `value`. Optional synopsis
/// parts such as `[--state x|y]` and `(--tool x | --all)` do not count.
fn words(text: &str, value: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut word = String::new();
    let mut open = false;
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\'' | '"' => {
                open = true;
                for inner in chars.by_ref().take_while(|inner| *inner != c) {
                    word.push(inner);
                }
            }
            '<' => {
                open = true;
                let mut depth = 1;
                for inner in chars.by_ref() {
                    depth += i32::from(inner == '<') - i32::from(inner == '>');
                    if depth == 0 {
                        break;
                    }
                }
                word.push_str(value);
            }
            '[' | '(' if !open => {
                let close = if c == '[' { ']' } else { ')' };
                let mut depth = 1;
                for inner in chars.by_ref() {
                    depth += i32::from(inner == c) - i32::from(inner == close);
                    if depth == 0 {
                        break;
                    }
                }
            }
            '#' if !open => break,
            '|' | '>' | ';' | '&' => {
                // `2>&1` leaves its descriptor number in `word`.
                if c == '>' && word.chars().all(|d| d.is_ascii_digit()) {
                    open = false;
                }
                break;
            }
            c if c.is_whitespace() => {
                if open {
                    out.push(std::mem::take(&mut word));
                    open = false;
                }
            }
            c => {
                open = true;
                word.push(c);
            }
        }
    }
    if open {
        out.push(word);
    }
    out
}

/// Returns the parse error of `command`, or `None` when it is correct.
fn defect(command: &Documented) -> Option<String> {
    // An id placeholder is a number in some commands and a UUID in others.
    let mut last = None;
    for value in ["1", "00000000-0000-0000-0000-000000000001"] {
        let mut args = words(&command.args, value);
        if args.iter().any(|arg| arg == "..." || arg == "…") {
            // `harvest workflow ...` stands for any workflow command.
            return None;
        }
        if !command.fenced {
            // `--break-at-*` names a family of flags.
            args.retain(|arg| !arg.ends_with('*'));
        }
        if command.fenced
            && args.first().is_some_and(|arg| arg == "migrate")
            && !args.iter().any(|arg| arg == "--database-url")
        {
            // The pages set `HARVEST_DATABASE_URL`, and the test does not.
            args.extend(["--database-url", "postgres://localhost/x"].map(str::to_owned));
        }
        let error = match Cli::try_parse_from(std::iter::once("harvest".to_owned()).chain(args)) {
            Ok(_) => return None,
            Err(error) => error,
        };
        let correct = match error.kind() {
            ErrorKind::DisplayHelp | ErrorKind::DisplayVersion => true,
            ErrorKind::UnknownArgument | ErrorKind::InvalidSubcommand => false,
            _ => !command.fenced,
        };
        if correct {
            return None;
        }
        last = Some(error.to_string());
    }
    last
}

#[test]
fn every_documented_command_parses() {
    let root = repo_root();
    let mut fenced = 0;
    let mut inline = 0;
    let mut defects = Vec::new();
    for page in pages() {
        let text = std::fs::read_to_string(&page)
            .unwrap_or_else(|e| panic!("read {}: {e}", page.display()));
        for command in commands(&text) {
            if command.fenced {
                fenced += 1;
            } else {
                inline += 1;
            }
            if let Some(error) = defect(&command) {
                let shown = page.strip_prefix(&root).unwrap_or(&page).display();
                let error = error.lines().next().unwrap_or_default();
                defects.push(format!(
                    "{shown}:{}: harvest {}\n    {error}",
                    command.line, command.args
                ));
            }
        }
    }
    println!(
        "documented commands: fenced={fenced} inline={inline} broken={}",
        defects.len()
    );
    // A scan that finds few commands has lost its input.
    assert!(fenced > 200, "found only {fenced} fenced commands");
    assert!(inline > 200, "found only {inline} inline commands");
    assert!(
        defects.is_empty(),
        "{} documented `harvest` commands do not parse:\n{}",
        defects.len(),
        defects.join("\n")
    );
}

#[test]
fn a_fenced_command_joins_continuations_and_drops_the_shell_part() {
    let page = "text\n```bash\nX=1 harvest dlq list \\\n  --limit 25 | jq . # all\ncargo run -p autumn-harvest-cli -- health\n```\n```rust\nharvest nope\n```\n";
    let found = commands(page);
    assert_eq!(found.len(), 2);
    assert_eq!(found[0].line, 3);
    assert_eq!(words(&found[0].args, "1"), ["dlq", "list", "--limit", "25"]);
    assert_eq!(found[1].args, "health");
}

#[test]
fn words_handles_quotes_placeholders_and_optional_parts() {
    assert_eq!(
        words(
            "a --json '{\"x\": [1]}' <id> [--state a|b] --s <[ID=]DSN>",
            "7"
        ),
        ["a", "--json", "{\"x\": [1]}", "7", "--s", "7"]
    );
}

#[test]
fn a_wrong_subcommand_or_flag_fails_in_both_forms() {
    for args in ["workflow history <id>", "workflow list --workflow <name>"] {
        for fenced in [true, false] {
            let command = Documented {
                line: 1,
                args: args.to_owned(),
                fenced,
            };
            assert!(defect(&command).is_some(), "{args} fenced={fenced}");
        }
    }
}

#[test]
fn an_inline_mention_can_lack_arguments_and_a_fenced_command_cannot() {
    for (fenced, broken) in [(true, true), (false, false)] {
        let command = Documented {
            line: 1,
            args: "workflow get".to_owned(),
            fenced,
        };
        assert_eq!(defect(&command).is_some(), broken);
    }
}
