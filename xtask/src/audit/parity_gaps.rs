//! `cargo xtask audit parity-gaps`: the SQLite gap lists only shrink.
//!
//! Each list in [`LISTS`] names the features that SQLite refuses today, each
//! with the issue that ports it. A test next to each list fails while the
//! code and the list disagree. That test cannot tell an old gap from a new
//! one. This gate can: it reads each list at the merge base and at the head,
//! and it fails on an entry that the head adds.
//!
//! A list that the merge base does not have is new. Its entries are the gaps
//! of the day it lands, so the gate reports it and passes. A list that the
//! head no longer has is a finding, so a rename cannot skip the ratchet.
//!
//! Without `--base`, the gate only checks that each list parses.
//!
//! Usage: `cargo xtask audit parity-gaps [--base <ref>] [--self-test]`.

use std::collections::BTreeSet;
use std::path::Path;
use std::process::ExitCode;

use smop::prelude::*;

use crate::util::repo_root;

/// Arguments of `cargo xtask audit parity-gaps`.
#[derive(Debug, Clone, Args)]
pub struct Args {
    /// Compare against the merge base of this ref and `HEAD`.
    #[arg(long)]
    pub base: Option<String>,
    /// Run the fixtures instead of the real tree.
    #[arg(long)]
    pub self_test: bool,
}

/// Each gap list: the file that holds it, and the name of its `const`.
const LISTS: &[(&str, &str)] = &[
    (
        "crates/autumn-harvest-sqlite/src/runtime/parity.rs",
        "RUNTIME_GAPS",
    ),
    (
        "crates/autumn-harvest-conformance/tests/conformance/coverage.rs",
        "COMMAND_GAPS",
    ),
    (
        "crates/autumn-harvest-plugin/src/sqlite/parity.rs",
        "OPTION_GAPS",
    ),
    (
        "crates/autumn-harvest-plugin/tests/sqlite_plugin/route_parity.rs",
        "ROUTE_GAPS",
    ),
];

/// The entry keys of the list `name` in `source`.
///
/// Returns `None` when the source has no such list. It also returns `None`
/// when an entry key is not a string literal.
///
/// An entry is a `("key", issue)` tuple, so each string literal is a key.
/// rustfmt can put the key on its own line, and it can split a long key
/// with a `\` continuation. The parser skips a `//` comment line.
fn entries(source: &str, name: &str) -> Option<Vec<String>> {
    let head = format!("const {name}: &[(&str, u32)] = &[");
    let start = source.find(&head)? + head.len();
    let body = &source[start..];
    let end = body.find("];")?;
    let body: String = body[..end]
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n");
    let mut keys = Vec::new();
    let mut code = String::new();
    let mut rest = body.as_str();
    while let Some(open) = rest.find('"') {
        code.push_str(&rest[..open]);
        let (key, tail) = read_string(&rest[open + 1..])?;
        keys.push(key);
        rest = tail;
    }
    code.push_str(rest);
    // Each entry has one issue number. A key that is not a literal adds a
    // number with no string, so the counts differ and the list fails.
    let numbers = code
        .split(|c: char| !c.is_ascii_digit())
        .filter(|run| !run.is_empty())
        .count();
    (numbers == keys.len()).then_some(keys)
}

/// Read a Rust string body up to its closing quote. Returns the value and
/// the text after the quote.
fn read_string(text: &str) -> Option<(String, &str)> {
    let mut value = String::new();
    let mut chars = text.char_indices();
    while let Some((at, c)) = chars.next() {
        match c {
            '"' => return Some((value, &text[at + 1..])),
            '\\' => match chars.next()?.1 {
                '\n' => {
                    let skip = text[at + 2..]
                        .find(|c: char| !c.is_whitespace())
                        .unwrap_or(0);
                    for _ in 0..skip {
                        chars.next();
                    }
                }
                '"' => value.push('"'),
                '\\' => value.push('\\'),
                'n' => value.push('\n'),
                other => {
                    value.push('\\');
                    value.push(other);
                }
            },
            other => value.push(other),
        }
    }
    None
}

/// The findings of one list: each key that `head` adds to `base`.
///
/// `base` is `None` when the merge base has no such list.
fn added(path: &str, name: &str, base: Option<&[String]>, head: &[String]) -> Vec<String> {
    let Some(base) = base else {
        return Vec::new();
    };
    let base: BTreeSet<&String> = base.iter().collect();
    head.iter()
        .filter(|key| !base.contains(key))
        .map(|key| {
            format!("{path}: {name} gains `{key}`. A gap list only shrinks: port the feature")
        })
        .collect()
}

/// Run git in `root`, or `None` on any failure.
fn git(root: &Path, args: &[&str]) -> Option<String> {
    let output = sh::cmd("git").args(args).dir(root).output_raw().ok()?;
    if !output.status.success() {
        return None;
    }
    String::from_utf8(output.stdout).ok()
}

/// The keys of the list `name` at the commit `sha`, or `None` when that
/// commit has no such list.
///
/// The list is read at `path` first. A list that moved is found by its
/// declaration anywhere in the tree, so a move does not skip the ratchet.
fn base_entries(root: &Path, sha: &str, path: &str, name: &str) -> Option<Vec<String>> {
    let at =
        |file: &str| git(root, &["show", &format!("{sha}:{file}")]).and_then(|s| entries(&s, name));
    if let Some(keys) = at(path) {
        return Some(keys);
    }
    let declaration = format!("const {name}: &[(&str, u32)] = &[");
    let files = git(root, &["grep", "-l", "-F", &declaration, sha, "--", "*.rs"])?;
    files
        .lines()
        .filter_map(|line| line.split_once(':').map(|(_, file)| file))
        .find_map(at)
}

/// Checks the real tree and prints the findings.
fn check(base: Option<&str>) -> Result<ExitCode> {
    let root = repo_root();
    let merge_base = match base {
        Some(base) => {
            let Some(sha) = git(&root, &["merge-base", base, "HEAD"]) else {
                bail!("cannot find the merge base of {base} and HEAD");
            };
            Some(sha.trim().to_owned())
        }
        None => None,
    };
    let mut found = Vec::new();
    let mut total = 0;
    for (path, name) in LISTS {
        let source = std::fs::read_to_string(root.join(path))
            .with_context(|| format!("cannot read {path}"))?;
        let Some(head) = entries(&source, name) else {
            found.push(format!(
                "{path}: no `const {name}` list, or an entry key is not a string literal"
            ));
            continue;
        };
        total += head.len();
        let Some(sha) = &merge_base else { continue };
        let base = base_entries(&root, sha, path, name);
        if base.is_none() {
            println!("{path}: {name} is new at this change, so it is not ratcheted");
        }
        found.extend(added(path, name, base.as_deref(), &head));
    }
    for message in &found {
        println!("{message}");
    }
    println!(
        "parity-gaps: {total} gaps in {} lists, {} findings",
        LISTS.len(),
        found.len()
    );
    Ok(crate::util::gate_exit(found.is_empty()))
}

/// Exercises each case on fixtures.
fn self_test() -> Result<()> {
    let source = "const A_GAPS: &[(&str, u32)] = &[\n    (\"one\", 1),\n    (\n        \"two \\\n         words\",\n        2,\n    ),\n];\n";
    let keys = entries(source, "A_GAPS");
    ensure!(
        keys == Some(vec!["one".to_owned(), "two words".to_owned()]),
        "{keys:?}"
    );
    ensure!(entries(source, "B_GAPS").is_none(), "an absent list parses");
    let empty = entries("const C_GAPS: &[(&str, u32)] = &[];", "C_GAPS");
    ensure!(empty == Some(Vec::new()), "{empty:?}");
    let hidden = "const D_GAPS: &[(&str, u32)] = &[\n    (\"one\", 1),\n    (TWO, 2),\n];\n";
    ensure!(
        entries(hidden, "D_GAPS").is_none(),
        "a key that is not a literal is hidden"
    );
    let noted = "const E_GAPS: &[(&str, u32)] = &[\n    // a note\n    (\"one\", 1),\n];\n";
    ensure!(
        entries(noted, "E_GAPS") == Some(vec!["one".to_owned()]),
        "a comment line is not skipped"
    );

    let base = vec!["one".to_owned(), "two".to_owned()];
    let shrunk = added("f.rs", "A_GAPS", Some(&base), &["one".to_owned()]);
    ensure!(shrunk.is_empty(), "{shrunk:?}");
    let grown = added(
        "f.rs",
        "A_GAPS",
        Some(&base),
        &["one".to_owned(), "three".to_owned()],
    );
    ensure!(
        grown == ["f.rs: A_GAPS gains `three`. A gap list only shrinks: port the feature"],
        "{grown:?}"
    );
    let fresh = added("f.rs", "A_GAPS", None, &["three".to_owned()]);
    ensure!(fresh.is_empty(), "{fresh:?}");
    Ok(())
}

/// Runs `cargo xtask audit parity-gaps`.
pub fn run(args: Args) -> Result<ExitCode> {
    let Args {
        base,
        self_test: fixtures,
    } = args;
    if !fixtures {
        return check(base.as_deref());
    }
    match self_test() {
        Ok(()) => {
            println!("parity-gaps self-test: OK");
            Ok(ExitCode::SUCCESS)
        }
        Err(error) => {
            eprintln!("parity-gaps self-test failed: {error:#}");
            Ok(ExitCode::FAILURE)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_self_test_passes() -> Result<()> {
        self_test()
    }

    #[test]
    fn every_real_list_parses() {
        let root = repo_root();
        for (path, name) in LISTS {
            let source = std::fs::read_to_string(root.join(path)).unwrap();
            assert!(entries(&source, name).is_some(), "{path}: {name}");
        }
    }
}
