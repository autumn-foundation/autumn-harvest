//! `cargo xtask check activities-examples`: the compile guard of
//! `docs/getting-started/activities.md`.
//!
//! The guard fails if the snippets of the activities page stop compiling
//! against the real crate.
//!
//! Mechanism this guards against: the page shows eight ```` ```rust ````
//! blocks that a reader pastes verbatim. Nothing compiled them. A changed
//! `ActivityContext` method, heartbeat helper or macro attribute then went
//! unseen until a reader pasted the block.
//!
//! Each block gets its own module, with the prelude and the stubs that the
//! prose implies. Block 6 is a `HarvestBuilder` fragment. The guard compiles
//! it against a stub `LoggingMetricsInterceptor` that calls the next link of
//! the chain. This ports `scripts/check-activities-examples.sh` of the closed
//! PR #2544, which left block 6 out.

use std::path::Path;
use std::process::ExitCode;

use smop::prelude::*;

use super::support::{self, Report, ScratchExample, SnippetCompile};
use crate::util;

const EXAMPLE_NAME: &str = "_onramp_doc_check_activities";
const PAGE: &str = "docs/getting-started/activities.md";
const BLOCKS: usize = 8;
const PRELUDE: &str = "use autumn_harvest::prelude::*;";

/// The stubs that block `n` (1-based) needs, in front of the block.
const STUBS: [&str; BLOCKS] = [
    "",
    "pub struct Rec { pub id: u64 }\n\
     fn fetch_records(_u: &str, _o: u64) -> Vec<Rec> { vec![] }\n\
     fn write_record(_r: &Rec) -> Result<(), std::io::Error> { Ok(()) }",
    "#[derive(serde::Serialize, serde::Deserialize)] pub struct Job;\n\
     async fn run_long_blocking_work(_j: &Job) -> Result<(), std::io::Error> { Ok(()) }",
    "pub struct Item { pub id: u64 }\n\
     fn load_batch(_j: &str) -> Vec<Item> { vec![] }\n\
     fn process_item(_i: &Item) -> Result<(), std::io::Error> { Ok(()) }",
    "async fn check_status(_t: &str) -> Result<String, std::io::Error> { Ok(String::new()) }",
    "struct LoggingMetricsInterceptor;\n\
     impl ActivityInterceptor for LoggingMetricsInterceptor {\n\
     \x20   fn intercept<'a>(\n\
     \x20       &'a self,\n\
     \x20       _invocation: &'a ActivityInvocation<'a>,\n\
     \x20       _ctx: &'a ActivityContext,\n\
     \x20       input: serde_json::Value,\n\
     \x20       next: ActivityInterceptorNext<'a>,\n\
     \x20   ) -> ActivityInterceptorFuture<'a> {\n\
     \x20       next.run(input)\n\
     \x20   }\n\
     }",
    "",
    "",
];

/// Arguments of `cargo xtask check activities-examples`.
#[derive(Debug, Clone, Copy, Args)]
pub struct Args {}

/// Runs `cargo xtask check activities-examples`.
pub fn run(_args: Args) -> Result<ExitCode> {
    let root = util::repo_root();
    let example = ScratchExample::claim(root.join(format!(
        "crates/autumn-harvest-plugin/examples/{EXAMPLE_NAME}.rs"
    )));
    let report = match render(&root) {
        Ok(source) => SnippetCompile {
            cargo_args: &[
                "check",
                "--quiet",
                "-p",
                "autumn-harvest-plugin",
                "--example",
                EXAMPLE_NAME,
            ],
            ok_line: "OK: activities.md snippets compile.",
            failure_head: "activities.md snippets fail",
            count_noun: "compile error(s)",
            error_prefix: "error[",
        }
        .run(&root, &example, &source)?,
        Err(report) => report,
    };
    Ok(report.emit())
}

/// Wraps one block in its own module.
///
/// The module gets the prelude unless the block imports it. Block 6 ends in
/// a builder chain with no semicolon, so it sits in a function as one
/// expression.
fn module(n: usize, block: &str) -> String {
    let prelude = if block.contains(PRELUDE) { "" } else { PRELUDE };
    let stubs = STUBS[n - 1];
    let body = if n == 6 {
        format!("fn b6() {{\nlet _ = {block}\n;\n}}")
    } else {
        block.to_owned()
    };
    format!("mod b{n} {{\n#![allow(dead_code, unused)]\n{prelude}\n{stubs}\n{body}\n}}")
}

/// Builds the example source from the page under `root`.
///
/// An `Err` holds the report of a page that does not have exactly eight
/// blocks.
fn render(root: &Path) -> std::result::Result<String, Report> {
    let doc = support::read_or_empty(&root.join(PAGE));
    let total = support::lines(&doc)
        .iter()
        .filter(|line| **line == "```rust")
        .count();
    if total != BLOCKS {
        let mut report = Report::new();
        report.fail(format!(
            "{PAGE} has {total} rust blocks, expected {BLOCKS}; update this guard to cover the new layout."
        ));
        return Err(report);
    }
    let modules: Vec<String> = (1..=BLOCKS)
        .map(|n| module(n, &support::rust_block(&doc, n)))
        .collect();
    let mut parts: Vec<&str> = vec!["#![allow(dead_code, unused)]"];
    parts.extend(modules.iter().map(String::as_str));
    parts.push("fn main() {}");
    Ok(support::echo_lines(&parts))
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;

    use super::*;

    fn fixture(blocks: usize) -> smop::fs::TempDir {
        let dir = fs::temp_dir().expect("temp dir");
        let doc = dir.path().join(PAGE);
        std::fs::create_dir_all(doc.parent().expect("parent")).expect("mkdir");
        let mut text = String::new();
        for n in 1..=blocks {
            write!(text, "```rust\nblock{n}\n```\n").expect("write");
        }
        std::fs::write(doc, text).expect("doc");
        dir
    }

    #[test]
    fn render_gives_each_block_a_module() {
        let dir = fixture(BLOCKS);
        let source = render(dir.path()).expect("render");
        for n in 1..=BLOCKS {
            assert!(source.contains(&format!("mod b{n} {{\n")), "block {n}");
        }
        assert!(source.contains("fn b6() {\nlet _ = block6\n;\n}"));
        assert!(source.contains("fn fetch_records"));
        assert!(source.ends_with("fn main() {}\n"));
    }

    #[test]
    fn a_block_that_imports_the_prelude_gets_no_second_copy() {
        let wrapped = module(1, "use autumn_harvest::prelude::*;\nfn a() {}");
        assert_eq!(wrapped.matches(PRELUDE).count(), 1);
        let wrapped = module(2, "fn a() {}");
        assert_eq!(wrapped.matches(PRELUDE).count(), 1);
    }

    #[test]
    fn a_ninth_block_asks_for_an_update() {
        let dir = fixture(BLOCKS + 1);
        let report = render(dir.path()).expect_err("too many");
        assert_eq!(report.code(), 1);
        assert!(report.stderr().contains("has 9 rust blocks, expected 8"));
    }
}
