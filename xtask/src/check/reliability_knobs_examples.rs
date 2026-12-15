//! `cargo xtask check reliability-knobs-examples`: the compile guard of
//! chapter 7 (reliability knobs).
//!
//! The guard fails if the snippets of chapter 7 stop compiling against the
//! real crate.
//!
//! Mechanism this guards against: the chapter shows retry, timeout, SLA,
//! continue-as-new and versioning code that a reader pastes verbatim. Nothing
//! compiled it. A reader then met each drift as a compile error. The drift
//! can be in a `WorkerConfig` builder, an attribute key of `#[activity]` or
//! `#[workflow]`, or a `WorkflowContext` method.
//!
//! The guard extracts the eleven ```` ```rust ```` blocks. It wraps them with
//! the imports and type stubs that the chapter implies, and compiles the
//! result. Nothing runs, because the blocks need a live context. A
//! `{ /* … */ }` body elides code in the chapter, so the wrapper puts
//! `todo!()` in its place. The wrapper edits nothing else in a block. This
//! ports `scripts/check-reliability-knobs-examples.sh` of the closed PR #2348.

use std::path::Path;
use std::process::ExitCode;

use smop::prelude::*;

use super::support::{self, Report, ScratchExample, SnippetCompile};
use crate::util;

const EXAMPLE_NAME: &str = "_onramp_doc_check_reliability_knobs";
const CH7: &str = "docs/getting-started/07-reliability-knobs.md";
const BLOCKS: usize = 11;
const ELIDED_BODY: &str = "/* … */";

/// Arguments of `cargo xtask check reliability-knobs-examples`.
#[derive(Debug, Clone, Copy, Args)]
pub struct Args {}

/// Runs `cargo xtask check reliability-knobs-examples`.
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
            ok_line: "OK: chapter 7 snippets compile.",
            failure_head: "chapter 7 snippets fail",
            count_noun: "compile error(s)",
            error_prefix: "error[",
        }
        .run(&root, &example, &source)?,
        Err(report) => report,
    };
    Ok(report.emit())
}

/// Builds the example source from chapter 7 under `root`.
///
/// An `Err` holds the report of a chapter that does not have exactly eleven
/// blocks.
#[allow(
    clippy::literal_string_with_formatting_args,
    reason = "the braces belong to the generated example, which formats them itself"
)]
fn render(root: &Path) -> std::result::Result<String, Report> {
    let doc = support::read_or_empty(&root.join(CH7));
    let blocks: Vec<String> = (1..=BLOCKS)
        .map(|n| support::rust_block(&doc, n).replace(ELIDED_BODY, "todo!()"))
        .collect();
    if let Some(missing) = blocks.iter().position(String::is_empty) {
        let mut report = Report::new();
        report.fail(format!(
            "could not extract rust block {} of {CH7}; has the chapter been restructured? Update this guard.",
            missing + 1
        ));
        return Err(report);
    }
    if !support::rust_block(&doc, BLOCKS + 1).is_empty() {
        let mut report = Report::new();
        report.fail(format!(
            "{CH7} has more than {BLOCKS} rust blocks; extend this guard."
        ));
        return Err(report);
    }
    // Block 9 ends with `.build();`, which needs a database. The guard checks
    // the builder chain up to that call.
    let builder = blocks[8]
        .strip_suffix(".build();")
        .unwrap_or(&blocks[8])
        .to_owned();
    let builder = format!("let _ = {builder};");
    let mut parts: Vec<&str> = vec![
        "#![allow(dead_code, unused)]",
        "use autumn_harvest::prelude::*;",
        "use autumn_harvest::{AdaptiveLimitConfig, AdaptiveLimitPolicy};",
        "use serde::{Deserialize, Serialize};",
        "use std::time::Duration;",
        "#[derive(Serialize, Deserialize)] struct PaymentRequest;",
        "#[derive(Serialize, Deserialize)] struct PaymentId;",
        "#[derive(Serialize, Deserialize)] struct ApiRequest;",
        "#[derive(Serialize, Deserialize, Default)] struct ApiResponse;",
        "#[derive(Serialize, Deserialize)] struct Input;",
        "#[derive(Serialize, Deserialize)] struct SubState;",
        "#[derive(Serialize, Deserialize)] struct SyncState;",
        "struct HttpClient;",
        "struct HttpResponse;",
        "struct HeaderValue;",
        "impl HeaderValue { fn to_str(&self) -> Result<&str, std::io::Error> { Ok(\"1\") } }",
        "impl HttpResponse {",
        "    fn status(&self) -> u16 { 200 }",
        "    fn headers(&self) -> std::collections::HashMap<String, HeaderValue> { Default::default() }",
        "    async fn json<T: Default>(self) -> Result<T, std::io::Error> { Ok(T::default()) }",
        "}",
        "impl HttpClient {",
        "    async fn post<T>(&self, _: &T) -> Result<HttpResponse, std::io::Error> { Ok(HttpResponse) }",
        "}",
        "fn b1() -> WorkerConfig {",
        &blocks[0],
        "}",
        "fn b2() -> WorkerConfig {",
        &blocks[1],
        "}",
        "fn b3() -> WorkerConfig {",
        &blocks[2],
        "}",
    ];
    let modules: Vec<String> = (4..=8)
        .map(|n| format!("mod block_{n} {{ use super::*;\n{}\n}}", blocks[n - 1]))
        .collect();
    parts.extend(modules.iter().map(String::as_str));
    parts.extend([
        "fn b9() {",
        &builder,
        "}",
        "async fn b10(ctx: &WorkflowContext, input: serde_json::Value) -> HarvestResult<()> {",
        &blocks[9],
        "Ok(())",
        "}",
        "fn b11(ctx: &WorkflowContext) {",
        &blocks[10],
        "}",
        "fn main() {}",
    ]);
    Ok(support::echo_lines(&parts))
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;

    use super::*;

    fn fixture(bodies: &[&str]) -> smop::fs::TempDir {
        let dir = fs::temp_dir().expect("temp dir");
        let doc = dir.path().join(CH7);
        std::fs::create_dir_all(doc.parent().expect("parent")).expect("mkdir");
        let mut text = String::new();
        for body in bodies {
            write!(text, "```rust\n{body}\n```\n").expect("write");
        }
        std::fs::write(doc, text).expect("doc");
        dir
    }

    fn numbered(count: usize) -> Vec<String> {
        (1..=count).map(|n| format!("block{n}")).collect()
    }

    #[test]
    fn render_wraps_each_block_in_its_slot() {
        let mut bodies = numbered(BLOCKS);
        bodies[3] = "fn f() { /* … */ }".to_owned();
        bodies[8] = "HarvestBuilder::new()\n    .x()\n    .build();".to_owned();
        let refs: Vec<&str> = bodies.iter().map(String::as_str).collect();
        let dir = fixture(&refs);
        let source = render(dir.path()).expect("render");
        assert!(source.contains("fn b1() -> WorkerConfig {\nblock1\n}\n"));
        assert!(source.contains("mod block_4 { use super::*;\nfn f() { todo!() }\n}\n"));
        assert!(source.contains("mod block_8 { use super::*;\nblock8\n}\n"));
        assert!(source.contains("fn b9() {\nlet _ = HarvestBuilder::new()\n    .x()\n    ;\n}\n"));
        assert!(source.contains("block10\nOk(())\n}\n"));
        assert!(source.ends_with("fn b11(ctx: &WorkflowContext) {\nblock11\n}\nfn main() {}\n"));
    }

    #[test]
    fn ten_blocks_are_not_enough() {
        let bodies = numbered(BLOCKS - 1);
        let refs: Vec<&str> = bodies.iter().map(String::as_str).collect();
        let dir = fixture(&refs);
        let report = render(dir.path()).expect_err("too few");
        assert_eq!(report.code(), 1);
        assert!(
            report
                .stderr()
                .starts_with("could not extract rust block 11 of")
        );
    }

    #[test]
    fn twelve_blocks_ask_for_an_update() {
        let bodies = numbered(BLOCKS + 1);
        let refs: Vec<&str> = bodies.iter().map(String::as_str).collect();
        let dir = fixture(&refs);
        let report = render(dir.path()).expect_err("too many");
        assert!(report.stderr().contains("has more than 11 rust blocks"));
    }
}
