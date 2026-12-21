//! Guard: each `SQLite` start path reads its run defaults through the
//! override cache.
//!
//! An operator can override the execution timeout, the SLA, the chain cap,
//! the concurrency limit and the quota caps of a type at runtime.
//! `WorkflowPolicies::get` in `runtime/spec.rs` applies those overrides. A
//! start path that reads a declared value itself skips them. This guard is
//! the twin of `concurrency_override_guard.rs`, `quota_override_guard.rs`
//! and `run_defaults_chain_guard.rs` in the core crate.
//!
//! It checks two rules:
//!
//! - The policy types in `spec.rs` keep each field private. The compiler
//!   then refuses a direct read from another file.
//! - No other file of the runtime reads one of the five fields of a
//!   `WorkflowInfo`. `composition.rs` reads none either. The lines that
//!   build or check a declaration are the exceptions.
//!
//! The scan is textual, as in the core guards. It drops the rest of a line
//! after its first `//`.

use std::path::{Path, PathBuf};

/// The source trees to scan, from the crate root.
const SOURCES: [&str; 2] = ["src/runtime", "src/composition.rs"];

/// The file that applies the overrides. It may read each declared value.
const RESOLVER: &str = "src/runtime/spec.rs";

/// The policy types of [`RESOLVER`] whose fields stay private.
const POLICY_TYPES: [&str; 2] = [
    "pub struct WorkflowPolicy {",
    "pub struct WorkflowPolicies {",
];

/// The fields that an override can replace.
const FIELDS: [&str; 5] = [
    ".execution_timeout",
    ".sla",
    ".chain_execution_timeout",
    ".concurrency",
    ".quota",
];

/// The receivers that name a `WorkflowInfo` in the scanned files.
const INFO_NAMES: [&str; 8] = [
    "info",
    "i",
    "w",
    "wf",
    "wf_info",
    "target_info",
    "workflow_info",
    "meta",
];

/// The single lines that may read a declared value, as `(file, line)`.
///
/// A line here builds or checks a declaration. It starts no run.
const ALLOWED_LINES: [(&str, &str); 3] = [
    // `AdmissionPolicy::of` copies the declaration. Only `spec.rs` calls it.
    (
        "src/runtime/admission/mod.rs",
        "concurrency: info.concurrency,",
    ),
    ("src/runtime/admission/mod.rs", "quota: info.quota,"),
    // The registration check of a declared limit of zero.
    (
        "src/runtime/admission/mod.rs",
        "if info.concurrency.is_some_and(|p| p.limit == 0) {",
    ),
];

fn crate_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// Every `.rs` file under `relative`, as a path from the crate root.
fn rust_files(root: &Path, relative: &str, out: &mut Vec<String>) {
    let path = root.join(relative);
    if path.is_file() {
        out.push(relative.to_string());
        return;
    }
    let entries =
        std::fs::read_dir(&path).unwrap_or_else(|error| panic!("read {relative}: {error}"));
    for entry in entries {
        let path = entry.expect("dir entry").path();
        let child = path
            .strip_prefix(root)
            .expect("under the root")
            .to_string_lossy()
            .replace('\\', "/");
        if path.is_dir() || path.extension().is_some_and(|ext| ext == "rs") {
            rust_files(root, &child, out);
        }
    }
}

/// The code part of a line, without a trailing `//` comment.
fn code(line: &str) -> &str {
    line.split("//").next().unwrap_or_default()
}

/// Whether `code` reads one of [`FIELDS`] of a receiver in [`INFO_NAMES`].
///
/// A method call such as `policy.sla()` is no field read. An assignment is
/// not a read either.
fn reads_field(code: &str) -> bool {
    FIELDS.iter().any(|field| {
        code.match_indices(field).any(|(at, _)| {
            let receiver: String = code[..at]
                .chars()
                .rev()
                .take_while(|c| c.is_alphanumeric() || *c == '_')
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect();
            let rest = &code[at + field.len()..];
            let whole_token = !rest.starts_with(|c: char| c.is_alphanumeric() || c == '_');
            let call = rest.trim_start().starts_with('(');
            let trimmed = rest.trim_start();
            let assignment = trimmed.starts_with('=') && !trimmed.starts_with("==");
            whole_token && !call && !assignment && INFO_NAMES.contains(&receiver.as_str())
        })
    })
}

/// The reads of a declared value in `source`, as `(line, text)`.
fn reads(source: &str) -> Vec<(usize, String)> {
    source
        .lines()
        .enumerate()
        .filter(|(_, line)| reads_field(code(line)))
        .map(|(index, line)| (index + 1, line.trim().to_string()))
        .collect()
}

/// The field lines of the struct that `header` opens in `source`, each with
/// its visibility.
fn struct_fields<'a>(source: &'a str, header: &str) -> Vec<&'a str> {
    let start = source
        .find(header)
        .unwrap_or_else(|| panic!("{RESOLVER} must declare `{header}`"));
    let body = &source[start + header.len()..];
    let end = body.find("\n}").expect("the struct ends");
    body[..end]
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with("//") && !line.starts_with("#["))
        .collect()
}

#[test]
fn the_policy_types_keep_their_fields_private() {
    let source = std::fs::read_to_string(crate_root().join(RESOLVER)).expect("read spec.rs");
    for header in POLICY_TYPES {
        let fields = struct_fields(&source, header);
        assert!(!fields.is_empty(), "`{header}` must have fields");
        let public: Vec<_> = fields
            .iter()
            .filter(|line| line.starts_with("pub"))
            .collect();
        assert!(
            public.is_empty(),
            "`{header}` must keep each field private, so the override applies: {public:#?}"
        );
    }
}

#[test]
fn no_start_path_reads_a_declared_run_default() {
    let root = crate_root();
    let mut files = Vec::new();
    for source in SOURCES {
        rust_files(&root, source, &mut files);
    }
    assert!(files.len() > 40, "the scan must cover the runtime");
    assert!(files.iter().any(|f| f == "src/composition.rs"));
    let mut offenders = Vec::new();
    for file in files.iter().filter(|f| f.as_str() != RESOLVER) {
        let source = std::fs::read_to_string(root.join(file)).expect("read source");
        for (line, text) in reads(&source) {
            if ALLOWED_LINES.contains(&(file.as_str(), text.as_str())) {
                continue;
            }
            offenders.push(format!("{file}:{line}: {text}"));
        }
    }
    assert!(
        offenders.is_empty(),
        "read the run defaults through WorkflowPolicies::get, so the operator \
         override applies: {offenders:#?}"
    );
}

/// Each allowed line matches once, so a copy of it is not exempt.
#[test]
fn each_allowed_line_matches_exactly_once() {
    let root = crate_root();
    for (file, text) in ALLOWED_LINES {
        let source = std::fs::read_to_string(root.join(file)).expect("read source");
        let hits = reads(&source)
            .iter()
            .filter(|(_, line)| line == text)
            .count();
        assert_eq!(hits, 1, "{file}: `{text}` must match once");
    }
}

/// The guard is live: it flags a bare read, and it skips a method call, an
/// assignment, a comment and another receiver.
#[test]
fn the_guard_flags_a_bare_read_only() {
    let sample = "let x = info.execution_timeout;\n\
                  let y = policy.sla();\n\
                  // info.quota in a comment\n\
                  .and_then(|i| i.chain_execution_timeout)\n\
                  info.sla = Some(d);\n\
                  let z = self.info.concurrency;\n\
                  let v = keys.quota.as_deref();\n\
                  let q = wf.quota.is_some();\n";
    let lines: Vec<usize> = reads(sample).into_iter().map(|(n, _)| n).collect();
    assert_eq!(lines, [1, 4, 6, 8]);
}
