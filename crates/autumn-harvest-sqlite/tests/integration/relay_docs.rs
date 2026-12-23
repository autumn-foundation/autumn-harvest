//! The module docs that tell an embedder how to build a relay.
//!
//! A relay that reads the outbox oldest first in a fixed page starves.
//! A full page of awaits on live runs then hides each newer request.
//! The relay uses the paged read that wraps around. These guards keep the
//! module docs on that read, so a new relay does not copy the starving one.

use std::path::Path;

fn read(path: &str) -> String {
    let full = Path::new(env!("CARGO_MANIFEST_DIR")).join(path);
    std::fs::read_to_string(&full).unwrap_or_else(|e| panic!("read {}: {e}", full.display()))
}

/// The module docs of `path`: its leading `//!` lines.
fn module_docs(path: &str) -> String {
    read(path)
        .lines()
        .take_while(|line| line.starts_with("//!") || line.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

const RELAY_DOCS: &[&str] = &["src/lib.rs", "src/runtime/external_outbox.rs"];

#[test]
fn relay_docs_name_the_paged_outbox_read() {
    for path in RELAY_DOCS {
        let docs = module_docs(path);
        assert!(
            docs.contains("SqliteRuntime::next_external_requests"),
            "{path}: the module docs must name the paged read that the relay uses"
        );
        assert!(
            !docs.contains("SqliteRuntime::external_requests`"),
            "{path}: the module docs must not point a relay at the oldest-first read"
        );
    }
}

#[test]
fn pending_page_doc_states_the_no_cursor_case() {
    let source = read("src/outbox.rs");
    assert!(
        !source.contains("No cursor reads the oldest rows."),
        "src/outbox.rs: the pending_page doc reads as if a cursor never reads the oldest rows"
    );
}
