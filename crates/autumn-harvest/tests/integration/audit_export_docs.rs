//! Guards the "opt-in" claim for audit export (issue #953) against
//! overclaiming zero cost.
//!
//! Issue #1272: `harvest_audit_log_unexported_idx` is a partial index on
//! `export_seq IS NULL`. When export is unconfigured, `export_seq` stays
//! `NULL` on every row forever, so the index matches the whole audit table.
//! An unconfigured deployment still pays index maintenance on every audit
//! insert. Four prose sources asserted "zero-cost", "byte-identical", or
//! "entirely inert" without that caveat. These guards keep the caveat
//! attached to the claim.
//!
//! These guards run in the `lint` job, unconditionally (see
//! `guards_run_on_docs_only_changes` below). A docs-only PR skips the `test`
//! matrix, and that change is the most likely to drop the caveat. The guards
//! of `docs/performance.md` hit the same gap. This file copies their fix.

use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(std::path::Path::parent)
        .expect("crate directory must have a parent")
        .to_path_buf()
}

/// The shipped-work entry for issue #953, collated from its changelog fragment.
///
/// An entry starts at a `- **` line that cites the issue. It ends at the next
/// `- **` line in the first column.
fn shipped_work_entry(text: &str, issue: &str) -> String {
    let cite = format!("see issue {issue}");
    let mut lines = text
        .lines()
        .skip_while(|l| !(l.starts_with("- **") && l.contains(&cite)));
    let first = lines
        .next()
        .unwrap_or_else(|| panic!("docs/shipped-work.md has no entry for issue {issue}"));
    std::iter::once(first)
        .chain(lines.take_while(|l| !l.starts_with("- **")))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Read a file with line endings normalised to `\n`, so a `\n`-anchored
/// needle does not silently miss on a Windows checkout.
fn read_normalized(path: &Path) -> String {
    std::fs::read_to_string(path)
        .unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
        .replace("\r\n", "\n")
}

/// The `audit_export` module directory (issue #2900).
const AUDIT_EXPORT_DIR: &str = "crates/autumn-harvest/src/audit_export";

/// Read a file, or every `*.rs` file of a module directory.
///
/// A directory reads `mod.rs` first, then the other files in name order.
/// So a guard over the module scans the same code as before the split (issue
/// #2900). The module doc still leads the text.
fn read_source(path: &Path) -> String {
    if !path.is_dir() {
        return read_normalized(path);
    }
    let mut files: Vec<PathBuf> = std::fs::read_dir(path)
        .unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
        .map(|entry| entry.expect("read a module directory entry").path())
        .filter(|file| file.extension().is_some_and(|ext| ext == "rs"))
        .collect();
    files.sort_by_key(|file| (!file.ends_with("mod.rs"), file.clone()));
    files
        .iter()
        .map(|file| read_normalized(file))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Collapse whitespace runs to one space, so a needle survives Markdown or
/// a doc comment being re-wrapped at a different column.
fn collapse_ws(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn contains_collapsed(haystack: &str, needle: &str) -> bool {
    collapse_ws(haystack).contains(&collapse_ws(needle))
}

/// The known-false claim this issue retracts. None of the guarded sources
/// may state it without also naming the index cost nearby.
const FALSE_CLAIM: &str = "byte-identical to before this module existed";

/// Both markers must appear, and close enough together that an edit cannot
/// separate one from the other.
fn markers_near(text: &str, a: &str, b: &str) -> bool {
    const WINDOW: usize = 500;
    let flat = collapse_ws(text);
    let Some(a_at) = flat.find(a) else {
        return false;
    };
    let lo = a_at.saturating_sub(WINDOW);
    let hi = (a_at + a.len() + WINDOW).min(flat.len());
    // Never split a UTF-8 character: these docs use em dashes.
    let lo = (lo..=a_at)
        .find(|&i| flat.is_char_boundary(i))
        .unwrap_or(a_at);
    let hi = (a_at..=hi)
        .rev()
        .find(|&i| flat.is_char_boundary(i))
        .unwrap_or(a_at);
    flat[lo..hi].contains(b)
}

/// True when `b` sits near any occurrence of `a`, not only near the first.
///
/// A guard that forbids a claim uses this. A stale claim can come back at
/// any mention of `a`, so each mention gets the window of [`markers_near`].
fn any_markers_near(text: &str, a: &str, b: &str) -> bool {
    const WINDOW: usize = 500;
    let flat = collapse_ws(text);
    flat.match_indices(a).any(|(at, _)| {
        let lo = (0..=at.saturating_sub(WINDOW))
            .rev()
            .find(|&i| flat.is_char_boundary(i))
            .unwrap_or(0);
        let hi = ((at + a.len()).min(flat.len())..=(at + a.len() + WINDOW).min(flat.len()))
            .rev()
            .find(|&i| flat.is_char_boundary(i))
            .unwrap_or(at + a.len());
        flat[lo..hi].contains(b)
    })
}

/// The index name, the issue number, AND an actual cost claim must all sit
/// near each other. Checking only the name and the issue number lets an
/// edit delete "pays its maintenance cost" while keeping both markers. That
/// defeats the point of a guard named for the cost.
fn names_index_cost_near(text: &str, marker: &str) -> bool {
    markers_near(text, marker, "1272") && markers_near(text, marker, "maintenance cost")
}

#[test]
fn module_doc_names_the_index_cost() {
    let path = repo_root().join(AUDIT_EXPORT_DIR);
    let text = read_source(&path);
    assert!(
        !contains_collapsed(&text, FALSE_CLAIM),
        "{}: the unqualified byte-identical claim must not return; \
         issue #1272 retracted it",
        path.display()
    );
    assert!(
        !contains_collapsed(&text, "Opt-in and zero-cost when unconfigured"),
        "{}: the retracted zero-cost heading must not return; \
         issue #1272 scoped it to read behavior only",
        path.display()
    );
    assert!(
        names_index_cost_near(&text, "harvest_audit_log_unexported_idx"),
        "{}: the opt-in section must name the partial index within reach of \
         issue #1272, next to its zero-cost claim",
        path.display()
    );
}

/// A second claim in the same file said the unconfigured feature is
/// "entirely inert" with no caveat, on `AuditExportBuilderConfig`. It is the
/// same overclaim, in a fourth place, that this issue retracts.
#[test]
fn builder_config_doc_scopes_inert_to_the_scanner() {
    let path = repo_root().join(AUDIT_EXPORT_DIR);
    let text = read_source(&path);
    for banned in [
        "the feature is entirely inert",
        "the feature is fully inert",
        "`None` == fully inert",
    ] {
        assert!(
            !contains_collapsed(&text, banned),
            "{}: 'inert' claims must be scoped (e.g. to the scanner), not \
             asserted of the whole feature — the partial index still costs \
             insert-time maintenance when unconfigured (issue #1272); found \
             {banned:?}",
            path.display()
        );
    }
}

#[test]
fn published_doc_names_the_index_cost() {
    let path = repo_root().join("docs/audit-export.md");
    let text = read_normalized(&path);
    assert!(
        names_index_cost_near(&text, "harvest_audit_log_unexported_idx"),
        "{}: the opt-in bullet must name the partial index within reach of \
         issue #1272",
        path.display()
    );
}

#[test]
fn changelog_fragment_names_the_index_cost() {
    let path = repo_root().join("docs/shipped-work.md");
    let text = shipped_work_entry(&read_normalized(&path), "#953");
    assert!(
        !contains_collapsed(&text, "Opt-in and zero-cost when unconfigured"),
        "{}: the opt-in bullet must not claim zero cost without a caveat",
        path.display()
    );
    assert!(
        names_index_cost_near(&text, "partial index"),
        "{}: the opt-in bullet must name the partial index, its maintenance \
         cost, and issue #1272 all within reach of each other",
        path.display()
    );
    assert!(
        !contains_collapsed(&text, "When no sink is configured the guard finds nothing"),
        "{}: the retention bullet must not claim the guard finds nothing \
         whenever no sink is configured — a durable, non-retired cursor \
         from a previously configured sink keeps applying it",
        path.display()
    );
    assert!(
        contains_collapsed(&text, "Retention interaction"),
        "{}: the retention bullet should point at \"Retention interaction\" \
         rather than re-deriving when the guard applies",
        path.display()
    );
}

/// Characterizes the fix already present in the migration header (merged
/// ahead of this issue's code fix) so a future edit cannot silently drop it.
///
/// Not a proximity check like the ones above. The header names the cost in
/// its opening comment block, well before the `CREATE INDEX` statement it
/// describes. Marker and issue number sit pages apart by construction, so
/// presence of both is the property worth pinning here.
#[test]
fn migration_header_already_names_the_index_cost() {
    let path = repo_root()
        .join("crates/autumn-harvest/migrations/20260728000000_harvest_audit_export/up.sql");
    let text = read_normalized(&path);
    assert!(
        text.contains("harvest_audit_log_unexported_idx") && text.contains("1272"),
        "{}: the migration header must keep naming the partial index and \
         issue #1272",
        path.display()
    );
}

/// The comment next to `CREATE INDEX` repeated a false claim. The header
/// above it already retracts that claim: the index "stays empty (and free)"
/// with no sink configured. A reader at the index definition may never
/// scroll back up to see the header contradict it.
#[test]
fn migration_index_comment_does_not_restate_the_false_claim() {
    let path = repo_root()
        .join("crates/autumn-harvest/migrations/20260728000000_harvest_audit_export/up.sql");
    let text = read_normalized(&path);
    assert!(
        !contains_collapsed(
            &text,
            "it stays empty (and free) when no sink is configured"
        ),
        "{}: the CREATE INDEX comment must not claim the index stays empty; \
         it matches every row when unconfigured (issue #1272)",
        path.display()
    );
}

/// The opening summary claimed "nothing runs on the hot path". The same
/// header contradicts that three paragraphs later: every insert pays index
/// maintenance when unconfigured.
#[test]
fn migration_header_hot_path_claim_is_scoped_to_the_exporter() {
    let path = repo_root()
        .join("crates/autumn-harvest/migrations/20260728000000_harvest_audit_export/up.sql");
    let text = read_normalized(&path);
    assert!(
        !contains_collapsed(&text, "nothing runs on the hot path"),
        "{}: an unscoped 'nothing runs on the hot path' claim contradicts \
         the index-maintenance cost documented lower in this same header \
         (issue #1272); scope it to the exporter",
        path.display()
    );
}

/// `docs/upgrading/0.5.0.md`'s migration-table row for this migration made
/// the same false claim about both partial indexes, and called the whole
/// migration "inert" with no caveat.
#[test]
fn upgrade_guide_does_not_restate_the_false_claim() {
    let path = repo_root().join("docs/upgrading/0.5.0.md");
    let text = read_normalized(&path);
    assert!(
        !contains_collapsed(&text, "both stay empty when no sink is configured"),
        "{}: the audit-export row must not claim both indexes stay empty; \
         the unexported one matches every row when unconfigured (issue \
         #1272)",
        path.display()
    );
    assert!(
        markers_near(&text, "harvest_audit_export", "1272"),
        "{}: the audit-export row must reference issue #1272",
        path.display()
    );
    assert!(
        !contains_collapsed(&text, "not zero-cost until an audit sink is configured"),
        "{}: 'until configured' implies a sink removes the cost, but index \
         maintenance applies regardless of configuration — say 'when no \
         audit sink is configured' instead",
        path.display()
    );
    assert!(
        !contains_collapsed(
            &text,
            "the assignment index matches every row, not none, when no sink is configured"
        ),
        "{}: 'when no sink is configured' also covers a shard that exported \
         before and had its sink removed — there, already-stamped rows stay \
         outside the index. Scope the every-row claim to a deployment that \
         never configured a sink",
        path.display()
    );
}

/// Issue #1272's own fix added a "cost is bounded" claim. It has more
/// preconditions than one sentence can list. `retention.rs`'s purge gate
/// needs `audit_retention_days > 0` and `dry_run` false. `audit.rs`'s
/// per-record guard adds a third: no non-retired export cursor for the
/// shard, and no sink configured in the sweeping process. A subset named
/// inline goes stale. So each source points at the "Retention interaction"
/// section. This test checks that the section still documents the cursor
/// guard, so the pointer cannot go stale.
#[test]
fn boundedness_claim_points_at_retention_interaction() {
    for rel in [
        AUDIT_EXPORT_DIR,
        "docs/audit-export.md",
        "crates/autumn-harvest/migrations/20260728000000_harvest_audit_export/up.sql",
    ] {
        let path = repo_root().join(rel);
        let text = read_source(&path);
        assert!(
            markers_near(&text, "bounded", "Retention interaction"),
            "{}: a boundedness claim must point at \"Retention interaction\" \
             rather than re-deriving its conditions inline — that section \
             is the one place those conditions are kept complete",
            path.display()
        );
        assert!(
            markers_near(&text, "bounded", "decommission")
                && markers_near(&text, "bounded", "reactivat"),
            "{}: a boundedness claim must scope itself to ordinary rows — \
             decommission/reactivate lifecycle records are never purged, so \
             the bound never fully closes",
            path.display()
        );
        assert!(
            !contains_collapsed(
                &text,
                "one decommission record and one reactivation record per shard"
            ),
            "{}: both handlers audit every call, no-op or repeated, so the \
             permanent population is not capped at one pair per shard — say \
             \"every ... request ... adds one more record\" instead",
            path.display()
        );
        assert!(
            !contains_collapsed(&text, "stays in the index forever"),
            "{}: claim_shard does not exempt these operations — a shard \
             whose exporter later runs can still claim and sequence a \
             decommission/reactivate record, removing it from the \
             unexported index. Claim only that retention can never purge \
             it, exported or not",
            path.display()
        );
        assert!(
            contains_collapsed(&text, "exported or not"),
            "{}: the decommission/reactivate exemption is from purge, not \
             from ever being exported — say \"exported or not\" so the \
             claim does not imply permanent index membership",
            path.display()
        );
    }

    let doc = read_normalized(&repo_root().join("docs/audit-export.md"));
    assert!(
        contains_collapsed(&doc, "cursor row exists for the shard")
            && contains_collapsed(&doc, "sink is configured in the sweeping process"),
        "docs/audit-export.md's Retention interaction section must still \
         document both halves of the per-record purge guard; the \
         boundedness claims elsewhere point here instead of restating them"
    );
    assert!(
        markers_near(&doc, "### Retention interaction", "audit_retention_days")
            && markers_near(&doc, "### Retention interaction", "dry_run"),
        "docs/audit-export.md's Retention interaction section must also \
         name the top-level `audit_retention_days`/`dry_run` purge gate, \
         not just the per-record cursor/sink guard — a claim pointing here \
         for \"the exact conditions\" needs all of them present"
    );
    assert!(
        contains_collapsed(&doc, "audit_export.decommission")
            && contains_collapsed(&doc, "audit_export.reactivate")
            && contains_collapsed(&doc, "never purged"),
        "docs/audit-export.md's Retention interaction section must still \
         document that decommission/reactivate records are never purged — \
         the boundedness claims elsewhere depend on this being here"
    );
}

/// The AC8 section header in the DB-gated integration suite must not
/// restate the bare "zero-cost when unconfigured" claim either. It compiles
/// behind `#[cfg(feature = "db")]`, so an edit there can skip the ungated
/// tests above.
#[test]
fn db_gated_test_header_does_not_restate_the_false_claim() {
    let path = repo_root().join("crates/autumn-harvest/tests/integration/audit_export_tests.rs");
    let text = read_normalized(&path);
    assert!(
        !contains_collapsed(&text, "AC8: opt-in and zero-cost when unconfigured"),
        "{}: the AC8 section header must not claim zero cost without a \
         caveat (issue #1272)",
        path.display()
    );
    assert!(
        !contains_collapsed(&text, "byte-identical behavior when no sink is registered")
            && !contains_collapsed(&text, "no sink configured means no work at all"),
        "{}: AC8's read-path guarantee (column, cursor table, scanner \
         return value) must not be stated as if it covered insert-path \
         index cost too — scope it to the read path (issue #1272)",
        path.display()
    );
}

/// The whole step stanza containing `needle` in a workflow job block. Spans
/// from its `- name:` line to the line before the next step's `- name:`, or
/// the end of the block. Bounding at the *next* step, not at `needle`, is
/// load-bearing. See `performance_docs::workflow_step_stanza`. A step
/// re-gated by moving `if:` below `run:` would otherwise sit outside the
/// slice this test inspects.
fn workflow_step_stanza<'a>(block: &'a str, needle: &str) -> Option<&'a str> {
    const STEP: &str = "\n      - name:";
    let at = block.find(needle)?;
    let start = block[..at].rfind(STEP).unwrap_or(0);
    let after_marker = start + STEP.len();
    let end = block[after_marker..]
        .find(STEP)
        .map_or(block.len(), |rel| after_marker + rel);
    Some(&block[start..end])
}

/// Issue #1272's guards must run on a docs-only PR. That is the change
/// class most likely to break them. `.github/workflows/ci.yml`'s `test`
/// matrix skips it entirely: every step there is gated on
/// `changes.outputs.code == 'true'`. So these guards must also run from the
/// ungated `lint` job, unconditionally. Mirrors
/// `performance_docs::performance_guards_run_on_docs_only_changes`.
#[test]
fn guards_run_on_docs_only_changes() {
    const FILTER: &str = "--test integration audit_export_docs::";
    let workflow = read_normalized(&repo_root().join(".github/workflows/ci.yml"));

    let step = workflow
        .lines()
        .find(|line| line.contains(FILTER))
        .unwrap_or_else(|| {
            panic!(
                "ci.yml must run the audit_export_docs guards from a step that \
                 is not gated on `changes.outputs.code`, or a docs-only PR — the \
                 change class these guards exist for — skips them entirely"
            )
        });
    assert!(
        step.trim_start().starts_with("run:"),
        "expected the guard invocation to be a step `run:` line, found: {step}"
    );

    let lint_start = workflow
        .find("\n  lint:")
        .expect("ci.yml must define a `lint` job");
    let test_start = workflow
        .find("\n  test:")
        .expect("ci.yml must define a `test` job");
    let step_at = workflow.find(FILTER).expect("located above");
    assert!(
        step_at > lint_start && step_at < test_start,
        "the audit_export_docs guard step must live in the ungated `lint` \
         job; a step in the `test` matrix is gated on `changes.outputs.code` \
         and so does not run on a docs-only PR"
    );

    let block = &workflow[lint_start..test_start];
    let stanza = workflow_step_stanza(block, FILTER)
        .expect("the guard step is inside the lint block, located above");
    assert!(
        !stanza.contains("\n        if:"),
        "the audit_export_docs guard step has acquired an `if:` condition. \
         It must run unconditionally: a condition is how these guards would \
         stop running on docs-only PRs. Stanza:\n{stanza}"
    );
}

/// Issue #1667: the index is built lazily. Prose must not claim that an
/// unconfigured deployment still pays for it.
#[test]
fn prose_says_the_index_is_built_lazily() {
    for rel in [AUDIT_EXPORT_DIR, "docs/audit-export.md"] {
        let text = read_source(&repo_root().join(rel));
        assert!(
            markers_near(&text, "harvest_audit_log_unexported_idx", "1667"),
            "{rel}: the index description must cite issue #1667"
        );
        assert!(
            contains_collapsed(&text, "CONCURRENTLY"),
            "{rel}: the index description must say it is built lazily"
        );
        assert!(
            !contains_collapsed(&text, "every audit insert pays its maintenance cost"),
            "{rel}: the retracted always-on cost claim must not return"
        );
    }
}

/// Issue #1667: rolling back must not take a long table lock. An ordinary
/// `CREATE INDEX` blocks audit writes for the whole build. The exporter
/// rebuilds the index on demand, so the down migration restores nothing.
#[test]
fn the_lazy_migration_rollback_builds_no_index() {
    let path = repo_root().join(
        "crates/autumn-harvest/migrations/20261001190405_harvest_audit_unexported_idx_lazy/down.sql",
    );
    let text = read_normalized(&path);
    let code: String = text
        .lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !code.to_uppercase().contains("CREATE INDEX"),
        "{}: a rollback must not build the index inside the migration transaction",
        path.display()
    );
}

/// The heading of the write ledger section of `docs/audit-export.md`
/// (issue #3077).
const LEDGER_HEADING: &str = "## The write ledger of agent writes (epic #2972)";

/// The write ledger section: its heading up to the next level-2 heading.
fn ledger_section(doc: &str) -> &str {
    let start = doc
        .find(LEDGER_HEADING)
        .unwrap_or_else(|| panic!("docs/audit-export.md has no `{LEDGER_HEADING}` section"));
    let body = &doc[start + LEDGER_HEADING.len()..];
    let end = body
        .find("\n## ")
        .map_or(doc.len(), |rel| start + LEDGER_HEADING.len() + rel);
    &doc[start..end]
}

/// The text of the string or number literal of `pub const <name>` in
/// `source`. A byte string drops its `b` prefix.
fn const_literal(source: &str, name: &str) -> String {
    let needle = format!("pub const {name}:");
    let at = source
        .find(&needle)
        .unwrap_or_else(|| panic!("no `pub const {name}` in the source"));
    let rest = &source[at..];
    let eq = rest.find('=').expect("a const has a value");
    let semi = rest.find(';').expect("a const ends with `;`");
    let value = rest[eq + 1..semi].trim();
    value.trim_start_matches('b').trim_matches('"').to_owned()
}

/// Issue #3077: the section names the opt-in switch on each backend. It
/// says that the switch is off by default, and what a run with no opt-in
/// writes.
#[test]
fn the_write_ledger_section_names_the_opt_in_switch() {
    let doc = read_normalized(&repo_root().join("docs/audit-export.md"));
    let section = ledger_section(&doc);
    for needle in [
        "HarvestBuilder::write_ledger",
        "HarvestPlugin::write_ledger",
        "SqliteRuntime::set_write_ledger",
        "reversibility::ledger::write_ledger_config",
        "WriteLedgerConfig::with_export",
        "off by default",
        "writes no ledger row",
    ] {
        assert!(
            contains_collapsed(section, needle),
            "the write ledger section must name `{needle}`"
        );
    }
}

/// Issue #3077: "write ledger" and "Ledger profile" are easy to confuse.
/// The section says that the export is not a Ledger profile, and links the
/// page of the profiles.
#[test]
fn the_write_ledger_section_says_it_is_not_a_ledger_profile() {
    let doc = read_normalized(&repo_root().join("docs/audit-export.md"));
    let section = ledger_section(&doc);
    assert!(
        contains_collapsed(section, "It is not a Ledger profile"),
        "the write ledger section must say that it is not a Ledger profile"
    );
    assert!(
        section.contains("(ledger/README.md)"),
        "the write ledger section must link docs/ledger/README.md"
    );
}

/// Issue #3077: each domain tag that the code uses appears in the section.
/// So a receiver can recompute a digest or a link from the page.
#[test]
fn the_write_ledger_section_names_each_domain_tag_of_the_code() {
    let doc = read_normalized(&repo_root().join("docs/audit-export.md"));
    let section = ledger_section(&doc);
    let digest = read_normalized(&repo_root().join("crates/autumn-harvest/src/ledger_digest.rs"));
    let chain =
        read_normalized(&repo_root().join("crates/autumn-harvest/src/write_ledger/chain.rs"));
    let tags = [
        const_literal(&digest, "DIGEST_DOMAIN"),
        const_literal(&digest, "SEAL_DOMAIN"),
        const_literal(&chain, "LEDGER_CHAIN_DOMAIN"),
        const_literal(&chain, "LEDGER_CHECKPOINT_DOMAIN"),
        const_literal(&chain, "LEDGER_ENCODING_TAG"),
    ];
    for tag in tags {
        assert!(
            section.contains(&format!("`{tag}`")) || section.contains(&format!("\"{tag}\"")),
            "the write ledger section must name the domain tag `{tag}`"
        );
    }
}

/// Issue #3077: the section lists each field of `WriteLedgerEntry`. A new
/// field fails this guard until the page says what it holds.
#[test]
fn the_write_ledger_section_names_each_entry_field() {
    let doc = read_normalized(&repo_root().join("docs/audit-export.md"));
    let section = ledger_section(&doc);
    let entry =
        read_normalized(&repo_root().join("crates/autumn-harvest/src/write_ledger/entry.rs"));
    let start = entry
        .find("pub struct WriteLedgerEntry {")
        .expect("entry.rs defines WriteLedgerEntry");
    let body = &entry[start..];
    let body = &body[..body.find("\n}").expect("the struct ends")];
    let fields: Vec<&str> = body
        .lines()
        .filter_map(|line| line.trim().strip_prefix("pub "))
        .filter_map(|line| line.split_once(':').map(|(name, _)| name.trim()))
        .collect();
    assert!(
        fields.len() >= 19,
        "the field scan of WriteLedgerEntry found too few fields: {fields:?}"
    );
    for field in fields {
        assert!(
            section.contains(&format!("`{field}`")),
            "the write ledger section must name the entry field `{field}`"
        );
    }
}

/// Issue #3077: the section states the OCSF class, activity, profile,
/// version and extension that the code emits.
#[test]
fn the_write_ledger_section_states_the_ocsf_shape() {
    let doc = read_normalized(&repo_root().join("docs/audit-export.md"));
    let section = ledger_section(&doc);
    let ocsf = read_normalized(&repo_root().join("crates/autumn-harvest/src/write_ledger/ocsf.rs"));
    let class: u32 = const_literal(&ocsf, "OCSF_CLASS_API_ACTIVITY")
        .parse()
        .expect("a class uid");
    let activity: u32 = const_literal(&ocsf, "OCSF_ACTIVITY_OTHER")
        .parse()
        .expect("an activity id");
    let needles = [
        format!("`{class}`"),
        format!("`{activity}`"),
        format!("`{}`", class * 100 + activity),
        format!("`{}`", const_literal(&ocsf, "OCSF_VERSION")),
        format!("`{}`", const_literal(&ocsf, "OCSF_PROFILE_AI_OPERATION")),
        format!("`{}`", const_literal(&ocsf, "WRITE_LEDGER_EXTENSION")),
        format!(
            "`\"{}\"`",
            const_literal(&ocsf, "WRITE_LEDGER_EXTENSION_UID")
        ),
    ];
    for needle in needles {
        assert!(
            section.contains(&needle),
            "the write ledger section must state the OCSF value {needle}"
        );
    }
}

/// Issue #3077: the SQLite guides name the switch, the export and the key
/// destroy of the write ledger. They also state that the audit export runs
/// on SQLite. No page says that the SQLite plugin ignores the audit export
/// options, so no page hides a feature that the code has.
#[test]
fn the_sqlite_guides_name_the_write_ledger_and_the_audit_export() {
    let backend = read_normalized(&repo_root().join("docs/sqlite-backend.md"));
    for needle in [
        "SqliteRuntime::set_write_ledger",
        "export_write_ledger_once",
        "destroy_write_ledger_key",
        "HarvestBuilder::audit_export",
        "HarvestPlugin::audit_export",
        "The plugin runs the exporter",
    ] {
        assert!(
            contains_collapsed(&backend, needle),
            "docs/sqlite-backend.md must name `{needle}`"
        );
    }
    let plugin = read_normalized(&repo_root().join("docs/sqlite-plugin.md"));
    assert!(
        contains_collapsed(&plugin, "HarvestPlugin::write_ledger"),
        "docs/sqlite-plugin.md must name the write ledger switch"
    );
    assert!(
        markers_near(&plugin, "HarvestPlugin::audit_export", "runs an exporter"),
        "docs/sqlite-plugin.md must say that the plugin runs the audit exporter"
    );
    let guide = read_normalized(&repo_root().join("docs/audit-export.md"));
    for (name, doc) in [
        ("docs/sqlite-backend.md", &backend),
        ("docs/sqlite-plugin.md", &plugin),
        ("docs/audit-export.md", &guide),
    ] {
        assert!(
            !any_markers_near(doc, "audit_export_", "2947"),
            "{name} must not say that the audit export options wait for an issue"
        );
        for stale in [
            "ignores the `audit_export_*` options",
            "runs on Postgres only until #2947",
            "do nothing on SQLite yet",
            "options of the builder do nothing here",
            "no export of `harvest_audit_log`",
            "streams no `harvest_audit_log` row",
        ] {
            assert!(
                !contains_collapsed(doc, stale),
                "{name} must not say `{stale}`: the audit export runs on SQLite"
            );
        }
    }
}

/// One canonical field as the write ledger section describes it: a
/// big-endian `u32` length, then the UTF-8 text. `None` is the absent mark.
fn documented_field(out: &mut Vec<u8>, text: Option<&str>) {
    match text {
        Some(text) => {
            let len = u32::try_from(text.len()).expect("a short field");
            out.extend_from_slice(&len.to_be_bytes());
            out.extend_from_slice(text.as_bytes());
        }
        None => out.extend_from_slice(&u32::MAX.to_be_bytes()),
    }
}

/// Issue #3077: the section states the text form of each canonical field.
/// The next guard builds the bytes from these rules.
#[test]
fn the_write_ledger_section_states_the_text_form_of_each_field() {
    let doc = read_normalized(&repo_root().join("docs/audit-export.md"));
    let section = ledger_section(&doc);
    for needle in [
        "`1` retriable, `2` confined, `4` reconcilable and `8` truncated",
        "hyphenated lowercase UUID",
        "with one space",
        "a present field of length 0",
    ] {
        assert!(
            contains_collapsed(section, needle),
            "the write ledger section must state `{needle}`"
        );
    }
}

/// Issue #3077: a receiver recomputes a link from the page alone. So the
/// canonical bytes that the section describes equal the bytes that the
/// chain covers, for an entry that sets each kind of field.
#[test]
fn the_write_ledger_section_describes_the_canonical_bytes_of_the_code() {
    use autumn_harvest::ledger_digest::{DigestRole, LedgerKey};
    use autumn_harvest::time::Timestamp;
    use autumn_harvest::types::{ActivityExecId, ExecutionId};
    use autumn_harvest::write_ledger::{
        LedgerCallRef, LedgerClass, LedgerCode, LedgerCodes, LedgerId, LedgerPosition, LedgerStep,
        LedgerTag, LedgerTags, LedgerUnknown, WriteLedgerEntry, canonical_ledger_entry,
    };

    let code = |text: &str| LedgerCode::new(text).expect("a code");
    let execution = ExecutionId::new();
    let activity = ActivityExecId::new();
    let occurred: Timestamp = "2026-12-14T16:30:00.123456Z".parse().expect("a time");
    let mut entry = WriteLedgerEntry::new(
        execution,
        activity,
        code("agent_tool_effect"),
        2,
        LedgerStep::Call,
        occurred,
    );
    entry.call = Some(LedgerCallRef::new(
        execution,
        3,
        LedgerId::new("toolu_01ABC").expect("an id"),
    ));
    entry.tool = Some(LedgerId::new("send_email").expect("an id"));
    entry.outcome = Some(code("unknown"));
    entry.unknown = Some(LedgerUnknown::new(code("timeout"), true, 2));
    let mut class = LedgerClass::new(code("external"), code("residue"), code("declared"));
    class.retriable = true;
    class.confined = true;
    entry.class = Some(class);
    entry.residue = LedgerTags::new(vec![
        LedgerTag::new(code("observation"), Some(code("mail.read"))),
        LedgerTag::new(code("unknown"), None),
    ])
    .expect("tags");
    entry.violations =
        LedgerCodes::new(vec![code("precondition_echo"), code("late")]).expect("codes");
    entry.truncated = true;
    let key = LedgerKey::generate();
    let input = key.digest(DigestRole::new("tool_args").expect("a role"), b"{}");
    let input_hex = input.to_hex();
    entry.input_digest = Some(input);

    let stream = code("harvest_write_ledger");
    let position = LedgerPosition {
        stream_id: &stream,
        shard: 4,
        seq: 17,
    };
    let actual = canonical_ledger_entry(position, &entry).expect("canonical bytes");

    let exec = execution.as_uuid().hyphenated().to_string();
    let micros = occurred.as_microsecond().to_string();
    let mut expected = Vec::new();
    for field in [
        Some("harvest-write-ledger-entry-v1"),
        Some("harvest_write_ledger"),
        Some("4"),
        Some("17"),
        Some(exec.as_str()),
        Some(&activity.as_uuid().hyphenated().to_string()),
        Some("2"),
        Some("call"),
        Some("agent_tool_effect"),
        Some(micros.as_str()),
        Some(exec.as_str()),
        Some("3"),
        Some("toolu_01ABC"),
        Some("send_email"),
        Some("unknown"),
        Some("timeout"),
        Some("2"),
        Some("external"),
        Some("residue"),
        None,
        Some("declared"),
        Some("15"),
        Some("observation=mail.read unknown"),
        Some(""),
        Some("precondition_echo late"),
        None,
        None,
        Some(input_hex.as_str()),
        None,
    ] {
        documented_field(&mut expected, field);
    }
    assert_eq!(
        actual, expected,
        "the canonical bytes of the code differ from the bytes that docs/audit-export.md describes"
    );
}
