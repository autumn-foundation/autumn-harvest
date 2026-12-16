//! Guards that keep the issue-#966 R&D report honest against the code it audits.
//!
//! `docs/rnd/sqlite-feasibility.md` is a leadership decision document. Its
//! central claim is an *exhaustive* module-by-module inventory of every
//! Postgres-coupled surface in core. The issue calls it "verifiable against a
//! `grep`-level audit". A hand-written inventory of 40-odd modules is true the
//! day it is written and quietly false one merge later. A new module lands
//! with a `SKIP LOCKED` claim, and nobody re-reads the R&D doc. The
//! "exhaustive" claim then becomes a lie that still renders perfectly.
//!
//! These guards make the claim falsifiable. They re-derive the coupling
//! inventory from `crates/autumn-harvest/src/*.rs` at test runtime and assert the
//! report covers it, in both directions:
//!
//!   * every coupled module the detector finds is inventoried (no silent gap),
//!   * every module the report inventories actually exists and is actually
//!     coupled (no phantom rows surviving a rename or a decoupling),
//!   * every inventory row carries an explicit (a)/(b)/(c) classification, so
//!     a module cannot be listed and then left unjudged,
//!   * the ratios the prose states hold against live greps, and the report
//!     quotes no live count that every feature PR would have to edit, and
//!   * the evidence the report cites (the cross-backend replay test, the
//!     `default-features = false` seam) actually exists.
//!
//! The detector is deliberately *precise*, not generous. A bare `INTERVAL`
//! token matches Rust constants such as `DEFAULT_WORKER_POLL_INTERVAL`. A bare
//! `diesel` matches the guardrail lint's prose that lists forbidden crates.
//! Both were false positives in the first cut of this audit. Matching
//! `INTERVAL '`/`make_interval(` and `diesel::`/`diesel_async` keeps the
//! inventory signal, not noise. An inventory padded with false positives
//! discredits the report as badly as one with holes.
//!
//! Deliberately *not* covered: the report's prose judgements — the seam
//! sizing, the cost estimates, the go/no-go reasoning. Those are argument, not
//! fact, and a guard that froze them would stop the document being revisable.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// `<repo>`, i.e. the parent of `CARGO_MANIFEST_DIR` (`<repo>/autumn-harvest`).
fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(std::path::Path::parent)
        .expect("crate directory must have a parent")
        .to_path_buf()
}

fn report_path() -> PathBuf {
    repo_root().join("docs/rnd/sqlite-feasibility.md")
}

/// Read a file with line endings normalised to `\n`.
///
/// Every guard here does byte-offset arithmetic over the document (section
/// slicing) or exact cell matching. The Windows CI leg uses a CRLF checkout.
/// There `str::lines()` strips the `\r` but the raw text still contains it.
/// Offsets rebuilt from line lengths then under-count one byte per line. On
/// this report that is a ~90-byte shift by the inventory table. It can land
/// mid-character (the report has em dashes and middots) and panic on a
/// non-char-boundary slice. Normalising once on read removes the whole class.
/// It mirrors `performance_docs::read_normalized`.
fn read_normalized(path: &Path) -> String {
    std::fs::read_to_string(path)
        .unwrap_or_else(|err| panic!("cannot read {}: {err}", path.display()))
        .replace("\r\n", "\n")
}

/// Reads the source of one core module.
///
/// A file module is one file. A directory module is every `.rs` file under
/// it, joined in name order. So coupling in a submodule counts for its
/// parent module.
fn read_module(path: &Path) -> String {
    if !path.is_dir() {
        return read_normalized(path);
    }
    let mut stack = vec![path.to_path_buf()];
    let mut files = Vec::new();
    while let Some(dir) = stack.pop() {
        let entries = std::fs::read_dir(&dir)
            .unwrap_or_else(|err| panic!("cannot read {}: {err}", dir.display()));
        for entry in entries {
            let child = entry.expect("readable dir entry").path();
            if child.is_dir() {
                stack.push(child);
            } else if child.extension().and_then(|e| e.to_str()) == Some("rs") {
                files.push(child);
            }
        }
    }
    files.sort();
    files
        .iter()
        .map(|file| read_normalized(file))
        .collect::<Vec<_>>()
        .join("\n")
}

fn read_report() -> String {
    let path = report_path();
    let body = std::fs::read_to_string(&path).unwrap_or_else(|err| {
        panic!(
            "issue #966 deliverable 1 is missing: could not read {}: {err}\n\
             The R&D report is the primary deliverable of the spike — the success \
             metric requires leadership to green-light or kill the direction from \
             the report alone, without reading the spike code.",
            path.display()
        )
    });
    body.replace("\r\n", "\n")
}

/// Every coupling mechanism the issue names, with the precise token that
/// identifies real usage (see the module doc on why these are not bare words).
const MECHANISMS: &[(&str, &[&str])] = &[
    (
        "diesel",
        &["diesel::", "diesel_async", "diesel_migrations", "#[diesel("],
    ),
    ("skip-locked", &["SKIP LOCKED"]),
    // Blocking pessimistic row lock, distinct from the non-blocking claim
    // above. Detected through the Diesel DSL, not the raw `FOR UPDATE` text.
    // The codebase has no `.skip_locked()` DSL call, so `.for_update()` is
    // always a blocking lock. The DSL set is a superset of the modules that
    // issue raw-SQL row locks (`queue`, `timeout`; both also use the DSL).
    // Matching the raw text would be wrong. It flags `mutex` for a doc comment
    // reading "No `FOR UPDATE`" and for a unit test asserting
    // `!expr.contains("FOR UPDATE")`. It also cannot separate
    // `FOR UPDATE OF t SKIP LOCKED` from a blocking lock.
    ("row-lock", &[".for_update()"]),
    // Postgres-only raw SQL that Diesel does not abstract. A module can look
    // like plain CRUD through the ORM and still be unportable because of the
    // SQL it embeds. Every token here is genuinely Postgres-only:
    //   `#>>`            JSONB path extract (SQLite JSON1 has no equivalent operator).
    //   `EXTRACT(EPOCH`  (SQLite uses `strftime('%s', …)`).
    //   `JOIN LATERAL`   (SQLite has no LATERAL).
    //   `~ '`            POSIX regex (SQLite has no REGEXP without a UDF).
    //   `::TYPE`         Postgres cast syntax (SQLite uses `CAST(x AS t)`).
    // `JOIN LATERAL`, not bare `LATERAL`, for the same reason as the row lock.
    // `queue` and `execution` both *talk about* `LATERAL` in doc comments. A
    // module must not count as coupled because it documents a construct.
    //
    // On the cast tokens: an earlier revision listed only UPPERCASE type names
    // and so missed every lowercase spelling of the *same* construct
    // (`'[]'::jsonb`, `$1::bigint`, `payloads::text`). That is a different
    // defect from the open-enumeration problem below — case is a *bounded*
    // dimension, so it is closable, and it is closed here.
    //
    // The first two tokens close it structurally, not by listing types. A
    // Postgres cast is `<expr>::<type>`. `'::` and `)::` match the *cast
    // position* (after a literal or a closing paren), whatever the type or its
    // case. Neither is valid Rust syntax, so both are
    // SQL-only by construction. The remaining lowercase type names cover the
    // `$1::bigint` and `ident::text` forms, which have no such anchor.
    //
    // Deliberately NOT matched, because each has a real Rust false positive.
    // Bare `::` matches every path (`Self::Variant`, `std::fmt`). `::uuid`
    // matches the re-exported `autumn_harvest::uuid` in a doc comment and in
    // `lib.rs`. `::interval` matches `tokio::time::interval`. Case-insensitive
    // matching is likewise rejected: it would flag `diesel::sql_types::Text`
    // and its siblings as Postgres casts.
    (
        "raw-pg-sql",
        &[
            "#>>",
            "@>",
            "EXTRACT(EPOCH",
            "JOIN LATERAL",
            "~ '",
            // Cast position — case- and type-agnostic, SQL-only by syntax.
            "'::",
            ")::",
            // Explicit spellings for casts with no positional anchor.
            "::TEXT",
            "::BIGINT",
            "::INT4",
            "::NUMERIC",
            "::UUID",
            "::TIMESTAMPTZ",
            "::DOUBLE PRECISION",
            "::text",
            "::jsonb",
            "::int8",
            "::bigint",
        ],
    ),
    // Reaches for Diesel's raw-SQL escape hatch at all.
    //
    // This is the *closed* rule, and it exists because the list above is not
    // one. Each of three reviews found a dialect construct that the token list
    // missed. First the blocking row lock, then JSONB/`LATERAL`/regex, then
    // JSONB `@>`/`||` and `NOW()`. That shows that enumerating dialect features
    // cannot terminate. The set of Postgres-only syntax is open, and every miss
    // silently understates the port.
    //
    // Detecting the escape hatch instead cannot miss a construct, because it
    // does not enumerate constructs. It is a weaker claim — raw SQL *may* be
    // portable ANSI — so it is deliberately not evidence of coupling on its
    // own. What it does establish is that the module's portability cannot be
    // read off its Diesel usage, which is precisely what class (a) asserts.
    // `raw_sql_modules_are_never_classified_trivially_traitable` enforces that.
    // `const_sql!` and `ConstSql` are the constant fragment of
    // `cached_stmt` (issue #2651). It is the same escape hatch as `sql::<`
    // with a type of its own, so the closed rule must name it too.
    (
        "raw-sql",
        &[
            "sql::<",
            "sql_query(",
            "define_sql_function",
            "sql_function!",
            "const_sql!",
            "ConstSql",
        ],
    ),
    ("listen/notify", &["pg_notify", "LISTEN "]),
    // Both prefixes are required, and together they are exhaustive. Each of the
    // ten Postgres advisory-lock functions is named `pg_advisory_*` or
    // `pg_try_advisory_*`. That is session/transaction x shared/exclusive x
    // try/block, plus the two unlocks. An earlier revision matched only
    // `pg_advisory`. That does not substring-match `pg_try_advisory_xact_lock`,
    // because `try_` is infixed. So it missed the concurrency-cap claim in
    // `queue` and the fleet-wide registration lock in `scheduler`.
    //
    // Unlike the dialect list above, this family is *closed*. It is a fixed,
    // documented set of Postgres functions, so a prefix pair covers it exactly.
    ("advisory-lock", &["pg_advisory", "pg_try_advisory"]),
    ("to_regclass", &["to_regclass"]),
    ("gen_random_uuid", &["gen_random_uuid"]),
    (
        "interval-sql",
        &["INTERVAL '", "make_interval(", "sql_types::Interval"],
    ),
];

/// Modules deliberately excluded from the core Postgres-coupling audit.
///
/// This report sizes the cost of porting the *engine* to an embedded `SQLite`
/// backend. So "core module" means a production engine surface that a port
/// must carry. `chaos` is the issue-#940 deterministic fault-injection
/// **test harness**. Its `points` half is a zero-cost const catalogue with no
/// Postgres coupling. Its only `diesel::`/`pg_notify` tokens are in one doc
/// comment and the `#[cfg(feature = "chaos")]` controller. There a
/// `From<ChaosError> for diesel::result::Error` conversion *simulates* DB
/// errors at injection points. No production or default build compiles it,
/// and no port carries it to `SQLite`. It is not an engine surface that this
/// report judges. Auditing it would list a test scaffold among the modules
/// leadership must decide to port, the opposite of the report's signal. So
/// it is skipped, like the `bin` directory, as an *explicit, documented*
/// decision, not a silent hole. `excluded_modules_all_exist` keeps the list
/// from rotting past a rename.
const AUDIT_EXCLUDED_MODULES: &[&str] = &["chaos"];

/// Subdirectories of `crates/autumn-harvest/src` that the flat scan skips, with the
/// reason for each.
///
/// `dst` is the simulation harness of issue #1830. It is test
/// infrastructure, like `chaos`, and a port to `SQLite` does not carry it. It
/// also has no Postgres coupling.
/// `skipped_subdirectories_have_no_postgres_coupling` checks that every file
/// in it stays free of the `MECHANISMS` tokens, so the skip cannot hide
/// coupling.
///
/// `testing` holds the workflow simulation of issue #2033, under the
/// `testing` feature. It is test infrastructure, like `dst`, and it has no
/// Postgres coupling. The same check covers it.
///
/// `sandbox` holds the sandboxed code activities. It is backend-neutral: a
/// sandbox run is an ordinary activity, so a port to `SQLite` carries it with
/// no change. The same check keeps it free of Postgres coupling, nested
/// directories included.
///
/// `time` holds the date and time helpers of ADR 0018. They are
/// backend-neutral: formats, parsing, zones and serde adapters. The
/// Postgres wrappers are not in it. They are in the flat `time_sql.rs`, so
/// the inventory records their coupling. The same check keeps `time` free of
/// Postgres coupling.
///
/// `schedule_plan` holds the catch-up and overlap plans of the scheduler.
/// They are pure slot arithmetic, and the `SQLite` tick calls them too. The
/// same check keeps them free of Postgres coupling.
const SKIPPED_SUBDIRS: &[&str] = &["dst", "sandbox", "schedule_plan", "testing", "time"];

/// R&D spike subdirectories of `crates/autumn-harvest/src` that the flat scan
/// skips, each with the Cargo feature that turns it on.
///
/// A spike is not an engine surface. It sits behind a feature that the
/// default build leaves off, and no production path calls it. So a port to
/// `SQLite` does not carry it, the same reason that `chaos` is out of scope.
/// A spike can have Postgres coupling, so it cannot go in `SKIPPED_SUBDIRS`.
/// `spike_subdirectories_stay_out_of_the_default_build` checks the gate.
/// A spike that becomes a production module must leave this list and enter
/// the inventory.
const SPIKE_SUBDIRS: &[(&str, &str)] = &[("atomicity", "atomicity-spike")];

/// Every auditable core module directly under `crates/autumn-harvest/src`, as
/// `(module name, path)`.
///
/// A module is a `.rs` file, or a directory with a `mod.rs`. A directory
/// module has its directory as its path.
///
/// The single source of truth for "core module". The coupling detector and the
/// derived-totals denominator share it, so the two never disagree about scope.
/// It refuses any other subdirectory (a nested module could carry coupling the
/// inventory never sees). It applies the documented test-only exclusions.
fn core_module_files() -> Vec<(String, PathBuf)> {
    let src = repo_root().join("crates/autumn-harvest/src");
    let entries = std::fs::read_dir(&src)
        .unwrap_or_else(|err| panic!("cannot read {}: {err}", src.display()));

    let mut files: Vec<(String, PathBuf)> = Vec::new();
    let mut subdirs: Vec<String> = Vec::new();
    for entry in entries {
        let path = entry.expect("readable dir entry").path();
        if path.is_dir() {
            // The scan is deliberately flat: core is a flat module tree, and a
            // flat scan keeps module names unambiguous (`foo.rs` -> `foo`).
            // A *silently* flat scan would let a nested module carry coupling
            // that the inventory never sees. These guards exist to prevent that
            // rot. So a new subdirectory is an explicit decision, not an accident.
            let name = path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or_default()
                .to_string();
            if name == "bin"
                || SKIPPED_SUBDIRS.contains(&name.as_str())
                || SPIKE_SUBDIRS.iter().any(|(dir, _)| *dir == name)
            {
                continue;
            }
            // A directory with `mod.rs` is one module, split over files.
            // It keeps its name (`worker/` -> `worker`), so the inventory
            // does not change. `read_module` reads all of its files.
            if path.join("mod.rs").is_file() {
                files.push((name, path));
            } else {
                subdirs.push(name);
            }
            continue;
        }
        if path.extension().and_then(|e| e.to_str()) != Some("rs") {
            continue;
        }
        let module = path
            .file_stem()
            .and_then(|s| s.to_str())
            .expect("module file stem")
            .to_string();
        // Documented test-only exclusions — see AUDIT_EXCLUDED_MODULES.
        if AUDIT_EXCLUDED_MODULES.contains(&module.as_str()) {
            continue;
        }
        files.push((module, path));
    }
    assert!(
        subdirs.is_empty(),
        "`crates/autumn-harvest/src` gained subdirectory module(s) {subdirs:?}, which this \
         flat scan does not descend into. A nested module could carry Postgres \
         coupling the inventory never sees — exactly the rot these guards exist to \
         catch. Either make the scan recursive (and decide how nested modules are \
         named in the inventory) or add the directory to the skip list with a \
         reason."
    );
    files
}

/// Re-derives the Postgres-coupling inventory from the core crate's sources.
///
/// Returns `module name -> sorted set of mechanisms`, for every module that
/// exhibits at least one. This is the ground truth the report is checked
/// against; it is computed fresh on every run so the audit cannot go stale.
fn detect_coupled_modules() -> BTreeMap<String, BTreeSet<&'static str>> {
    let mut found: BTreeMap<String, BTreeSet<&'static str>> = BTreeMap::new();
    for (module, path) in core_module_files() {
        let body = read_module(&path);

        let mut mechanisms = BTreeSet::new();
        for (label, tokens) in MECHANISMS {
            if tokens.iter().any(|token| body.contains(token)) {
                mechanisms.insert(*label);
            }
        }
        if !mechanisms.is_empty() {
            found.insert(module, mechanisms);
        }
    }
    assert!(
        !found.is_empty(),
        "detector found no Postgres-coupled modules at all — the detector is \
         broken (or the source layout moved), not the report"
    );
    found
}

/// One parsed inventory row: `| `module` | coupling | class | note |`.
struct InventoryRow {
    /// The mechanisms named in the coupling cell, as a set.
    coupling: BTreeSet<String>,
    /// The classification cell, verbatim and trimmed (expected `(a)`/`(b)`/`(c)`).
    class: String,
    /// The whole row, for error messages.
    raw: String,
}

/// The report's inventory rows: Markdown table lines whose first cell is a
/// backticked module name.
///
/// Parses *by cell index*, not by searching the whole row. Whole-row matching
/// passes a coupling cell of `diesel` when the note cell contains
/// "skip-locked". It also lets a note reading "not (c)" satisfy a
/// classification check. Both pass a containment test, and both mean the
/// table is lying.
fn inventory_rows(report: &str) -> BTreeMap<String, InventoryRow> {
    let section = markdown_section(report, "Postgres-coupling inventory").unwrap_or_else(|| {
        panic!(
            "the report must contain a section headed \"Postgres-coupling inventory\" \
             holding the module-by-module table"
        )
    });

    let mut rows: BTreeMap<String, InventoryRow> = BTreeMap::new();
    for line in section.lines() {
        let trimmed = line.trim();
        if !trimmed.starts_with('|') {
            continue;
        }
        // A leading `|` makes `split` yield an empty first element, so the
        // table's cells start at index 1.
        let cells: Vec<&str> = trimmed.split('|').map(str::trim).collect();
        let Some(first_cell) = cells.get(1) else {
            continue;
        };
        // A module cell is exactly a backticked identifier: `queue`.
        let Some(name) = first_cell
            .strip_prefix('`')
            .and_then(|c| c.strip_suffix('`'))
        else {
            continue;
        };
        if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            continue;
        }
        let coupling = cells
            .get(2)
            .unwrap_or(&"")
            .split(',')
            .map(str::trim)
            .filter(|m| !m.is_empty())
            .map(str::to_string)
            .collect();
        let row = InventoryRow {
            coupling,
            class: (*cells.get(3).unwrap_or(&"")).to_string(),
            raw: trimmed.to_string(),
        };
        if let Some(previous) = rows.insert(name.to_string(), row) {
            panic!(
                "the inventory lists `{name}` twice. A duplicate row means one of \
                 the two classifications is invisible to a reader (and to these \
                 guards, which key on module name).\nFirst:  {}\nSecond: {trimmed}",
                previous.raw
            );
        }
    }
    rows
}

/// Extracts the body of a `##`/`###` section by heading substring, up to the
/// next heading of the same-or-shallower depth.
///
/// Offsets come from `split_inclusive('\n')`, which keeps the terminator in the
/// slice. So the running offset is exact for any line ending. A rebuilt
/// `line.len() + 1` is off by one per line under CRLF and can slice
/// mid-character. A `#` inside a fenced code block is not a heading.
fn markdown_section<'a>(document: &'a str, heading_contains: &str) -> Option<&'a str> {
    let mut start: Option<usize> = None;
    let mut depth = 0usize;
    let mut offset = 0usize;
    let mut in_fence = false;
    for raw in document.split_inclusive('\n') {
        let line = raw.trim_end_matches(['\n', '\r']);
        if line.trim_start().starts_with("```") {
            in_fence = !in_fence;
        } else if !in_fence && line.starts_with('#') {
            let this_depth = line.chars().take_while(|c| *c == '#').count();
            match start {
                // A heading at the same or shallower depth closes the section.
                Some(begin) if this_depth <= depth => return Some(&document[begin..offset]),
                None if line.contains(heading_contains) => {
                    start = Some(offset);
                    depth = this_depth;
                }
                // Deeper heading inside the section, or a heading before it starts.
                Some(_) | None => {}
            }
        }
        offset += raw.len();
    }
    // Unterminated section: runs to end of document.
    start.map(|begin| &document[begin..])
}

/// A skipped subdirectory must not carry Postgres coupling. Otherwise the
/// skip would hide the coupling that the inventory exists to record.
#[test]
fn skipped_subdirectories_have_no_postgres_coupling() {
    for dir in SKIPPED_SUBDIRS {
        let path = repo_root().join("crates/autumn-harvest/src").join(dir);
        // Walk nested directories too, so a nested module cannot hide
        // coupling behind the skip.
        let mut pending = vec![path];
        let mut sources = Vec::new();
        while let Some(next) = pending.pop() {
            let entries = std::fs::read_dir(&next)
                .unwrap_or_else(|err| panic!("cannot read {}: {err}", next.display()));
            for entry in entries {
                let entry = entry.expect("readable dir entry").path();
                if entry.is_dir() {
                    pending.push(entry);
                } else {
                    sources.push(entry);
                }
            }
        }
        let mut files = 0;
        for file in sources {
            if file.extension().and_then(|e| e.to_str()) != Some("rs") {
                continue;
            }
            files += 1;
            let body = read_normalized(&file);
            for (label, tokens) in MECHANISMS {
                let hit = tokens.iter().find(|token| body.contains(**token));
                assert!(
                    hit.is_none(),
                    "{} is in a skipped subdirectory but has {label} coupling ({hit:?}). \
                     Remove it from SKIPPED_SUBDIRS and inventory it.",
                    file.display()
                );
            }
        }
        assert!(files > 0, "skipped subdirectory {dir} has no .rs files");
    }
}

#[test]
fn spike_subdirectories_stay_out_of_the_default_build() {
    let manifest = std::fs::read_to_string(repo_root().join("crates/autumn-harvest/Cargo.toml"))
        .expect("read the crate manifest");
    let default = manifest
        .lines()
        .find(|line| line.starts_with("default = "))
        .expect("the crate has default features");
    let lib = read_normalized(&repo_root().join("crates/autumn-harvest/src/lib.rs"));
    for (dir, feature) in SPIKE_SUBDIRS {
        assert!(
            repo_root()
                .join("crates/autumn-harvest/src")
                .join(dir)
                .is_dir(),
            "`SPIKE_SUBDIRS` lists `{dir}`, but the directory does not exist"
        );
        assert!(
            manifest.contains(&format!("\n{feature} = [")),
            "the spike `{dir}` names the feature `{feature}`, which Cargo.toml lacks"
        );
        assert!(
            !default.contains(&format!("\"{feature}\"")),
            "the default build turns on the spike feature `{feature}`: {default}"
        );
        let gate = format!("#[cfg(feature = \"{feature}\")]\n#[doc(hidden)]\npub mod {dir};");
        assert!(
            lib.contains(&gate),
            "lib.rs must declare `{dir}` behind `{feature}` only: expected `{gate}`"
        );
    }
}

#[test]
fn report_exists_and_is_decision_ready() {
    let report = read_report();
    // The sections leadership needs in order to decide without reading code.
    for heading in [
        "Decision",
        "Postgres-coupling inventory",
        "StorageBackend",
        "Cost to the Postgres path",
        "Test-suite portability",
        "Recommendation",
        "hub",
        "Timebox",
        "embedded backends",
    ] {
        assert!(
            markdown_section(&report, heading).is_some(),
            "issue #966 requires the report to cover {heading:?}, but no heading \
             contains that text.\nHeadings present:\n{}",
            report
                .lines()
                .filter(|l| l.starts_with('#'))
                .collect::<Vec<_>>()
                .join("\n")
        );
    }
}

/// The audit's own exceptions must be falsifiable.
///
/// A skip list is only honest while every entry names a module that exists. A
/// rename or deletion leaves a stale exclusion. It could later swallow a
/// *different*, real module that gets the same file name.
/// This mirrors `inventory_lists_no_module_that_is_not_actually_coupled`, which
/// forbids the report itself from carrying phantom rows.
#[test]
fn excluded_modules_all_exist() {
    let src = repo_root().join("crates/autumn-harvest/src");
    for excluded in AUDIT_EXCLUDED_MODULES {
        let path = src.join(format!("{excluded}.rs"));
        assert!(
            path.exists(),
            "`AUDIT_EXCLUDED_MODULES` skips `{excluded}`, but {} does not exist. \
             A stale exclusion is a silent hole — remove the entry, or the audit \
             could later miss a real module that reuses the name.",
            path.display()
        );
    }
}

#[test]
fn inventory_covers_every_postgres_coupled_core_module() {
    let report = read_report();
    let detected = detect_coupled_modules();
    let rows = inventory_rows(&report);

    let missing: Vec<String> = detected
        .iter()
        .filter(|(module, _)| !rows.contains_key(*module))
        .map(|(module, mechanisms)| {
            format!(
                "| `{module}` | {} | (?) | |",
                mechanisms.iter().copied().collect::<Vec<_>>().join(", ")
            )
        })
        .collect();

    assert!(
        missing.is_empty(),
        "the report's Postgres-coupling inventory claims to be exhaustive but \
         omits {} module(s). Issue #966 requires an inventory \"verifiable against \
         a grep-level audit\".\nAdd these rows (classification still to fill in):\n{}",
        missing.len(),
        missing.join("\n")
    );
}

#[test]
fn inventory_lists_no_module_that_is_not_actually_coupled() {
    let report = read_report();
    let detected = detect_coupled_modules();
    let rows = inventory_rows(&report);

    let phantom: Vec<&String> = rows
        .keys()
        .filter(|module| !detected.contains_key(*module))
        .collect();

    assert!(
        phantom.is_empty(),
        "the inventory lists {} module(s) that no longer exist or are no longer \
         Postgres-coupled: {phantom:?}\nA stale row is as misleading as a missing \
         one — delete them, or the audit overstates the coupling.",
        phantom.len()
    );
}

#[test]
fn every_inventoried_module_carries_an_abc_classification() {
    let report = read_report();
    let rows = inventory_rows(&report);
    assert!(
        !rows.is_empty(),
        "the inventory table parsed to zero rows — the table format changed and \
         these guards are no longer reading it"
    );

    // The classification *cell*, matched exactly. A whole-row `contains("(a)")`
    // would be satisfied by a note cell reading "not (a)" — the opposite claim.
    let unjudged: Vec<String> = rows
        .iter()
        .filter(|(_, row)| !matches!(row.class.as_str(), "(a)" | "(b)" | "(c)"))
        .map(|(module, row)| format!("`{module}` (class cell: {:?})", row.class))
        .collect();

    assert!(
        unjudged.is_empty(),
        "issue #966 requires each coupled surface to be classified (a) trivially \
         trait-able, (b) needs a semantic substitute, or (c) fundamentally \
         Postgres-shaped, in the third table cell. These rows do not:\n{}",
        unjudged.join("\n")
    );
}

#[test]
fn every_inventoried_module_records_the_mechanisms_grep_finds() {
    let report = read_report();
    let detected = detect_coupled_modules();
    let rows = inventory_rows(&report);

    let mut wrong = Vec::new();
    for (module, mechanisms) in &detected {
        let Some(row) = rows.get(module) else {
            continue; // covered by the exhaustiveness guard
        };
        // Set *equality*, not containment, and against the coupling cell only.
        // Containment would let a row over-claim (naming a mechanism the module
        // does not use, overstating the port cost) as freely as under-claim.
        let expected: BTreeSet<String> = mechanisms.iter().map(|m| (*m).to_string()).collect();
        if row.coupling != expected {
            let missing: Vec<&String> = expected.difference(&row.coupling).collect();
            let extra: Vec<&String> = row.coupling.difference(&expected).collect();
            wrong.push(format!(
                "`{module}`: row says {:?}, audit finds {:?}{}{}",
                row.coupling,
                expected,
                if missing.is_empty() {
                    String::new()
                } else {
                    format!(" — missing {missing:?}")
                },
                if extra.is_empty() {
                    String::new()
                } else {
                    format!(" — over-claims {extra:?}")
                },
            ));
        }
    }

    assert!(
        wrong.is_empty(),
        "each inventory row's coupling cell must name exactly the mechanisms the \
         audit detects for that module, so a reader can see *why* it is coupled \
         and cannot be misled about how much:\n{}",
        wrong.join("\n")
    );
}

#[test]
fn every_mechanism_has_a_row_and_no_count() {
    let report = read_report();
    let section = markdown_section(&report, "Coupling mechanisms")
        .unwrap_or_else(|| panic!("the report must contain a \"Coupling mechanisms\" section"));
    let rows: Vec<&str> = section
        .lines()
        .map(str::trim)
        .filter(|l| l.starts_with('|'))
        .collect();
    for (label, _) in MECHANISMS {
        assert!(
            rows.iter().any(|l| l.contains(label)),
            "no table row in \"Coupling mechanisms\" mentions {label:?}"
        );
    }
    // A live count in a table cell is the line every feature PR edits. Two
    // open PRs that each add a module then conflict on it.
    let counted: Vec<&&str> = rows
        .iter()
        .filter(|row| row.split('|').map(str::trim).any(is_module_count))
        .collect();
    assert!(
        counted.is_empty(),
        "the mechanism table must not quote live module counts. Each feature PR \
         would edit the same cell, and open PRs would conflict on it. \
         `live_figures_support_the_prose` prints the counts. Rows:\n{counted:#?}"
    );
}

/// True for a cell such as `68 modules` or `1 module`.
fn is_module_count(cell: &str) -> bool {
    let mut words = cell.split_whitespace();
    let number = words.next().is_some_and(|w| w.parse::<usize>().is_ok());
    let unit = matches!(words.next(), Some("module" | "modules"));
    number && unit && words.next().is_none()
}

/// A module that hand-writes SQL cannot be "plain CRUD through Diesel".
///
/// This guard ends the whack-a-mole. The report *defines* class (a) as "plain
/// query/CRUD through Diesel with no Postgres-specific semantics". That claim
/// is false by construction once a module uses `sql::<…>` or `sql_query`.
/// That SQL bypasses the Diesel abstraction, so a human must judge its
/// portability.
///
/// Unlike the `raw-pg-sql` token list, this rule is **closed**. It cannot miss
/// a dialect construct, because it does not enumerate constructs. Each of three
/// reviews found a construct that the token list missed. This rule catches all
/// three classes at once, and would have caught them the first time.
///
/// It deliberately does *not* force a class — raw SQL may be portable ANSI, so
/// (b) is often right. It only forbids the one classification that asserts the
/// module was never hand-written in the first place.
#[test]
fn raw_sql_modules_are_never_classified_trivially_traitable() {
    let report = read_report();
    let detected = detect_coupled_modules();
    let rows = inventory_rows(&report);

    let mislabelled: Vec<&String> = detected
        .iter()
        .filter(|(_, mechanisms)| mechanisms.contains("raw-sql"))
        .filter_map(|(module, _)| rows.get(module).map(|row| (module, row)))
        .filter(|(_, row)| row.class == "(a)")
        .map(|(module, _)| module)
        .collect();

    assert!(
        mislabelled.is_empty(),
        "these modules hand-write SQL through Diesel's escape hatch, so they \
         cannot be class (a) \"plain query/CRUD through Diesel with no \
         Postgres-specific semantics\" — that classification asserts the SQL \
         was never hand-written: {mislabelled:?}\n\
         Read the raw SQL and classify (b) if it is a mechanical rewrite on \
         SQLite, or (c) if porting it drops a capability."
    );
}

/// The live figures, as the guards count them.
struct Figures {
    core: usize,
    coupled: usize,
    class_a: usize,
    class_c: usize,
    raw_sql: usize,
    migrations: usize,
}

fn live_figures() -> Figures {
    let rows = inventory_rows(&read_report());
    let count = |class: &str| rows.values().filter(|row| row.class == class).count();
    let raw_sql = detect_coupled_modules()
        .values()
        .filter(|ms| ms.contains("raw-sql"))
        .count();
    let migrations = std::fs::read_dir(repo_root().join("crates/autumn-harvest/migrations"))
        .expect("migrations dir readable")
        .filter_map(Result::ok)
        .filter(|e| e.path().is_dir())
        .count();
    Figures {
        // Counted from the same source as the coupling detector, so the two
        // agree on scope and on the documented test-only exclusions.
        core: core_module_files().len(),
        coupled: rows.len(),
        class_a: count("(a)"),
        class_c: count("(c)"),
        raw_sql,
        migrations,
    }
}

/// The report's prose ratios must hold against the live tree.
///
/// The report once quoted exact counts: "68 of the 137 core modules", the
/// (a)/(b)/(c) totals, "132 migrations". Each count changed with almost every
/// feature PR. So every open PR edited the same lines, and each merge
/// conflicted the rest. The prose now states ratios, and this guard checks
/// each ratio. A ratio changes only when the finding changes, and then the
/// prose must change too.
///
/// Run with `--nocapture` to print the live counts.
#[test]
fn live_figures_support_the_prose() {
    let report = read_report();
    let f = live_figures();
    eprintln!(
        "core modules: {}\ncoupled modules: {}\nclass (a): {}\nclass (c): {}\n\
         raw SQL: {}\nmigrations: {}",
        f.core, f.coupled, f.class_a, f.class_c, f.raw_sql, f.migrations
    );
    let claims = [
        (
            "**About half of the core modules**",
            f.coupled * 10 >= f.core * 4 && f.coupled * 10 <= f.core * 6,
            "40% to 60% of core modules are coupled",
        ),
        (
            "more than a quarter of the coupled modules are portable",
            f.class_c * 4 > f.coupled,
            "class (c) is over 25% of the coupled modules",
        ),
        (
            "**Class (c) holds more than a quarter of the coupled modules**",
            f.class_c * 4 > f.coupled,
            "class (c) is over 25% of the coupled modules",
        ),
        (
            "outnumbers\n  the trivially trait-able class (a) at least two to one",
            f.class_c >= f.class_a * 2,
            "class (c) is at least twice class (a)",
        ),
        (
            "That most coupled modules hand-write SQL",
            f.raw_sql * 2 > f.coupled,
            "over half of the coupled modules use raw SQL",
        ),
        (
            "**Most coupled modules reach for raw SQL**",
            f.raw_sql * 2 > f.coupled,
            "over half of the coupled modules use raw SQL",
        ),
        (
            "**Every migration** — well over a hundred —",
            f.migrations > 100,
            "there are over 100 migrations",
        ),
    ];
    for (phrase, holds, rule) in claims {
        assert!(
            report.contains(phrase),
            "the report must state {phrase:?}. If the finding changed, change this \
             guard with the prose"
        );
        assert!(
            holds,
            "the report states {phrase:?}, which requires that {rule}. A live audit \
             finds {} core, {} coupled, (a) {}, (c) {}, raw SQL {}, {} migrations. \
             Rewrite the prose and this claim to match the new finding",
            f.core, f.coupled, f.class_a, f.class_c, f.raw_sql, f.migrations
        );
    }
}

#[test]
fn cited_cross_backend_replay_evidence_actually_exists() {
    let report = read_report();
    let cross_backend =
        repo_root().join("crates/autumn-harvest-sqlite/tests/integration/cross_backend.rs");
    let body = std::fs::read_to_string(&cross_backend).unwrap_or_else(|err| {
        panic!(
            "issue #966 requires one cross-backend replay test proving event-log \
             portability; cannot read {}: {err}",
            cross_backend.display()
        )
    });

    // The report must cite a test by name, and that test must exist. Citing
    // evidence that does not exist is the failure mode this guards.
    assert!(
        report.contains("sqlite_history_replays_on_core_replayer"),
        "the report must cite the cross-backend replay test by name so a reader \
         can verify the portability invariant themselves"
    );
    assert!(
        body.contains("fn sqlite_history_replays_on_core_replayer"),
        "the report cites `sqlite_history_replays_on_core_replayer`, but no such \
         test exists in {}",
        cross_backend.display()
    );
}

#[test]
fn zero_regression_to_the_postgres_path_is_structurally_true() {
    // The spike's first invariant: saying "no" stays free, and the Postgres
    // build is untouched. Both halves are checkable from the manifests rather
    // than asserted in prose.
    // Compare against *directives*, not raw text. A comment explaining why core
    // has no rusqlite dependency fails a raw `contains`. A comment mentioning
    // `default-features = false` satisfies one.
    let core_directives =
        manifest_directives(&repo_root().join("crates/autumn-harvest/Cargo.toml"));
    // Issue #2258: the opt-in owner disk cache may pull `rusqlite`, but only as
    // an optional dependency that the `owner-disk-cache` feature enables. The
    // default build must never reach it.
    // Issue #2429: the Ledger census hook traces SQLite statements. Its
    // `ledger-census` feature is opt-in too, and only a census run enables it.
    for line in core_directives.iter().filter(|l| l.contains("rusqlite")) {
        let optional_dep = line.starts_with("rusqlite") && line.contains("optional = true");
        let feature_edge =
            line.starts_with("owner-disk-cache =") || line.starts_with("ledger-census =");
        assert!(
            optional_dep || feature_edge,
            "core must not depend on rusqlite outside the opt-in `owner-disk-cache` \
             and `ledger-census` features — the SQLite backend is a downstream \
             companion crate, never a core dependency. Found:\n  {line}"
        );
    }
    let default_features = core_directives
        .iter()
        .find(|l| l.starts_with("default ="))
        .expect("core declares its default features");
    assert!(
        !default_features.contains("owner-disk-cache")
            && !default_features.contains("ledger-census")
            && !default_features.contains("rusqlite"),
        "the default build of core must not pull rusqlite. Found:\n  {default_features}"
    );
    assert!(
        !core_directives
            .iter()
            .any(|l| l.contains("autumn-harvest-sqlite")),
        "core must not depend on the SQLite crate; the dependency edge points \
         the other way"
    );

    let sqlite_directives =
        manifest_directives(&repo_root().join("crates/autumn-harvest-sqlite/Cargo.toml"));
    let core_dep = sqlite_directives
        .iter()
        .find(|l| l.starts_with("autumn-harvest") && !l.starts_with("autumn-harvest-"))
        .unwrap_or_else(|| {
            panic!(
                "the SQLite crate must declare a dependency on core; no \
                 `autumn-harvest = ...` directive found"
            )
        });
    assert!(
        core_dep.contains("default-features = false"),
        "the SQLite crate must depend on core with `default-features = false` so \
         it pulls the determinism core without Diesel/Postgres. Found:\n  {core_dep}"
    );
}

/// `markdown_section` must be line-ending agnostic.
///
/// This is pinned directly, not left to the report's own content. The failure
/// mode is *content-dependent*, so the report is an unreliable canary. The
/// original code rebuilt byte offsets as `line.len() + 1` from `str::lines()`,
/// which strips `\r`. Under a CRLF checkout the running offset drifts one byte
/// per line. The drift *panics* only when it lands inside a multi-byte
/// character. Otherwise it silently mis-slices.
///
/// That is how it escaped review. The guards passed locally against a CRLF
/// copy of the working-tree report, where the drift landed on a char boundary.
/// They panicked on the Windows CI leg against the committed one, at
/// `byte index 14684 ... inside '→'`. A one-line edit anywhere above an em dash
/// flips which of those happens. So a fixture with a known multi-byte
/// character asserts the invariant, not the live document.
#[test]
fn markdown_section_is_line_ending_agnostic() {
    let lf = "# Title\n\nIntro — with an em dash.\n\n## Wanted\n\nBody → arrow.\n\n## Next\n\nElsewhere.\n";
    let crlf = lf.replace('\n', "\r\n");

    let from_lf = markdown_section(lf, "Wanted").expect("LF section found");
    let from_crlf = markdown_section(&crlf, "Wanted").expect("CRLF section found");

    // Same content modulo line endings. The CRLF slice must also be a valid,
    // complete section, not a shifted one. That is the part that panicked.
    assert_eq!(
        from_crlf.replace("\r\n", "\n"),
        from_lf,
        "the section extracted from a CRLF document must match the LF one"
    );
    assert!(
        from_crlf.starts_with("## Wanted"),
        "CRLF section must start at its heading, not a shifted offset: {from_crlf:?}"
    );
    assert!(
        from_crlf.contains("Body → arrow."),
        "CRLF section must contain its body intact: {from_crlf:?}"
    );
    assert!(
        !from_crlf.contains("Elsewhere"),
        "the section must stop at the next same-depth heading: {from_crlf:?}"
    );
}

/// A `#` inside a fenced code block is not a heading.
///
/// The report is free to include shell snippets, and `# comment` is the most
/// ordinary line in one. Treating it as a heading would silently truncate
/// whichever section contained it.
#[test]
fn markdown_section_ignores_headings_inside_code_fences() {
    let doc = "## Wanted\n\n```bash\n# not a heading\ngrep -r foo\n```\n\nStill in the section.\n\n## Next\n\nElsewhere.\n";
    let section = markdown_section(doc, "Wanted").expect("section found");
    assert!(
        section.contains("Still in the section."),
        "a `#` comment inside a code fence must not close the section: {section:?}"
    );
    assert!(
        !section.contains("Elsewhere"),
        "the real next heading must still close the section: {section:?}"
    );
}

/// The **whole** workflow step stanza containing `needle`, from its `- name:`
/// through to the line before the next step's `- name:` (or the end of the
/// block).
///
/// Bounding at the *next* step, not at `needle`, is the load-bearing part. An
/// earlier revision sliced only up to the matched text, inside the `run:` line.
/// So every key written *after* `run:` was invisible. GitHub Actions ignores key
/// order within a step. Moving an `if:` below `run:` re-gated the guards, and
/// the test that exists to prevent that kept passing. A guard that a two-line
/// reordering can evade is worse than no guard, because it also reports
/// success.
fn workflow_step_stanza<'a>(block: &'a str, needle: &str) -> Option<&'a str> {
    const STEP: &str = "\n      - name:";
    let at = block.find(needle)?;
    let start = block[..at].rfind(STEP).unwrap_or(0);
    // Search for the next step from just past this stanza's own `- name:`, so
    // the marker we started from is not rediscovered as the terminator.
    let after_marker = start + STEP.len();
    let end = block[after_marker..]
        .find(STEP)
        .map_or(block.len(), |rel| after_marker + rel);
    Some(&block[start..end])
}

#[test]
fn step_stanza_covers_keys_written_after_run() {
    // `if:` placed *below* `run:` — valid YAML, identical semantics to placing
    // it above, and invisible to a slice that stops at the `run:` line.
    let block = "\n      - name: Some earlier step\n        run: echo earlier\n\
                 \n      - name: Guard step\n        run: cargo test GUARD_FILTER\n\
                 \n        if: needs.changes.outputs.code == 'true'\n\
                 \n      - name: A later step\n        run: echo later\n";

    let stanza = workflow_step_stanza(block, "GUARD_FILTER").expect("stanza is present");

    assert!(
        stanza.contains("\n        if:"),
        "the stanza must extend past `run:` to the next step, or an `if:` \
         written below `run:` re-gates the guards undetected. Stanza:\n{stanza}"
    );
    assert!(
        !stanza.contains("A later step"),
        "the stanza must stop at the next step, not swallow it — otherwise an \
         unrelated neighbour's `if:` would raise a false alarm. Stanza:\n{stanza}"
    );
    assert!(
        !stanza.contains("Some earlier step"),
        "the stanza must start at its own `- name:`, not an earlier step's. \
         Stanza:\n{stanza}"
    );
}

/// These guards must actually execute on a docs-only pull request.
///
/// The change most likely to rot this report is a pull request that edits
/// *only* `docs/rnd/sqlite-feasibility.md`. CI would skip exactly that change.
/// The `changes` job classifies `docs/**` and `*.md` as `code=false`, and every
/// step of the `test` matrix is gated on `code == 'true'`. The `lint` job runs
/// ungated, but Clippy only *compiles* this file.
///
/// So the guards need a `cargo test` step in the ungated `lint` job. This
/// asserts that the step is there and has no condition that puts it back
/// behind the same gate. It mirrors
/// `performance_docs::performance_guards_run_on_docs_only_changes`. That guard
/// exists because its suite once could not fire on the change class it was
/// written for.
#[test]
fn guards_run_on_docs_only_changes() {
    const FILTER: &str = "--test integration sqlite_feasibility_docs::";
    let workflow = read_normalized(&repo_root().join(".github/workflows/ci.yml"));

    // The step must exist and must name this module as its filter. A step that
    // runs some *other* test satisfies a looser check but leaves these guards
    // unexecuted.
    let step = workflow
        .lines()
        .find(|line| line.contains(FILTER))
        .unwrap_or_else(|| {
            panic!(
                "ci.yml must run the sqlite_feasibility_docs guards from a step that \
                 is not gated on `changes.outputs.code`, or a docs-only PR — the \
                 change class these guards exist for — skips them entirely"
            )
        });
    assert!(
        step.trim_start().starts_with("run:"),
        "expected the guard invocation to be a step `run:` line, found: {step}"
    );

    // It must live in `lint`, the ungated job. `test` is gated per-step on
    // `changes.outputs.code`, so a step there proves nothing for docs-only PRs.
    let lint_start = workflow
        .find("\n  lint:")
        .expect("ci.yml must define a `lint` job");
    let test_start = workflow
        .find("\n  test:")
        .expect("ci.yml must define a `test` job");
    let step_at = workflow.find(FILTER).expect("located above");
    assert!(
        step_at > lint_start && step_at < test_start,
        "the sqlite_feasibility_docs guard step must live in the ungated `lint` \
         job; a step in the `test` matrix is gated on `changes.outputs.code` and \
         so does not run on a docs-only PR"
    );

    // And it must be unconditional. A step that grew an `if:` is back behind a
    // gate — which is the exact regression this test exists to prevent.
    let block = &workflow[lint_start..test_start];
    let stanza = workflow_step_stanza(block, FILTER)
        .expect("the guard step is inside the lint block, located above");
    assert!(
        !stanza.contains("\n        if:"),
        "the sqlite_feasibility_docs guard step has acquired an `if:` condition. \
         It must run unconditionally: a condition is how guards like these stopped \
         running on docs-only PRs in the first place. Stanza:\n{stanza}"
    );
}

/// Manifest lines with comments and blanks stripped, so guards assert on what
/// Cargo reads rather than on prose that happens to sit in the file.
fn manifest_directives(path: &Path) -> Vec<String> {
    read_normalized(path)
        .lines()
        .map(|line| line.split_once('#').map_or(line, |(code, _)| code).trim())
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect()
}
