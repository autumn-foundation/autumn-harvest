//! Guards the docs of agent write reversibility (issues #2993 and #3010).
//! They are ADR 0023 and its index row, the hub, each phase record, the
//! guide section and the changelog entry.
//!
//! The design is in `docs/design/DESIGN-2972.md`. Section 9 of
//! `docs/design/DESIGN-2972-0-types.md` names this guard.

use std::path::{Path, PathBuf};

use autumn_harvest_agent::Reversibility;
use autumn_harvest_agent::reversibility::Finding;

/// The guide that holds the section.
const GUIDE: &str = "docs/agent-adapter.md";

const SECTION: &str = "## 29. Reversibility of agent writes (issue #2972)";

/// The GitHub anchor of [`SECTION`].
const SECTION_ANCHOR: &str = "29-reversibility-of-agent-writes-issue-2972";

const ADR: &str = "docs/adr/0023-write-reversibility.md";

/// The file name of the ADR, as the ADR index links it.
const ADR_FILE: &str = "0023-write-reversibility.md";

const ADR_INDEX: &str = "docs/adr/README.md";

const DESIGN_README: &str = "docs/design/README.md";

/// The file name of the hub in `docs/design/`.
const HUB_FILE: &str = "DESIGN-2972.md";

/// The prefix of each phase record in `docs/design/`.
const RECORD_PREFIX: &str = "DESIGN-2972-";

/// The file name of the phase 0 record.
const PHASE_0: &str = "DESIGN-2972-0-types.md";

/// The heading of the Tool API table of the phase 0 record.
const TOOL_API: &str = "### 5.2 Tool API: phase 0 methods";

/// The anchor of the built-in declaration table of the phase 0 record.
const BUILTIN_TABLE: &str = "54-built-in-declarations";

/// The header of the built-in declaration table of the phase 0 record.
const BUILTIN_HEADER: &str = "| Tool | Scope | Class | Basis |";

/// The header of the Tool API table of the phase 0 record.
const TOOL_API_HEADER: &str = "| Method | Default | Phase |";

/// The file name of the phase 1 record.
const PHASE_1: &str = "DESIGN-2972-1-shadow.md";

/// The anchor of the gate section of the phase 1 record. It lists what
/// phase 1 ships.
const PHASE_1_GATE: &str = "10-gate-and-what-it-ships";

/// The heading of the patch id table of the hub.
const PATCH_IDS: &str = "### 2.2 Patch ids";

/// The header of the patch id table of the hub.
const PATCH_IDS_HEADER: &str = "| Patch id | Gates | Phase |";

/// The anchor of the drain precondition of the hub.
const DRAIN: &str = "23-drain-precondition-and-old-workers";

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(std::path::Path::parent)
        .expect("crate directory must have a parent")
        .to_path_buf()
}

fn read(relative: &str) -> String {
    let path = repo_root().join(relative);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
        .replace("\r\n", "\n")
}

/// `text` with each run of white space folded to one space, so a fact
/// can wrap across lines.
fn flat(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn design(file: &str) -> String {
    read(&format!("docs/design/{file}"))
}

/// The text of the section that opens with `heading`, up to the next
/// heading of the same level or a higher one, outside code fences.
fn section<'a>(text: &'a str, heading: &str) -> &'a str {
    let start = text
        .find(&format!("\n{heading}\n"))
        .unwrap_or_else(|| panic!("the text lacks `{heading}`"))
        + 1;
    let level = heading.chars().take_while(|c| *c == '#').count();
    let body = &text[start..];
    let mut at = heading.len() + 1;
    let mut fenced = false;
    for line in body[at..].lines() {
        if line.trim_start().starts_with("```") {
            fenced = !fenced;
        }
        let hashes = line.chars().take_while(|c| *c == '#').count();
        if !fenced && (1..=level).contains(&hashes) && line[hashes..].starts_with(' ') {
            return &body[..at];
        }
        at += line.len() + 1;
    }
    body
}

/// The GitHub anchor of each heading in `text`, outside code fences.
///
/// A repeated heading gets the suffix `-1`, `-2` and so on, as GitHub
/// gives it.
fn anchors(text: &str) -> Vec<String> {
    let mut found: Vec<String> = Vec::new();
    let mut bases: Vec<String> = Vec::new();
    let mut fenced = false;
    for line in text.lines() {
        if line.trim_start().starts_with("```") {
            fenced = !fenced;
            continue;
        }
        let title = line.trim_start_matches('#');
        if fenced || title.len() == line.len() || !title.starts_with(' ') {
            continue;
        }
        let slug: String = title
            .trim()
            .to_lowercase()
            .chars()
            .filter_map(|c| match c {
                ' ' => Some('-'),
                c if c.is_alphanumeric() || c == '-' || c == '_' => Some(c),
                _ => None,
            })
            .collect();
        let repeats = bases.iter().filter(|base| **base == slug).count();
        bases.push(slug.clone());
        found.push(if repeats == 0 {
            slug
        } else {
            format!("{slug}-{repeats}")
        });
    }
    found
}

/// The target of each Markdown link in `text`: each inline `](target)` and
/// each reference definition `[name]: target`.
fn links(text: &str) -> Vec<String> {
    let inline = text
        .split("](")
        .skip(1)
        .filter_map(|rest| rest.split(')').next());
    let defined = text.lines().filter_map(|line| {
        let rest = line.strip_prefix('[')?;
        let (_, target) = rest.split_once("]: ")?;
        Some(target.trim())
    });
    inline
        .chain(defined)
        .map(|target| target.trim_matches(['<', '>']).to_owned())
        .collect()
}

/// True when `text` links `file`, with or without an anchor.
fn links_file(text: &str, file: &str) -> bool {
    links(text)
        .iter()
        .any(|target| target.split('#').next() == Some(file))
}

/// The file name of each phase record in `docs/design/`, sorted.
fn records() -> Vec<String> {
    let dir = repo_root().join("docs/design");
    let mut names: Vec<String> = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("list {}: {e}", dir.display()))
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .filter(|name| {
            name.starts_with(RECORD_PREFIX)
                && Path::new(name).extension().is_some_and(|ext| ext == "md")
        })
        .collect();
    names.sort();
    names
}

/// The text of each changelog entry: each fragment, then the two files
/// that a collation moves each fragment into.
fn changelog_entries() -> Vec<String> {
    let dir = repo_root().join("docs/changelog.d");
    let mut texts: Vec<String> = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("list {}: {e}", dir.display()))
        .filter_map(|entry| {
            let path = entry.ok()?.path();
            let name = path.file_name()?.to_str()?;
            if name == "README.md" {
                return None;
            }
            std::fs::read_to_string(&path).ok()
        })
        .collect();
    texts.push(read("CHANGELOG.md"));
    texts.push(read("docs/shipped-work.md"));
    texts
}

/// The changelog entry of the phase 0 docs, which names the ADR and the
/// guide section.
fn phase_0_entry() -> String {
    let guide_link = format!("agent-adapter.md#{SECTION_ANCHOR}");
    changelog_entries()
        .into_iter()
        .find(|text| text.contains(ADR_FILE) && text.contains(&guide_link))
        .unwrap_or_else(|| {
            panic!("a changelog entry must link {ADR} and the guide section `#{SECTION_ANCHOR}`")
        })
}

#[test]
fn the_reversibility_docs_exist_and_link_each_other() {
    let adr = read(ADR);
    assert!(
        adr.starts_with("# ADR 0023: "),
        "{ADR} must open with its number"
    );
    let index = read(ADR_INDEX);
    assert!(
        index
            .lines()
            .any(|line| line.starts_with(&format!("| [0023]({ADR_FILE}) | "))),
        "{ADR_INDEX} must hold the row of ADR 0023"
    );
    let readme = read(DESIGN_README);
    for link in [format!("../adr/{ADR_FILE}"), HUB_FILE.to_owned()] {
        assert!(
            links_file(&readme, &link),
            "{DESIGN_README} must link `{link}`"
        );
    }

    let records = records();
    assert!(
        records.iter().any(|name| name == PHASE_0),
        "the phase 0 record `{PHASE_0}` must exist"
    );
    let guide_from_design = "../agent-adapter.md";
    let hub = design(HUB_FILE);
    assert!(
        links_file(&hub, &format!("../adr/{ADR_FILE}")),
        "the hub must link the ADR"
    );
    assert!(
        links_file(&hub, guide_from_design),
        "the hub must link the guide section"
    );
    for name in &records {
        assert!(links_file(&hub, name), "the hub must link `{name}`");
        let record = design(name);
        assert!(links_file(&record, HUB_FILE), "`{name}` must link the hub");
        assert!(
            links_file(&record, &format!("../adr/{ADR_FILE}")),
            "`{name}` must link the ADR"
        );
        assert!(
            links_file(&adr, &format!("../design/{name}")),
            "{ADR} must link `{name}`"
        );
    }
    assert!(
        links_file(&adr, &format!("../design/{HUB_FILE}")),
        "{ADR} must link the hub"
    );
    assert!(
        links_file(&adr, guide_from_design),
        "{ADR} must link the guide section"
    );
    assert!(
        links_file(&design(PHASE_0), guide_from_design),
        "the phase 0 record must link the guide section"
    );

    let guide = read(GUIDE);
    let text = section(&guide, SECTION);
    for link in [
        format!("adr/{ADR_FILE}"),
        format!("design/{HUB_FILE}"),
        format!("design/{PHASE_0}"),
    ] {
        assert!(links_file(text, &link), "{SECTION} must link `{link}`");
    }

    let entry = phase_0_entry();
    assert!(
        links(&entry)
            .iter()
            .any(|target| target.ends_with(HUB_FILE)),
        "the changelog entry must link the hub"
    );
}

#[test]
fn each_cross_link_names_a_real_file_and_heading() {
    let guide = read(GUIDE);
    let mut sources: Vec<(PathBuf, String)> = vec![
        (repo_root().join(GUIDE), section(&guide, SECTION).to_owned()),
        (repo_root().join(ADR), read(ADR)),
    ];
    for name in std::iter::once(HUB_FILE.to_owned()).chain(records()) {
        sources.push((repo_root().join("docs/design").join(&name), design(&name)));
    }
    for (path, text) in &sources {
        let dir = path.parent().expect("a doc has a directory");
        for target in links(text) {
            let (file, anchor) = target.split_once('#').unwrap_or((&target, ""));
            let crossed = [ADR_FILE, HUB_FILE, RECORD_PREFIX, "agent-adapter.md"]
                .iter()
                .any(|name| file.contains(name));
            if file.is_empty() || file.starts_with("http") || !crossed {
                continue;
            }
            let linked = dir.join(file);
            assert!(
                linked.exists(),
                "{} links `{target}`, which does not exist",
                path.display()
            );
            if anchor.is_empty() {
                continue;
            }
            let body = std::fs::read_to_string(&linked)
                .unwrap_or_else(|e| panic!("read {}: {e}", linked.display()));
            assert!(
                anchors(&body).iter().any(|known| known == anchor),
                "{} links `{target}`, and no heading has that anchor",
                path.display()
            );
        }
    }
}

#[test]
fn the_anchor_scan_skips_fences_and_numbers_repeats() {
    let text = "## A b\n```sh\n## Not a heading\n```\n### A b\n## A b c\n## C (d #1)\n";
    assert_eq!(anchors(text), ["a-b", "a-b-1", "a-b-c", "c-d-1"]);
    assert_eq!(
        anchors(&format!("{SECTION}\n")),
        [SECTION_ANCHOR],
        "the anchor constant must match the heading"
    );
}

#[test]
fn the_link_scan_reads_inline_and_reference_links() {
    let text = "See [a](b.md#c) and [d][e].\n\n[e]: f.md\n[g]: <h i.md>\n";
    assert_eq!(links(text), ["b.md#c", "f.md", "h i.md"]);
}

#[test]
fn the_section_names_each_phase_0_method() {
    let record = design(PHASE_0);
    let table = section(&record, TOOL_API);
    let methods: Vec<&str> = table
        .lines()
        .filter_map(|line| line.strip_prefix("| `fn "))
        .filter_map(|rest| rest.split('(').next())
        .collect();
    assert!(
        methods.contains(&"reversibility"),
        "{TOOL_API} no longer lists `reversibility`; update this guard"
    );
    let guide = read(GUIDE);
    let text = section(&guide, SECTION);
    for method in methods {
        assert!(
            text.contains(&format!("`{method}()`")),
            "{SECTION} must name the method `{method}()` of {TOOL_API}"
        );
    }
}

#[test]
fn the_section_names_each_lint_code() {
    let guide = read(GUIDE);
    let text = section(&guide, SECTION);
    for finding in [
        Finding::Undeclared,
        Finding::Clamped {
            declared: Reversibility::Clean,
        },
        Finding::UnsafeRetriable,
    ] {
        let code = finding.code();
        assert!(
            text.contains(&format!("`{code}`")),
            "{SECTION} must name the lint code `{code}`"
        );
    }
}

#[test]
fn the_section_links_the_record_tables_and_copies_none() {
    let guide = read(GUIDE);
    let text = section(&guide, SECTION);
    let record = design(PHASE_0);
    for header in [BUILTIN_HEADER, TOOL_API_HEADER] {
        assert!(
            record.contains(header),
            "the phase 0 record no longer has `{header}`; update this guard"
        );
        assert!(
            !text.contains(header),
            "{SECTION} must link the table `{header}`, not copy it"
        );
    }
    let link = format!("design/{PHASE_0}#{BUILTIN_TABLE}");
    assert!(
        text.contains(&format!("]({link})")),
        "{SECTION} must link `{link}`"
    );
}

/// The patch ids of the hub table whose phase cell names phase 1. A cell
/// such as `1 on` or `1, 2` names it.
fn phase_1_patch_ids(hub: &str) -> Vec<String> {
    let table = section(hub, PATCH_IDS);
    assert!(
        table.contains(PATCH_IDS_HEADER),
        "{PATCH_IDS} no longer has `{PATCH_IDS_HEADER}`; update this guard"
    );
    table
        .lines()
        .filter_map(|line| {
            let cells: Vec<&str> = line.split('|').map(str::trim).collect();
            let [_, id, _, phase, _] = cells.as_slice() else {
                return None;
            };
            let id = id.strip_prefix('`')?.strip_suffix('`')?;
            phase
                .split([',', ' '])
                .any(|word| word == "1")
                .then(|| id.to_owned())
        })
        .collect()
}

#[test]
fn the_section_names_each_phase_1_patch_id_and_links_the_phase_1_gate() {
    let hub = design(HUB_FILE);
    let ids = phase_1_patch_ids(&hub);
    assert!(
        ids.iter().any(|id| id == "agent_reversibility"),
        "{PATCH_IDS} no longer gives `agent_reversibility` to phase 1; update this guard"
    );
    let guide = read(GUIDE);
    let text = section(&guide, SECTION);
    for id in &ids {
        assert!(
            text.contains(&format!("`{id}`")),
            "{SECTION} must name the phase 1 patch id `{id}`"
        );
    }
    for link in [
        format!("design/{PHASE_1}#{PHASE_1_GATE}"),
        format!("design/{HUB_FILE}#{DRAIN}"),
    ] {
        assert!(
            text.contains(&format!("]({link})")),
            "{SECTION} must link `{link}`"
        );
    }
    assert!(
        anchors(&design(PHASE_1)).iter().any(|a| a == PHASE_1_GATE),
        "the phase 1 record lacks the anchor `{PHASE_1_GATE}`"
    );
}

#[test]
fn the_patch_scan_reads_the_phase_cell() {
    let hub = "\n### 2.2 Patch ids\n\n| Patch id | Gates | Phase |\n|---|---|---|\n\
        | `a` | x | 1 |\n| `b_<name>` | y | 1 on |\n| `c` | z | 2 |\n\
        | `d` | w | 1, 3 |\n| `e` | v | 10 |\n\n## 3. Next\n| `f` | u | 1 |\n";
    assert_eq!(phase_1_patch_ids(hub), ["a", "b_<name>", "d"]);
}

#[test]
fn the_section_states_that_phase_0_changes_no_behaviour() {
    let guide = read(GUIDE);
    let text = flat(section(&guide, SECTION));
    for fact in ["changes no runtime behaviour", "`Irreversible`", "`Shadow`"] {
        assert!(text.contains(fact), "{SECTION} must state `{fact}`");
    }
}

#[test]
fn the_changelog_entry_keeps_the_invariants_of_the_hub() {
    let entry = flat(&phase_0_entry());
    for fact in [
        "No new `WorkflowEvent` variant",
        "`harvest_events`",
        "No migration",
    ] {
        assert!(
            entry.contains(fact),
            "the changelog entry of the phase 0 docs must state `{fact}`"
        );
    }
}

/// The text of the CI job `name`, up to the next job.
fn job<'a>(ci: &'a str, name: &str) -> &'a str {
    let header = format!("\n  {name}:\n");
    let start = ci
        .find(&header)
        .unwrap_or_else(|| panic!("ci.yml lacks the job `{name}`"))
        + 1;
    let body = &ci[start..];
    let end = body
        .match_indices("\n  ")
        .skip(1)
        .find(|(at, _)| {
            body[at + 3..]
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_lowercase())
        })
        .map_or(body.len(), |(at, _)| at);
    &body[..end]
}

#[test]
fn ci_runs_these_guards_on_docs_only_changes() {
    let ci = read(".github/workflows/ci.yml");
    let snippets = job(&ci, "doc-snippets");
    assert!(
        !snippets.contains("outputs.code"),
        "the job doc-snippets must run on docs-only changes"
    );
    assert!(
        snippets.contains("--test reversibility_docs"),
        "the job doc-snippets must run these guards"
    );
}
