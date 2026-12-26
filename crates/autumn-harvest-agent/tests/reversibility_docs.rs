//! Guards the docs of agent write reversibility (issues #2993, #3010, #3032,
//! #3052 and #3067). They are ADR 0023 and its index row, the hub and each
//! phase record. They are also the guide sections, the phase 2, 3 and 4
//! upgrade guides and the changelog entry.
//!
//! The design is in `docs/design/DESIGN-2972.md`. Section 9 of
//! `docs/design/DESIGN-2972-0-types.md` names this guard.

use std::path::{Path, PathBuf};

use autumn_harvest_agent::harness::NOT_SAVED_NOTE;
use autumn_harvest_agent::mcp_import::REFUSAL_CODES;
use autumn_harvest_agent::mcp_import::proof::MAX_INVERSE_ARGS;
use autumn_harvest_agent::reserved::TOOL_RECONCILE_PREFIX;
use autumn_harvest_agent::reversibility::{
    ENTRY_DIGEST_CHANGED, ENTRY_UNCHECKED, Fence, Finding, OUTCOME_UNKNOWN, ReconcileVerdict,
};
use autumn_harvest_agent::{Reversibility, UNKNOWN_OUTCOME_ATTR};

/// The guide that holds the section.
const GUIDE: &str = "docs/agent-adapter.md";

/// The how-to guide. It links the section, the ADR and the upgrade guide.
const HOW_TO: &str = "docs/reversibility.md";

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

/// The file name of the phase 2 record.
const PHASE_2: &str = "DESIGN-2972-2-unknown-outcome.md";

/// The anchor of the section of the phase 2 record that says why a rollback
/// below phase 2 is unsupported.
const PHASE_2_UNKNOWN: &str = "55-unknown-outcome-and-reconcile";

/// The upgrade guide of phase 2.
const UPGRADE: &str = "docs/upgrading/agent-unknown-outcome.md";

/// The path of [`UPGRADE`] from the guide.
const UPGRADE_FROM_GUIDE: &str = "upgrading/agent-unknown-outcome.md";

/// The heading of the drain precondition of the upgrade guide.
const UPGRADE_DRAIN: &str = "## Drain before the opt-in or a ceiling above `Off`";

/// The GitHub anchor of [`UPGRADE_DRAIN`].
const UPGRADE_DRAIN_ANCHOR: &str = "drain-before-the-opt-in-or-a-ceiling-above-off";

/// The GitHub anchor of the rollback limit of the upgrade guide.
const UPGRADE_ROLLBACK_ANCHOR: &str =
    "no-rollback-below-phase-2-while-agent_unknown_outcome-is-set";

/// The subsection of the guide on the `Enforce` mode.
const ENFORCE: &str = "### Enforce mode (phase 2)";

/// The guide section on approvals. It holds the pending gate, the reconcile
/// and the texts that the model reads.
const APPROVALS: &str = "## 5. Approvals";

/// The guide section on the cost of a crash.
const CRASH: &str = "## 6. What a crash costs";

/// The anchor of the guide subsection on the re-run guard.
const REDISPATCH: &str = "a-re-dispatch-of-a-tool-call-issue-3020";

/// The CLI command that answers a pending entry.
const ANSWER_COMMAND: &str = "harvest agents answer \"$EXEC\" reconcile";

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
        (repo_root().join(HOW_TO), read(HOW_TO)),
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
        Finding::NoFenceCase {
            fence: Fence::VersionCas,
        },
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
    patch_ids(hub, "1")
}

/// The patch ids of the hub table whose phase cell names `wanted`.
fn patch_ids(hub: &str, wanted: &str) -> Vec<String> {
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
                .any(|word| word == wanted)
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
    assert_eq!(patch_ids(hub, "2"), ["c"]);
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

/// The patch ids of phase 2, read from the hub table.
fn phase_2_patch_ids() -> Vec<String> {
    let ids = patch_ids(&design(HUB_FILE), "2");
    assert!(
        ids.iter().any(|id| id == "agent_reversibility_unknown"),
        "{PATCH_IDS} no longer gives `agent_reversibility_unknown` to phase 2; update this guard"
    );
    ids
}

/// The phase 3 record (issue #3052).
const PHASE_3: &str = "DESIGN-2972-3-compensation.md";

/// The anchor of the phase 3 gate.
const PHASE_3_GATE: &str = "10-gate-and-what-it-ships";

/// The phase 3 upgrade guide.
const UPGRADE_3: &str = "docs/upgrading/agent-compensation.md";

/// The path of the phase 3 upgrade guide from the guide.
const UPGRADE_3_FROM_GUIDE: &str = "upgrading/agent-compensation.md";

/// The guide subsection of the lift of the class clamp.
const LIFT: &str = "### The lift of the class clamp (phase 3)";

/// The patch ids of phase 3, read from the hub table.
fn phase_3_patch_ids() -> Vec<String> {
    let ids = patch_ids(&design(HUB_FILE), "3");
    assert!(
        ids.iter()
            .any(|id| id == "agent_reversibility_compensation"),
        "{PATCH_IDS} no longer gives `agent_reversibility_compensation` to phase 3; update this guard"
    );
    ids
}

/// Issue #3052. The phase 3 upgrade guide states the drain, the new
/// registrations, the undo source, the lift and each struct literal that
/// breaks. The upgrading README links it.
#[test]
fn the_phase_3_upgrade_guide_states_the_drain_the_source_and_the_lift() {
    let readme = read("docs/upgrading/README.md");
    assert!(
        links_file(&readme, "agent-compensation.md"),
        "the upgrading README must link {UPGRADE_3}"
    );
    let upgrade = read(UPGRADE_3);
    assert!(
        anchors(&upgrade)
            .iter()
            .any(|known| known == UPGRADE_DRAIN_ANCHOR),
        "{UPGRADE_3} lacks the anchor `{UPGRADE_DRAIN_ANCHOR}`"
    );
    let drain = section(&upgrade, UPGRADE_DRAIN);
    let link = format!("../design/{HUB_FILE}#{DRAIN}");
    assert!(
        drain.contains(&format!("]({link})")),
        "{UPGRADE_DRAIN} of {UPGRADE_3} must link `{link}`"
    );
    let text = flat(drain);
    for id in phase_3_patch_ids() {
        assert!(
            text.contains(&format!("`{id}`")),
            "{UPGRADE_DRAIN} of {UPGRADE_3} must name the phase 3 patch id `{id}`"
        );
    }
    let text = flat(&upgrade);
    for fact in [
        "`agent_tool_capture`",
        "`agent_tool_effect`",
        "`agent_tool_compensate`",
        "`agent_compensation_admit`",
        "`agent_compensation_close`",
        "`agent_compensation`",
        "`AgentHarness::undo_source`",
        "`postgres::Discards`",
        "`AgentHarness::undo_window`",
        "`compensates()`",
        "`clamped`",
        "R19",
        "`ToolCallRequest`",
        "`ToolOutcome`",
        "`AgentReport`",
        "`MemoryBlock`",
        "`NoFenceCase`",
    ] {
        assert!(text.contains(fact), "{UPGRADE_3} must state {fact}");
    }
}

/// Issue #3052. The guide states the lift and names each phase 3 patch id.
/// It links the drain of the phase 3 upgrade guide and the phase 3 gate.
#[test]
fn the_guide_states_the_lift_of_the_class_clamp() {
    let guide = read(GUIDE);
    let text = section(section(&guide, SECTION), LIFT);
    for link in [
        format!("{UPGRADE_3_FROM_GUIDE}#{UPGRADE_DRAIN_ANCHOR}"),
        format!("design/{PHASE_3}#{PHASE_3_GATE}"),
    ] {
        assert!(
            text.contains(&format!("]({link})")),
            "{LIFT} must link `{link}`"
        );
    }
    let text = flat(text);
    for id in phase_3_patch_ids() {
        assert!(
            text.contains(&format!("`{id}`")),
            "{LIFT} must name the phase 3 patch id `{id}`"
        );
    }
    for fact in [
        "`compensates()`",
        "`clamped`",
        "R19",
        "`FnTool`",
        "C step",
        "precondition",
    ] {
        assert!(text.contains(fact), "{LIFT} must state {fact}");
    }
    let record = design(PHASE_3);
    let gate = section(&record, "## 10. Gate and what it ships");
    let target = format!("../{}", UPGRADE_3.trim_start_matches("docs/"));
    assert!(
        links(gate).contains(&target),
        "the phase 3 gate must link `{target}`"
    );
}

/// The heading of the rollback limit of the upgrade guide.
fn upgrade_rollback() -> String {
    format!("## No rollback below phase 2 while `{UNKNOWN_OUTCOME_ATTR}` is set")
}

#[test]
fn the_upgrade_guide_states_the_drain_precondition_and_the_rollback_limit() {
    let readme = read("docs/upgrading/README.md");
    assert!(
        links_file(&readme, "agent-unknown-outcome.md"),
        "the upgrading README must link {UPGRADE}"
    );
    let upgrade = read(UPGRADE);
    let found = anchors(&upgrade);
    for anchor in [UPGRADE_DRAIN_ANCHOR, UPGRADE_ROLLBACK_ANCHOR] {
        assert!(
            found.iter().any(|known| known == anchor),
            "{UPGRADE} lacks the anchor `{anchor}`"
        );
    }

    let drain = section(&upgrade, UPGRADE_DRAIN);
    let link = format!("../design/{HUB_FILE}#{DRAIN}");
    assert!(
        drain.contains(&format!("]({link})")),
        "{UPGRADE_DRAIN} must link `{link}`"
    );
    let text = flat(drain);
    for id in phase_2_patch_ids() {
        assert!(
            text.contains(&format!("`{id}`")),
            "{UPGRADE_DRAIN} must name the phase 2 patch id `{id}`"
        );
    }
    for fact in [
        "opt-in",
        "`Off`",
        "`Shadow`",
        "`Enforce`",
        "`agent_tool_reconcile`",
    ] {
        assert!(text.contains(fact), "{UPGRADE_DRAIN} must state `{fact}`");
    }

    let heading = upgrade_rollback();
    let rollback = section(&upgrade, &heading);
    let link = format!("../design/{PHASE_2}#{PHASE_2_UNKNOWN}");
    assert!(
        rollback.contains(&format!("]({link})")),
        "{heading} must link `{link}`"
    );
    let text = flat(rollback);
    for fact in [
        format!("`{UNKNOWN_OUTCOME_ATTR}`"),
        "`AgentState.unresolved`".to_owned(),
        "`list_running_with_search_attrs`".to_owned(),
        format!("filter=attrs.{UNKNOWN_OUTCOME_ATTR} = true"),
        format!("`{TOOL_RECONCILE_PREFIX}`"),
    ] {
        assert!(text.contains(&fact), "{heading} must state `{fact}`");
    }
}

#[test]
fn the_guide_names_the_drain_and_the_rollback_limit_of_enforce() {
    let guide = read(GUIDE);
    let text = section(&guide, ENFORCE);
    for anchor in [UPGRADE_DRAIN_ANCHOR, UPGRADE_ROLLBACK_ANCHOR] {
        let link = format!("{UPGRADE_FROM_GUIDE}#{anchor}");
        assert!(
            text.contains(&format!("]({link})")),
            "{ENFORCE} must link `{link}`"
        );
    }
    let text = flat(text);
    for id in phase_2_patch_ids() {
        assert!(
            text.contains(&format!("`{id}`")),
            "{ENFORCE} must name the phase 2 patch id `{id}`"
        );
    }
    for fact in [
        format!("`{UNKNOWN_OUTCOME_ATTR}`"),
        "`AgentState.unresolved`".to_owned(),
        "rollback".to_owned(),
    ] {
        assert!(text.contains(&fact), "{ENFORCE} must state `{fact}`");
    }
}

#[test]
fn section_5_names_the_pending_gate_the_reconcile_and_the_model_texts() {
    let guide = read(GUIDE);
    let text = flat(section(&guide, APPROVALS));
    let mut facts = vec![
        format!("{{\"error\":\"{OUTCOME_UNKNOWN}\""),
        flat(NOT_SAVED_NOTE),
        format!("`{TOOL_RECONCILE_PREFIX}`"),
        format!("`{UNKNOWN_OUTCOME_ATTR}`"),
        "`agent_tool_reconcile`".to_owned(),
        "`ReconcileAnswer`".to_owned(),
        ANSWER_COMMAND.to_owned(),
    ];
    for verdict in [
        ReconcileVerdict::Landed,
        ReconcileVerdict::NotLanded,
        ReconcileVerdict::ClearAll,
    ] {
        let wire = serde_json::to_value(verdict).expect("a verdict encodes");
        let name = wire.as_str().expect("a verdict encodes as a string");
        facts.push(format!("`{name}`"));
    }
    for fact in facts {
        assert!(text.contains(&fact), "{APPROVALS} must state `{fact}`");
    }
}

#[test]
fn section_6_names_the_rerun_guard_and_earlier_starts() {
    let guide = read(GUIDE);
    assert!(
        anchors(&guide).iter().any(|anchor| anchor == REDISPATCH),
        "{GUIDE} lacks the anchor `{REDISPATCH}`"
    );
    let text = section(&guide, CRASH);
    assert!(
        text.contains(&format!("](#{REDISPATCH})")),
        "{CRASH} must link `#{REDISPATCH}`"
    );
    let text = flat(text);
    for fact in [
        "`ActivityContext::earlier_starts`",
        "`AgentHarness::rerun_in_doubt`",
        "`ToolContext::attempt`",
        "redrive",
        "reclaim",
        format!("`{OUTCOME_UNKNOWN}`").as_str(),
    ] {
        assert!(text.contains(fact), "{CRASH} must state `{fact}`");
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

/// The phase 4 record (issue #3067).
const PHASE_4: &str = "DESIGN-2972-4-mcp.md";

/// The anchor of the phase 4 gate.
const PHASE_4_GATE: &str = "10-gate-and-what-it-ships";

/// The anchor of the manifest section of the phase 4 record.
const PHASE_4_MANIFEST: &str = "51-mcp-manifest";

/// The heading of the test rows of the phase 4 record.
const PHASE_4_TESTS: &str = "## 9. Tests";

/// The heading of the gate of the phase 4 record.
const PHASE_4_GATE_HEADING: &str = "## 10. Gate and what it ships";

/// The mark of the gate walk in the phase 4 gate.
const GATE_WALK: &str = "**Gate walk (#3067).**";

/// The phase 4 upgrade guide.
const UPGRADE_4: &str = "docs/upgrading/agent-mcp-import.md";

/// The path of the phase 4 upgrade guide from the guide.
const UPGRADE_4_FROM_GUIDE: &str = "upgrading/agent-mcp-import.md";

/// The heading of the drain of the phase 4 upgrade guide.
const UPGRADE_4_DRAIN: &str = "## Drain before an imported tool in an `Enforce` run";

/// The GitHub anchor of [`UPGRADE_4_DRAIN`].
const UPGRADE_4_DRAIN_ANCHOR: &str = "drain-before-an-imported-tool-in-an-enforce-run";

/// The guide subsection of imported MCP tools.
const IMPORTED: &str = "### Imported MCP tools (phase 4)";

/// The GitHub anchor of [`IMPORTED`].
const IMPORTED_ANCHOR: &str = "imported-mcp-tools-phase-4";

/// The cells of each row of the Markdown table in `text`, trimmed. A row
/// opens with `|`. The header and the rule row are skipped.
fn table_rows(text: &str) -> Vec<Vec<String>> {
    text.lines()
        .filter(|line| line.starts_with('|'))
        .map(|line| {
            let inner = line.trim().trim_start_matches('|').trim_end_matches('|');
            inner
                .split('|')
                .map(|cell| cell.trim().to_owned())
                .collect()
        })
        .filter(|cells: &Vec<String>| {
            !cells
                .iter()
                .all(|cell| cell.chars().all(|c| c == '-' || c == ':'))
        })
        .collect()
}

/// The text inside each pair of backticks in `cell`.
fn code_spans(cell: &str) -> Vec<&str> {
    cell.split('`').skip(1).step_by(2).collect()
}

/// The sentences of `cell`, each without its final full stop.
fn sentences(cell: &str) -> Vec<String> {
    cell.split(". ")
        .map(|sentence| sentence.trim().trim_end_matches('.').to_owned())
        .filter(|sentence| !sentence.is_empty())
        .collect()
}

/// Each case of the phase 4 rows of the test table of the phase 4 record.
fn phase_4_cases() -> Vec<String> {
    let record = design(PHASE_4);
    let mut cases = Vec::new();
    for cells in table_rows(section(&record, PHASE_4_TESTS)) {
        if let [_, case, phase] = cells.as_slice()
            && phase == "4"
        {
            cases.extend(sentences(case));
        }
    }
    cases
}

/// Each row of the gate walk of the phase 4 record: the case, the tests
/// and the file that holds them.
fn gate_walk_rows() -> Vec<(String, Vec<String>, String)> {
    let record = design(PHASE_4);
    let gate = section(&record, PHASE_4_GATE_HEADING);
    let walk = gate
        .split_once(GATE_WALK)
        .unwrap_or_else(|| panic!("{PHASE_4_GATE_HEADING} of {PHASE_4} lacks `{GATE_WALK}`"))
        .1;
    let mut rows = Vec::new();
    for cells in table_rows(walk) {
        let [case, tests, file] = cells.as_slice() else {
            continue;
        };
        let Some(file) = code_spans(file).first().copied() else {
            continue;
        };
        let tests: Vec<String> = code_spans(tests).into_iter().map(str::to_owned).collect();
        rows.push((
            case.trim_end_matches('.').to_owned(),
            tests,
            file.to_owned(),
        ));
    }
    rows
}

#[test]
fn the_table_scans_read_rows_spans_and_sentences() {
    let text = "| A | B | C |\n|---|---|---|\n| x. y | `t` and `u` | `f.rs` |\nno\n";
    assert_eq!(
        table_rows(text),
        [
            vec!["A".to_owned(), "B".to_owned(), "C".to_owned()],
            vec![
                "x. y".to_owned(),
                "`t` and `u`".to_owned(),
                "`f.rs`".to_owned()
            ],
        ]
    );
    assert_eq!(code_spans("`t` and `u`"), ["t", "u"]);
    assert_eq!(sentences("A b. C `d. e` f."), ["A b", "C `d", "e` f"]);
}

/// Issue #3067. Each case of the phase 4 test rows has a row in the gate
/// walk. Each test that a row names exists in its file. So the gate
/// cannot close over a case that no test covers.
#[test]
fn the_phase_4_gate_walk_names_a_test_for_each_case() {
    let cases = phase_4_cases();
    assert!(
        cases
            .iter()
            .any(|case| case == "A missing entry fails closed"),
        "{PHASE_4_TESTS} of {PHASE_4} no longer lists `A missing entry fails closed`; update this guard"
    );
    let rows = gate_walk_rows();
    for case in &cases {
        assert!(
            rows.iter().any(|(walked, _, _)| walked == case),
            "the gate walk of {PHASE_4} has no row for the case `{case}`"
        );
    }
    for (case, tests, file) in &rows {
        assert!(
            !tests.is_empty(),
            "the gate walk row `{case}` names no test"
        );
        let source = read(file);
        for test in tests {
            assert!(
                source.contains(&format!("fn {test}(")),
                "the gate walk row `{case}` names `{test}`, which {file} does not define"
            );
        }
    }
}

/// Issue #3067. The hub marks phase 4 landed, and the phase 4 gate holds
/// its gate walk and links the phase 4 upgrade guide.
#[test]
fn the_hub_marks_phase_4_landed_with_its_gate_walk() {
    let hub = design(HUB_FILE);
    let row = section(&hub, "### 6.2 Phase index")
        .lines()
        .find(|line| line.starts_with("| 4 | "))
        .expect("the phase index has a row for phase 4");
    assert!(
        row.trim_end().ends_with("| landed |"),
        "the phase index must mark phase 4 landed: {row}"
    );
    let record = design(PHASE_4);
    let gate = section(&record, PHASE_4_GATE_HEADING);
    assert!(
        gate.contains(GATE_WALK),
        "{PHASE_4_GATE_HEADING} must hold `{GATE_WALK}`"
    );
    let target = format!("../{}", UPGRADE_4.trim_start_matches("docs/"));
    assert!(
        links(gate).contains(&target),
        "the phase 4 gate must link `{target}`"
    );
}

/// Issue #3067. The phase 4 upgrade guide states the drain, the new fields
/// and each signature that breaks. The upgrading README links it.
#[test]
fn the_phase_4_upgrade_guide_states_the_drain_and_the_struct_literals() {
    let readme = read("docs/upgrading/README.md");
    assert!(
        links_file(&readme, "agent-mcp-import.md"),
        "the upgrading README must link {UPGRADE_4}"
    );
    let upgrade = read(UPGRADE_4);
    assert!(
        anchors(&upgrade)
            .iter()
            .any(|known| known == UPGRADE_4_DRAIN_ANCHOR),
        "{UPGRADE_4} lacks the anchor `{UPGRADE_4_DRAIN_ANCHOR}`"
    );
    let drain = section(&upgrade, UPGRADE_4_DRAIN);
    let link = format!("../design/{HUB_FILE}#{DRAIN}");
    assert!(
        drain.contains(&format!("]({link})")),
        "{UPGRADE_4_DRAIN} of {UPGRADE_4} must link `{link}`"
    );
    let text = flat(drain);
    for fact in [
        "no new patch id",
        "`ToolCallRequest.entry_digest`",
        "`agent_tool_effect`",
        "`agent_tool_reconcile`",
        "`Shadow`",
    ] {
        assert!(
            text.contains(fact),
            "{UPGRADE_4_DRAIN} of {UPGRADE_4} must state {fact}"
        );
    }
    let text = flat(&upgrade);
    for fact in [
        "`WorkflowInfo`",
        "`mcp_hints`",
        "`McpWorkflowDescriptor`",
        "`ModelTurn`",
        "`entry_digests`",
        "`ToolContext`",
        "`Waiver::matches`",
        "`reversibility = \"residue\"`",
        "`additive_only`",
        "`idempotent`",
        "`io.autumn-harvest/reversibility`",
    ] {
        assert!(text.contains(fact), "{UPGRADE_4} must state {fact}");
    }
}

/// Issue #3067. The guide tells an operator how to import an MCP tool. It
/// names each refusal code and bound that the code defines, and links the
/// phase 4 record, its gate and the phase 4 upgrade guide.
#[test]
fn the_guide_states_how_to_import_an_mcp_tool() {
    assert_eq!(
        anchors(&format!("{IMPORTED}\n")),
        [IMPORTED_ANCHOR],
        "the anchor constant must match the heading"
    );
    let guide = read(GUIDE);
    let whole = section(&guide, SECTION);
    assert!(
        whole.contains(&format!("](#{IMPORTED_ANCHOR})")),
        "{SECTION} must link `#{IMPORTED_ANCHOR}`"
    );
    let text = section(whole, IMPORTED);
    for link in [
        format!("design/{PHASE_4}#{PHASE_4_MANIFEST}"),
        format!("design/{PHASE_4}#{PHASE_4_GATE}"),
        format!("{UPGRADE_4_FROM_GUIDE}#{UPGRADE_4_DRAIN_ANCHOR}"),
        "mcp-tools.md#export-hints-issue-3065".to_owned(),
    ] {
        assert!(
            text.contains(&format!("]({link})")),
            "{IMPORTED} must link `{link}`"
        );
    }
    assert!(
        text.contains("```rust\n"),
        "{IMPORTED} must hold a Rust fence that the guide harness compiles"
    );
    let text = flat(text);
    let mut facts: Vec<String> = [
        "`Manifest::from_json`",
        "`mcp_import::canonical::definition_digest`",
        "`McpImportClient`",
        "`ImportTransport`",
        "`ImportTransport::authorization`",
        "`ListChanges::observe`",
        "`ListChanges::session_started`",
        "`McpTool::new`",
        "`McpTool::refresh`",
        "`AgentHarness::tool`",
        "`(External, Irreversible)`",
        "`Clean`",
        "`idempotentHint: true`",
        "`readOnlyHint: true`",
        "`openWorldHint: true`",
        "`tools/list_changed`",
        "`entry_digest`",
        "`$.args`",
        "`$.key`",
        "`$.result`",
        "`requires_key_readback`",
        "`key_param`",
        "`precondition_param`",
        "`trusts_refusal`",
        "`classify`",
        "`readback`",
        "`Unsupported`",
        "`mcp` waiver",
        "harvest agents demotion clear",
    ]
    .iter()
    .map(|fact| (*fact).to_owned())
    .collect();
    facts.push(format!("`{ENTRY_DIGEST_CHANGED}`"));
    facts.push(format!("`{ENTRY_UNCHECKED}`"));
    facts.push(format!("{MAX_INVERSE_ARGS} bytes"));
    for code in REFUSAL_CODES {
        facts.push(format!("`{code}`"));
    }
    for fact in facts {
        assert!(text.contains(&fact), "{IMPORTED} must state {fact}");
    }
}

/// The phase 5 record (issue #3076).
const PHASE_5: &str = "DESIGN-2972-5-ledger-export.md";

/// The heading of the test rows of the phase 5 record.
const PHASE_5_TESTS: &str = "## 9. Tests";

/// The heading of the gate of the phase 5 record.
const PHASE_5_GATE_HEADING: &str = "## 10. Gate and what it ships";

/// The mark of the gate walk in the phase 5 gate.
const PHASE_5_GATE_WALK: &str = "**Gate walk (#3076).**";

/// The line before the named cases of both backend files.
const PHASE_5_NAMED: &str = "Both backend files also hold these cases:";

/// The end-to-end case of issue #3076.
const END_TO_END: &str = "an_opted_in_tool_call_exports_and_survives_erasure_end_to_end";

/// One row of the phase 5 gate walk.
struct WalkRow {
    /// The case as the row states it.
    case: String,
    /// `Postgres`, `SQLite` or `Both`.
    backend: String,
    /// The tests that the row names. Empty for an open row.
    tests: Vec<String>,
    /// The file of the tests, if any.
    file: Option<String>,
}

/// Each row of the gate walk of the phase 5 record.
fn phase_5_walk() -> Vec<WalkRow> {
    let record = design(PHASE_5);
    let gate = section(&record, PHASE_5_GATE_HEADING);
    let walk = gate
        .split_once(PHASE_5_GATE_WALK)
        .unwrap_or_else(|| {
            panic!("{PHASE_5_GATE_HEADING} of {PHASE_5} lacks `{PHASE_5_GATE_WALK}`")
        })
        .1;
    let mut rows = Vec::new();
    for cells in table_rows(walk) {
        let [case, backend, tests, file] = cells.as_slice() else {
            continue;
        };
        if case == "Case" {
            continue;
        }
        rows.push(WalkRow {
            case: case.clone(),
            backend: backend.clone(),
            tests: code_spans(tests).into_iter().map(str::to_owned).collect(),
            file: code_spans(file).first().map(|file| (*file).to_owned()),
        });
    }
    rows
}

/// The named cases that section 9 of the phase 5 record lists for both
/// backend files.
fn phase_5_named_cases() -> Vec<String> {
    let record = design(PHASE_5);
    let tests = section(&record, PHASE_5_TESTS);
    let named = tests
        .split_once(PHASE_5_NAMED)
        .unwrap_or_else(|| panic!("{PHASE_5_TESTS} of {PHASE_5} lacks `{PHASE_5_NAMED}`"))
        .1;
    let mut cases = Vec::new();
    for line in named.lines() {
        if let Some(item) = line.strip_prefix("- ")
            && let Some(case) = code_spans(item).first()
        {
            cases.push((*case).to_owned());
        }
    }
    cases
}

/// Issue #3076. Each named case of phase 5 has a row for each backend. The
/// end-to-end case has one too. Each test that a row names exists in its
/// file. So the gate cannot close over a case that no test covers.
#[test]
fn the_phase_5_gate_walk_names_a_test_for_each_case() {
    let named = phase_5_named_cases();
    assert!(
        named
            .iter()
            .any(|case| case == "a_timed_out_write_records_a_code_only_row"),
        "{PHASE_5_TESTS} of {PHASE_5} no longer lists the timeout case; update this guard"
    );
    let rows = phase_5_walk();
    for backend in ["Postgres", "SQLite"] {
        for case in &named {
            let wanted = format!("`{case}`");
            let row = rows
                .iter()
                .find(|row| row.case == wanted && row.backend == backend)
                .unwrap_or_else(|| {
                    panic!("the phase 5 gate walk has no {backend} row for `{case}`")
                });
            assert!(
                row.tests.is_empty() || row.tests.contains(case),
                "the {backend} row of `{case}` must name the test `{case}`"
            );
        }
        assert!(
            rows.iter().any(
                |row| row.backend == backend && row.tests.iter().any(|test| test == END_TO_END)
            ),
            "the phase 5 gate walk has no {backend} row for `{END_TO_END}`"
        );
    }
    for row in &rows {
        assert!(
            ["Postgres", "SQLite", "Both"].contains(&row.backend.as_str()),
            "the gate walk row `{}` names the backend `{}`",
            row.case,
            row.backend
        );
        if row.tests.is_empty() {
            assert!(
                row.file.is_none(),
                "the open row `{}` names a file",
                row.case
            );
            continue;
        }
        let file = row
            .file
            .as_deref()
            .unwrap_or_else(|| panic!("the gate walk row `{}` names no file", row.case));
        let source = read(file);
        for test in &row.tests {
            assert!(
                source.contains(&format!("fn {test}(")),
                "the gate walk row `{}` names `{test}`, which {file} does not define",
                row.case
            );
        }
    }
}

/// Issue #3076. The hub marks phase 5 landed only when no row of the gate
/// walk is open, and marks it landed once none is.
#[test]
fn the_hub_marks_phase_5_landed_only_when_no_gate_row_is_open() {
    let hub = design(HUB_FILE);
    let row = section(&hub, "### 6.2 Phase index")
        .lines()
        .find(|line| line.starts_with("| 5 | "))
        .expect("the phase index has a row for phase 5");
    let landed = row.trim_end().ends_with("| landed |");
    let open: Vec<String> = phase_5_walk()
        .into_iter()
        .filter(|row| row.tests.is_empty())
        .map(|row| format!("{} ({})", row.case, row.backend))
        .collect();
    assert_eq!(
        landed,
        open.is_empty(),
        "the hub phase 5 status `{row}` disagrees with the open gate rows {open:?}"
    );
}
