use super::*;

#[test]
fn a_claimed_row_wins_and_the_flag_picks_the_full_statement() {
    assert_eq!(window_step(true, false), WindowStep::Claimed);
    assert_eq!(window_step(true, true), WindowStep::Claimed);
    assert_eq!(window_step(false, true), WindowStep::Fallback);
    assert_eq!(window_step(false, false), WindowStep::Empty);
}

#[test]
fn the_parser_skips_parentheses_inside_literals() {
    let sql = "WITH a AS ( SELECT ')' AS x ), b AS MATERIALIZED ( SELECT '(''' FROM a ) \
               SELECT x FROM b";
    let (ctes, tail) = split_ctes(sql);
    let found: Vec<_> = ctes.iter().map(|c| (c.name, c.body)).collect();
    assert_eq!(
        found,
        vec![("a", "SELECT ')' AS x"), ("b", "SELECT '(''' FROM a")]
    );
    assert_eq!(tail, "SELECT x FROM b");
}

#[test]
fn a_name_matches_only_as_a_whole_word() {
    assert!(names("FROM seek_deep_window w", "seek_deep_window"));
    assert!(!names("FROM seek_deep_window_x w", "seek_deep_window"));
    assert!(!names("FROM my_legacy_candidate", "legacy_candidate"));
    assert!(names(
        "(SELECT 1 FROM legacy_candidate)",
        "legacy_candidate"
    ));
}

/// The `$n` binds that `sql` names, in ascending order.
fn binds(sql: &str) -> Vec<u32> {
    let mut found: Vec<u32> = sql
        .match_indices('$')
        .filter_map(|(at, _)| {
            let digits: String = sql[at + 1..]
                .chars()
                .take_while(char::is_ascii_digit)
                .collect();
            digits.parse().ok()
        })
        .collect();
    found.sort_unstable();
    found.dedup();
    found
}

#[test]
fn window_claim_sql_holds_for_every_variant() {
    use crate::queue::{
        ClaimFairness, TaskType, claim_query_for, owned_claim_query_for, window_claim_query_for,
    };
    for kind in [None, Some(TaskType::Workflow), Some(TaskType::Activity)] {
        for fenced in [false, true] {
            for owned in [false, true] {
                let case = format!("kind {kind:?}, fenced {fenced}, owned {owned}");
                let full = if owned {
                    owned_claim_query_for(kind, fenced, ClaimFairness::Off)
                } else {
                    claim_query_for(kind, fenced, ClaimFairness::Off)
                };
                let window = window_claim_query_for(kind, fenced, owned);
                for dropped in WINDOW_DROPPED_CTES {
                    assert!(names(full, dropped), "{case}: the full form has {dropped}");
                    assert!(
                        !names(window, dropped),
                        "{case}: the window keeps {dropped}"
                    );
                }
                for kept in ["seek_heads", "seek_candidate", "seek_held", "claimed"] {
                    assert!(names(window, kept), "{case}: the window drops {kept}");
                }
                assert_eq!(
                    binds(window),
                    binds(full),
                    "{case}: both forms bind the same parameters"
                );
                assert!(
                    window.ends_with(&format!(
                        "fb.{WINDOW_FALLBACK_COLUMN} FROM claim_window_fallback fb \
                         LEFT JOIN claimed ON TRUE"
                    )),
                    "{case}: the window form returns its flag"
                );
                if fenced {
                    assert!(window.contains("CROSS JOIN fence "), "{case}: fence kept");
                }
                if owned {
                    assert!(window.starts_with("WITH owner_gate"), "{case}: gate kept");
                }
                // Each copy of the window form is smaller than its full form.
                assert!(
                    window.len() * 10 < full.len() * 7,
                    "{case}: {}",
                    window.len()
                );
            }
        }
    }
}

/// The premise of the split: both deeper scans run only after an empty
/// `seek_candidate`, and their gates are the flag's disjuncts.
#[test]
fn every_deeper_scan_of_the_full_form_waits_for_an_empty_window() {
    let full = crate::queue::claim_task_query();
    let (ctes, _) = split_ctes(full);
    let body = |name: &str| {
        squash(
            ctes.iter()
                .find(|c| c.name == name)
                .unwrap_or_else(|| panic!("CTE {name}"))
                .body,
        )
    };
    let deep = body("seek_deep_candidate");
    assert!(deep.contains(
        "AND NOT EXISTS (SELECT 1 FROM seek_candidate) \
         AND EXISTS (SELECT 1 FROM seek_contended)"
    ));
    let legacy = body("legacy_candidate");
    assert!(legacy.contains(
        "AND NOT EXISTS (SELECT 1 FROM seek_candidate) \
         AND NOT EXISTS (SELECT 1 FROM seek_deep_candidate) \
         AND (EXISTS (SELECT 1 FROM seek_bounds) \
         AND (NOT EXISTS (SELECT 1 FROM seek_contended) \
         OR EXISTS (SELECT 1 FROM seek_deep_bounds)) \
         OR ($4::BIGINT IS NOT NULL AND $4::BIGINT > 0))"
    ));
    assert_eq!(body("candidate"), FULL_CANDIDATE_BODY);
}

#[test]
fn batch_claim_sql_changes_the_lock_limit_the_candidate_and_the_expiry() {
    use crate::queue::{ClaimBatch, TaskType, batch_claim_query_for, window_claim_query_for};
    for kind in [None, Some(TaskType::Workflow), Some(TaskType::Activity)] {
        for fenced in [false, true] {
            let window = window_claim_query_for(kind, fenced, false);
            let (window_ctes, window_tail) = split_ctes(window);
            for batch in [ClaimBatch::Two, ClaimBatch::Four, ClaimBatch::Eight] {
                let case = format!("kind {kind:?}, fenced {fenced}, {batch:?}");
                let sql = batch_claim_query_for(kind, fenced, batch);
                let (ctes, tail) = split_ctes(sql);
                assert_eq!(tail, window_tail, "{case}: the final query");
                assert_eq!(binds(sql), binds(window), "{case}: the binds");
                let changed: Vec<_> = ctes
                    .iter()
                    .filter(|c| {
                        window_ctes
                            .iter()
                            .find(|w| w.name == c.name)
                            .is_none_or(|w| w.text != c.text)
                    })
                    .map(|c| c.name)
                    .collect();
                assert_eq!(
                    changed,
                    [
                        "seek_candidate",
                        "claim_ranked",
                        "candidate",
                        "run_expired_now",
                        "claim_live",
                        "rate_limit_debit",
                        "claimed"
                    ],
                    "{case}"
                );
                assert_eq!(
                    sql.matches(CLAIM_LIVE_SOURCE).count(),
                    2,
                    "{case}: the debit and the claim read the live rows only"
                );
                assert!(
                    !sql.contains("SELECT expired FROM run_expired_now"),
                    "{case}"
                );
                let rows = batch.rows();
                assert!(sql.contains(&format!("LIMIT {rows} FOR UPDATE SKIP LOCKED")));
                assert!(!sql.contains(SEEK_CANDIDATE_LOCK), "{case}");
                assert!(sql.contains(&format!("), {}) )", rows + 1)), "{case}");
            }
        }
    }
}

/// The batch ranks its rows by the sort key of `seek_candidate`.
#[test]
fn the_batch_rank_follows_the_claim_order_without_ageing() {
    let window = crate::queue::window_claim_query_for(None, false, false);
    let (ctes, _) = split_ctes(window);
    let seek = squash(
        ctes.iter()
            .find(|c| c.name == "seek_candidate")
            .map(|c| c.text)
            .unwrap_or_default(),
    );
    assert!(seek.contains(
        "ORDER BY CASE WHEN sticky_worker_id = $1 AND sticky_until > NOW() THEN 1 \
         ELSE 0 END DESC"
    ));
    assert!(seek.contains(&format!(
        "ELSE priority END DESC, {} ASC LIMIT 1",
        squash(super::super::CLAIM_ORDER_DUE_SQL)
    )));
    let batch = batch_claim_sql(window, 2);
    assert!(batch.contains(
        "CASE WHEN sticky_worker_id = $1 AND sticky_until > NOW() THEN 1 ELSE 0 END \
         AS claim_rank, priority AS claim_priority"
    ));
    assert!(batch.contains(&format!(
        "{} AS claim_due",
        squash(super::super::CLAIM_ORDER_DUE_SQL)
    )));
}

/// The squashed text of CTE `name`.
fn cte_text(ctes: &[Cte<'_>], name: &str) -> String {
    ctes.iter()
        .find(|c| c.name == name)
        .map_or_else(|| panic!("CTE {name}"), |c| squash(c.text))
}

/// The top-level `AND` terms of the `WHERE` clause of a candidate
/// scan, up to its `ORDER BY`.
fn where_terms(cte_text: &str) -> Vec<String> {
    let bytes = cte_text.as_bytes();
    let mut depth = 0_usize;
    let mut in_literal = false;
    let mut start = None;
    let mut terms = Vec::new();
    for (i, &byte) in bytes.iter().enumerate() {
        match byte {
            b'\'' => in_literal = !in_literal,
            b'(' if !in_literal => depth += 1,
            b')' if !in_literal => depth -= 1,
            _ => {}
        }
        if in_literal || depth != 1 {
            continue;
        }
        let rest = &cte_text[i..];
        match start {
            None if rest.starts_with(" WHERE ") => start = Some(i + " WHERE ".len()),
            Some(from) if rest.starts_with(" AND ") => {
                terms.push(cte_text[from..i].to_owned());
                start = Some(i + " AND ".len());
            }
            Some(from) if rest.starts_with(" ORDER BY ") => {
                terms.push(cte_text[from..i].to_owned());
                return terms;
            }
            _ => {}
        }
    }
    panic!("the scan has no WHERE clause with an ORDER BY: {cte_text}");
}

#[test]
fn where_terms_splits_the_top_level_only() {
    let scan = "c AS ( SELECT 1 FROM t WHERE a = ' AND ' AND ( b OR ( c AND d ) ) \
                AND e = ANY(ARRAY( SELECT 1 WHERE f AND g )) ORDER BY a LIMIT 1 )";
    assert_eq!(
        where_terms(scan),
        [
            "a = ' AND '",
            "( b OR ( c AND d ) )",
            "e = ANY(ARRAY( SELECT 1 WHERE f AND g ))"
        ]
    );
}

const LEAN_FLAG_CTE: &str = "claim_lean_fallback AS MATERIALIZED ( SELECT NOT EXISTS \
     (SELECT 1 FROM seek_candidate) AND (EXISTS (SELECT 1 FROM seek_heads) \
     OR ($4::BIGINT IS NOT NULL AND $4::BIGINT > 0)) AS claim_fallback )";

const LEAN_PLAIN: &str = "(concurrency_key IS NULL AND required_build_id IS NULL \
     AND required_capabilities IS NULL AND rate_limit_key IS NULL)";

/// The start of each gate that the lean form replaces, and the row
/// test that replaces it.
const LEAN_GATE_TESTS: [(&str, &str); 4] = [
    ("( concurrency_key IS NULL OR ", "concurrency_key IS NULL"),
    (
        "( required_build_id IS NULL OR ",
        "required_build_id IS NULL",
    ),
    (
        "( required_capabilities IS NULL OR ",
        "required_capabilities IS NULL",
    ),
    ("( rate_limit_key IS NULL OR ", "rate_limit_key IS NULL"),
];

/// The read of the paused queue array in a lean scan.
const PAUSED_QUEUES_READ: &str = "(SELECT names FROM paused_queues)::text[]";

/// The read of the paused activity array in a lean scan.
const PAUSED_ACTIVITIES_READ: &str = "(SELECT names FROM paused_activities)::text[]";

/// The pause CTEs of each lean text.
const LEAN_PAUSE_CTES: [(&str, &str); 2] = [
    (
        "paused_queues",
        "paused_queues AS MATERIALIZED ( SELECT ARRAY( SELECT queue_name \
         FROM harvest_queue_pauses WHERE queue_name = ANY($2) ) AS names )",
    ),
    (
        "paused_activities",
        "paused_activities AS MATERIALIZED ( SELECT ARRAY( SELECT activity_name \
         FROM ( SELECT activity_name FROM harvest_activity_pauses UNION ALL \
         SELECT substr(marked, 2) FROM unnest($6::text[]) AS marked \
         WHERE left(marked, 1) = chr(1) ) AS held(activity_name) ) AS names )",
    ),
];

/// The head test of the window text for a name that `$6` marks.
const WINDOW_HEAD_MARKED_TEST: &str = " WHEN task_type = 'activity' AND activity_name \
     = ANY(ARRAY( SELECT substr(marked, 2) FROM unnest($6::text[]) AS marked \
     WHERE left(marked, 1) = chr(1) )) THEN FALSE";

/// The start of the candidate gate of the window text for a name
/// that `$6` marks.
const WINDOW_MARKED_GATE_START: &str = "( task_type != 'activity' \
     OR activity_name IS NULL OR NOT (activity_name = ANY(ARRAY( SELECT substr(marked, 2)";

/// The text in front of each read of the held activity names in a
/// lean head, and in the lean candidate scan.
const HELD_ACTIVITY_GUARDS: [(&str, usize, &str); 2] = [
    (
        "seek_heads",
        2,
        "WHEN task_type = 'activity' AND activity_name = ANY(",
    ),
    (
        "seek_candidate",
        1,
        "( task_type != 'activity' OR activity_name IS NULL OR NOT (activity_name = ANY(",
    ),
];

/// The activity tests of a lean head. A `CASE` holds each of them,
/// so the planner gives the head its fixed default estimate.
const LEAN_HEAD_CASE: &str = "AND CASE WHEN task_type = 'activity' AND activity_name \
     = ANY((SELECT names FROM paused_activities)::text[]) THEN FALSE \
     WHEN task_type = 'activity' AND required_capabilities IS NULL \
     AND activity_name = ANY($6) THEN FALSE \
     ELSE TRUE END";

/// A scan of the window text, as the lean form reads the pauses. It
/// has no pause join, and it reads each array through its scalar
/// subquery. A head has no test of its own for a marked name.
fn with_lean_pause_reads(scan: &str) -> String {
    scan.replace("CROSS JOIN paused_queues CROSS JOIN paused_activities ", "")
        .replace(
            "FROM paused_queues CROSS JOIN paused_activities CROSS JOIN LATERAL ( ",
            "FROM ( ",
        )
        .replace("paused_queues.names", PAUSED_QUEUES_READ)
        .replace("paused_activities.names", PAUSED_ACTIVITIES_READ)
        .replace(WINDOW_HEAD_MARKED_TEST, "")
}

#[test]
#[allow(clippy::too_many_lines)]
fn lean_claim_sql_holds_for_every_variant() {
    use crate::queue::{TaskType, lean_claim_query_for, window_claim_query_for};
    for kind in [None, Some(TaskType::Workflow), Some(TaskType::Activity)] {
        for fenced in [false, true] {
            for owned in [false, true] {
                let case = format!("kind {kind:?}, fenced {fenced}, owned {owned}");
                let window = window_claim_query_for(kind, fenced, owned);
                let lean = lean_claim_query_for(kind, fenced, owned);
                let (window_ctes, window_tail) = split_ctes(window);
                let (ctes, tail) = split_ctes(lean);
                let text = |name: &str| cte_text(&ctes, name);
                let window_text = |name: &str| cte_text(&window_ctes, name);

                for dropped in LEAN_DROPPED_CTES {
                    assert!(names(window, dropped), "{case}: the window has {dropped}");
                    assert!(
                        !names(lean, dropped),
                        "{case}: the lean form keeps {dropped}"
                    );
                }
                let mut want: Vec<&str> = window_ctes
                    .iter()
                    .map(|c| c.name)
                    .filter(|name| !LEAN_DROPPED_CTES.contains(name))
                    .collect();
                want.push("claim_lean_fallback");
                let found: Vec<&str> = ctes.iter().map(|c| c.name).collect();
                assert_eq!(found, want, "{case}: the CTE list");
                let changed = [
                    "paused_queues",
                    "paused_activities",
                    "seek_heads",
                    "seek_candidate",
                    "fresh_now",
                    "claimed",
                ];
                for cte in &window_ctes {
                    if want.contains(&cte.name) && !changed.contains(&cte.name) {
                        assert_eq!(text(cte.name), squash(cte.text), "{case}: {}", cte.name);
                    }
                }

                let heads = text("seek_heads");
                let head_row = format!(
                    "task_type AS seek_task_type, {LEAN_PLAIN} AS seek_plain \
                     FROM harvest_task_queue"
                );
                assert_eq!(heads.matches(&head_row).count(), 2, "{case}: both heads");
                assert_eq!(
                    heads
                        .matches("h.seek_task_type, h.seek_plain, h.head_queue")
                        .count(),
                    1,
                    "{case}: the outer list"
                );
                assert_eq!(
                    heads
                        .replace(&format!(", {LEAN_PLAIN} AS seek_plain"), "")
                        .replace("h.seek_plain, ", ""),
                    with_lean_pause_reads(&window_text("seek_heads")),
                    "{case}: the heads change in the plain flag and the pause reads only"
                );
                for (name, pauses) in LEAN_PAUSE_CTES {
                    assert_eq!(text(name), pauses, "{case}: {name}");
                }

                let seek = text("seek_candidate");
                let window_seek = window_text("seek_candidate");
                let from = |scan: &str| {
                    scan.split_once(" WHERE ")
                        .map(|(from, _)| from.to_owned())
                        .unwrap_or_default()
                };
                assert_eq!(
                    from(&seek),
                    from(&with_lean_pause_reads(
                        &window_seek.replace("CROSS JOIN worker_info ", "")
                    )),
                    "{case}: the row source"
                );
                let mut replaced = 0;
                let window_terms = where_terms(&window_seek);
                // The paused activity array holds each marked name,
                // so the lean scan has no gate of its own for them.
                let mut want_terms: Vec<String> = window_terms
                    .iter()
                    .filter(|term| !term.starts_with(WINDOW_MARKED_GATE_START))
                    .map(|term| {
                        LEAN_GATE_TESTS
                            .iter()
                            .find(|(gate, _)| term.starts_with(gate))
                            .map_or_else(
                                || with_lean_pause_reads(term),
                                |(_, test)| {
                                    replaced += 1;
                                    (*test).to_owned()
                                },
                            )
                    })
                    .collect();
                assert_eq!(replaced, 4, "{case}: four gates become row tests");
                assert_eq!(
                    want_terms.len() + 1,
                    window_terms.len(),
                    "{case}: one gate reads the marked names"
                );
                want_terms.push(
                    "NOT EXISTS (SELECT 1 FROM seek_heads np WHERE NOT np.seek_plain)".to_owned(),
                );
                assert_eq!(where_terms(&seek), want_terms, "{case}: the gates");
                let sort = |scan: &str| {
                    scan.rsplit_once(" ORDER BY ")
                        .map(|(_, sort)| sort.to_owned())
                        .unwrap_or_default()
                };
                assert_eq!(sort(&seek), sort(&window_seek), "{case}: the sort");
                assert!(
                    seek.ends_with("LIMIT 1 FOR UPDATE SKIP LOCKED )"),
                    "{case}: the lock"
                );

                assert_eq!(
                    seek.matches("CROSS JOIN fence ").count(),
                    usize::from(fenced),
                    "{case}: the candidate scan joins the fence"
                );
                assert_eq!(
                    lean.matches("CROSS JOIN fence ").count(),
                    usize::from(fenced),
                    "{case}: no other scan joins the fence"
                );
                assert_eq!(names(lean, "fence"), fenced, "{case}: the fence CTE");
                if owned {
                    let (holder, partitions) = if fenced { ("$9", "$10") } else { ("$7", "$8") };
                    assert!(
                        lean.starts_with("WITH owner_gate AS MATERIALIZED"),
                        "{case}: the owner gate CTE"
                    );
                    assert_eq!(
                        seek.matches(&format!(
                            "AND ( task_type <> 'workflow' OR ( (SELECT owner_on FROM \
                             owner_gate) AND ( decision_partition IS NULL OR \
                             get_bit({partitions}::bytea, decision_partition) = 1 ) ) )"
                        ))
                        .count(),
                        1,
                        "{case}: the owned gate"
                    );
                    assert_eq!(
                        seek.matches(&format!(
                            "AND ( task_type <> 'workflow' OR decision_partition IS NULL \
                             OR EXISTS ( SELECT 1 FROM harvest_decision_owner o WHERE \
                             o.partition = harvest_task_queue.decision_partition AND \
                             o.holder = {holder}::text ) )"
                        ))
                        .count(),
                        1,
                        "{case}: the holder check"
                    );
                } else {
                    assert!(!names(lean, "owner_gate"), "{case}: no owner gate");
                    assert!(!lean.contains("harvest_decision_owner"), "{case}");
                }
                if let Some(kind) = kind {
                    let row = format!("AND harvest_task_queue.task_type = '{}' ", kind.as_str());
                    let head = format!("AND k.head_kind = '{}' ", kind.as_str());
                    let (lean, window) = (squash(lean), squash(window));
                    assert_eq!(seek.matches(&row).count(), 1, "{case}: the kind test");
                    assert_eq!(
                        lean.matches(&row).count() + window_text("seek_held").matches(&row).count(),
                        window.matches(&row).count(),
                        "{case}: each kept scan keeps its kind test"
                    );
                    assert_eq!(lean.matches(&head).count(), 1, "{case}: the kind heads");
                    assert_eq!(window.matches(&head).count(), 1, "{case}");
                }

                assert_eq!(
                    text("fresh_now"),
                    "fresh_now AS MATERIALIZED ( SELECT clock_timestamp() AS ts \
                     FROM (SELECT 1 AS one) base LEFT JOIN ( SELECT 1 AS x \
                     FROM candidate c ) locked ON TRUE )",
                    "{case}: the clock read follows the candidate lock"
                );
                let claimed = text("claimed");
                let window_claimed = window_text("claimed");
                let split = |update: &str| {
                    update
                        .split_once(" FROM candidate WHERE ")
                        .map(|(set, tests)| (set.to_owned(), tests.to_owned()))
                        .unwrap_or_default()
                };
                assert_eq!(split(&claimed).0, split(&window_claimed).0, "{case}");
                assert_eq!(
                    split(&claimed).1,
                    "harvest_task_queue.id = candidate.id \
                     AND NOT (SELECT expired FROM run_expired_now) \
                     RETURNING harvest_task_queue.* )",
                    "{case}: the claim keeps the id match and the expiry test"
                );
                assert_eq!(text("claim_lean_fallback"), LEAN_FLAG_CTE, "{case}");
                assert_eq!(
                    tail,
                    window_tail.replace("claim_window_fallback", "claim_lean_fallback"),
                    "{case}: the same result columns and the same flag column"
                );
                assert!(
                    tail.ends_with(&format!(
                        "fb.{WINDOW_FALLBACK_COLUMN} FROM claim_lean_fallback fb \
                         LEFT JOIN claimed ON TRUE"
                    )),
                    "{case}: the lean form returns its flag"
                );

                let mut want_binds = binds(window);
                want_binds.retain(|bind| ![3, 5].contains(bind));
                assert_eq!(
                    binds(lean),
                    want_binds,
                    "{case}: the lean form reads no build bind and no breaker bind"
                );
                assert!(!lean.contains("--") && !lean.contains("/*"), "{case}");
                assert!(
                    lean.len() * 3 < window.len() * 2,
                    "{case}: {} of {}",
                    lean.len(),
                    window.len()
                );
            }
        }
    }
}

/// Each of the twelve lean texts, with its case name.
fn each_lean_text() -> Vec<(String, &'static str)> {
    use crate::queue::{TaskType, lean_claim_query_for};
    let mut texts = Vec::with_capacity(12);
    for kind in [None, Some(TaskType::Workflow), Some(TaskType::Activity)] {
        for fenced in [false, true] {
            for owned in [false, true] {
                texts.push((
                    format!("kind {kind:?}, fenced {fenced}, owned {owned}"),
                    lean_claim_query_for(kind, fenced, owned),
                ));
            }
        }
    }
    texts
}

#[test]
fn the_lean_form_joins_no_pause_array() {
    for (case, lean) in each_lean_text() {
        let (ctes, _) = split_ctes(lean);
        for join in [
            "CROSS JOIN paused_queues",
            "CROSS JOIN paused_activities",
            "FROM paused_queues CROSS",
            "FROM paused_activities CROSS",
            "paused_queues.names",
            "paused_activities.names",
        ] {
            assert!(!lean.contains(join), "{case}: the lean form holds {join}");
        }
        // The queue heads keep their lateral scan. The pin head
        // reads no row of another relation, so it has none.
        let heads = cte_text(&ctes, "seek_heads");
        assert_eq!(heads.matches("CROSS JOIN LATERAL").count(), 1, "{case}");
        assert_eq!(
            heads
                .matches("SELECT p.*, TRUE, NULL, NULL, NULL FROM ( SELECT * FROM ( SELECT id")
                .count(),
            1,
            "{case}: the pin head"
        );
        for (cte, reads) in [("seek_heads", 2), ("seek_candidate", 1)] {
            let scan = cte_text(&ctes, cte);
            for read in [PAUSED_QUEUES_READ, PAUSED_ACTIVITIES_READ] {
                assert_eq!(scan.matches(read).count(), reads, "{case}: {cte}, {read}");
            }
        }
        // No other text names a pause CTE.
        for (name, read) in [
            ("paused_queues", PAUSED_QUEUES_READ),
            ("paused_activities", PAUSED_ACTIVITIES_READ),
        ] {
            let lean = squash(lean);
            assert_eq!(
                lean.matches(name).count(),
                lean.matches(read).count() + 1,
                "{case}: each reader of {name} is a scalar subquery"
            );
        }
    }
}

#[test]
fn the_lean_form_builds_each_pause_array_with_no_aggregate() {
    for (case, lean) in each_lean_text() {
        let (ctes, _) = split_ctes(lean);
        assert!(!lean.contains("array_agg"), "{case}: an aggregate");
        for (name, pauses) in LEAN_PAUSE_CTES {
            assert_eq!(cte_text(&ctes, name), pauses, "{case}: {name}");
        }
    }
}

#[test]
fn the_lean_form_reads_the_held_activity_names_under_the_activity_guard() {
    for (case, lean) in each_lean_text() {
        let (ctes, _) = split_ctes(lean);
        let lean = squash(lean);
        // One subquery unpacks the marked names of `$6`, in the
        // paused activity array.
        assert_eq!(lean.matches("unnest($6").count(), 1, "{case}");
        assert!(
            cte_text(&ctes, "paused_activities").contains("unnest($6"),
            "{case}: the paused activity array holds the marked names"
        );
        // A name in that array is paused or saturated. Both hold an
        // activity row only, so each reader tests the task type.
        let mut reads = 0;
        for (cte, count, guard) in HELD_ACTIVITY_GUARDS {
            let scan = cte_text(&ctes, cte);
            let guarded = format!("{guard}{PAUSED_ACTIVITIES_READ}");
            assert_eq!(scan.matches(&guarded).count(), count, "{case}: {cte}");
            assert_eq!(
                scan.matches(PAUSED_ACTIVITIES_READ).count(),
                count,
                "{case}: {cte} reads the array with no activity guard"
            );
            reads += count;
        }
        assert_eq!(
            lean.matches(PAUSED_ACTIVITIES_READ).count(),
            reads,
            "{case}: another CTE reads the array"
        );
    }
}

#[test]
fn each_activity_test_of_a_lean_head_stays_in_its_case() {
    for (case, lean) in each_lean_text() {
        let (ctes, _) = split_ctes(lean);
        let heads = cte_text(&ctes, "seek_heads");
        assert_eq!(
            heads.matches(LEAN_HEAD_CASE).count(),
            2,
            "{case}: the queue heads and the pin head hold the same CASE"
        );
        assert_eq!(
            heads.matches(" CASE WHEN task_type = 'activity'").count(),
            2
        );
        // Outside the two CASE texts, no head test reads an activity
        // name. A bare test would get its own estimate.
        let rest = heads.replace(LEAN_HEAD_CASE, "");
        assert!(
            !rest.contains("activity_name") && !rest.contains("paused_activities"),
            "{case}: an activity test outside the CASE"
        );
    }
}

/// Each subset of `LEAN_PLAN_REWRITES` derives a lean text, so each
/// rewrite stands alone. The CTE list, the result columns and the
/// binds do not depend on the subset.
#[test]
fn each_set_of_plan_rewrites_gives_a_lean_text() {
    use crate::queue::{TaskType, lean_claim_query_for, window_claim_query_for};
    let pause_readers = [
        "paused_queues",
        "paused_activities",
        "seek_heads",
        "seek_candidate",
    ];
    for kind in [None, Some(TaskType::Workflow), Some(TaskType::Activity)] {
        for fenced in [false, true] {
            for owned in [false, true] {
                let window = window_claim_query_for(kind, fenced, owned);
                let all = lean_claim_query_for(kind, fenced, owned);
                let (all_ctes, all_tail) = split_ctes(all);
                for mask in 0..(1_usize << LEAN_PLAN_REWRITES.len()) {
                    let used = |entry: usize| mask & (1 << entry) != 0;
                    let set: Vec<LeanRewrite> = LEAN_PLAN_REWRITES
                        .iter()
                        .enumerate()
                        .filter(|(entry, _)| used(*entry))
                        .map(|(_, rewrite)| *rewrite)
                        .collect();
                    let lean = lean_claim_sql_with(window, &set);
                    let case = format!(
                        "kind {kind:?}, fenced {fenced}, owned {owned}, rewrites {mask:03b}"
                    );
                    let (ctes, tail) = split_ctes(&lean);
                    assert_eq!(tail, all_tail, "{case}");
                    assert_eq!(binds(&lean), binds(all), "{case}");
                    assert_eq!(ctes.len(), all_ctes.len(), "{case}");
                    for (cte, with_all) in ctes.iter().zip(&all_ctes) {
                        assert_eq!(cte.name, with_all.name, "{case}");
                        if !pause_readers.contains(&cte.name) {
                            assert_eq!(squash(cte.text), squash(with_all.text), "{case}");
                        }
                    }
                    assert_eq!(
                        lean.contains("CROSS JOIN paused_queues"),
                        !used(0),
                        "{case}: the scalar reads"
                    );
                    assert_eq!(lean.contains("array_agg"), !used(1), "{case}: the arrays");
                    assert_eq!(
                        lean.matches("unnest($6").count(),
                        if used(2) { 1 } else { 3 },
                        "{case}: the held names"
                    );
                    assert_eq!(set.len() == LEAN_PLAN_REWRITES.len(), lean == all, "{case}");
                }
            }
        }
    }
}

#[test]
#[should_panic(expected = "the lean claim needs the pause joins of the queue heads 1 time(s)")]
fn a_window_text_with_another_pause_join_panics() {
    let window = squash(crate::queue::window_claim_query_for(None, false, false));
    let _ = lean_claim_sql(&window.replace(
        "AS q CROSS JOIN paused_queues CROSS JOIN paused_activities ",
        "AS q CROSS JOIN paused_activities CROSS JOIN paused_queues ",
    ));
}

#[test]
#[should_panic(
    expected = "the lean claim reads paused_activities through a scalar subquery only: \
                seek_bounds"
)]
fn a_window_text_with_another_reader_of_a_pause_array_panics() {
    let window = squash(crate::queue::window_claim_query_for(None, false, false));
    let _ = lean_claim_sql(&window.replace(
        "FROM seek_heads WHERE seek_rn = 32",
        "FROM seek_heads CROSS JOIN paused_activities WHERE seek_rn = 32",
    ));
}

#[test]
#[should_panic(expected = "the lean claim needs the aggregate of a pause array 1 time(s)")]
fn a_window_text_with_another_pause_aggregate_panics() {
    let window = squash(crate::queue::window_claim_query_for(None, false, false));
    let _ = lean_claim_sql(&window.replace(
        "COALESCE(array_agg(queue_name), ARRAY[]::text[])",
        "COALESCE(array_agg(DISTINCT queue_name), ARRAY[]::text[])",
    ));
}

#[test]
#[should_panic(expected = "the lean claim reads the held activity names under the activity guard")]
fn a_reader_of_the_held_names_with_no_activity_guard_panics() {
    let window = squash(crate::queue::window_claim_query_for(None, false, false));
    let _ = lean_claim_sql(&window.replace(
        "( task_type != 'activity' OR activity_name IS NULL \
         OR NOT (activity_name = ANY(paused_activities.names)) )",
        "( activity_name IS NULL OR NOT (activity_name = ANY(paused_activities.names)) )",
    ));
}

/// What the lean form does with one gate of the window
/// `seek_candidate`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeanGateUse {
    /// The lean scan holds the gate. It can read a pause array in
    /// another way.
    Kept,
    /// The lean scan holds the NULL test of the column of the gate.
    PlainTest,
    /// The lean scan has no such gate. The paused activity array
    /// holds the names, so the paused activity gate does its work.
    HeldNames,
}

/// Each `WHERE` term of the window `seek_candidate`, by its start,
/// with the use of the lean form.
///
/// A new gate of `claim_candidate_gates_sql!` fails this test. Then
/// decide: the lean form keeps the gate, or the plain test covers its
/// column. Add the gate here with that decision.
const WINDOW_CANDIDATE_TERMS: [(&str, LeanGateUse); 16] = [
    (
        "harvest_task_queue.state = (SELECT 'PENDING'::text)",
        LeanGateUse::Kept,
    ),
    ("scheduled_at <= NOW()", LeanGateUse::Kept),
    (
        "NOT (harvest_task_queue.queue_name = ANY(paused_queues.names))",
        LeanGateUse::Kept,
    ),
    // This start holds no parenthesis. The walk of `row_guard` reads
    // a line that names the table up to its closing parenthesis.
    ("harvest_task_queue.ctid = ANY", LeanGateUse::Kept),
    ("( schedule_to_close_at IS NULL OR ", LeanGateUse::Kept),
    ("( sticky_worker_id IS NULL OR ", LeanGateUse::Kept),
    ("( session_id IS NULL OR ", LeanGateUse::Kept),
    (
        "( task_type != 'activity' OR activity_name IS NULL \
         OR required_capabilities IS NOT NULL OR NOT (activity_name = ANY($6)) )",
        LeanGateUse::Kept,
    ),
    (WINDOW_MARKED_GATE_START, LeanGateUse::HeldNames),
    (
        "( task_type != 'activity' OR activity_name IS NULL \
         OR NOT (activity_name = ANY(paused_activities.names)) )",
        LeanGateUse::Kept,
    ),
    ("( concurrency_key IS NULL OR ", LeanGateUse::PlainTest),
    ("( required_build_id IS NULL OR ", LeanGateUse::PlainTest),
    (
        "( task_type <> 'workflow' OR workflow_exec_id IS NULL OR ",
        LeanGateUse::Kept,
    ),
    (
        "( workflow_exec_id IS NULL OR NOT EXISTS ( SELECT 1 FROM expired_runs",
        LeanGateUse::Kept,
    ),
    (
        "( required_capabilities IS NULL OR ",
        LeanGateUse::PlainTest,
    ),
    ("( rate_limit_key IS NULL OR ", LeanGateUse::PlainTest),
];

#[test]
fn the_lean_form_decides_each_gate_of_the_window_candidate() {
    let window = crate::queue::window_claim_query_for(None, false, false);
    let (ctes, _) = split_ctes(window);
    let terms = where_terms(&cte_text(&ctes, "seek_candidate"));
    assert_eq!(
        terms.len(),
        WINDOW_CANDIDATE_TERMS.len(),
        "seek_candidate has a new gate, or lost one. Decide whether the lean form \
         keeps it or the plain test covers it: {terms:#?}"
    );
    for (term, (start, _)) in terms.iter().zip(WINDOW_CANDIDATE_TERMS) {
        assert!(term.starts_with(start), "{term} is not the gate {start}");
    }
    let with_use = |wanted: LeanGateUse| -> Vec<&str> {
        WINDOW_CANDIDATE_TERMS
            .iter()
            .filter(|(_, lean)| *lean == wanted)
            .map(|(start, _)| *start)
            .collect()
    };
    let dropped = with_use(LeanGateUse::PlainTest);
    let replaced: Vec<&str> = LEAN_GATE_TESTS.iter().map(|(gate, _)| *gate).collect();
    assert_eq!(dropped, replaced);
    // Each dropped gate passes a row whose column is NULL, and each
    // plain column has its gate.
    let columns: Vec<String> = dropped
        .iter()
        .map(|gate| gate.replace("( ", "").replace(" IS NULL OR ", ""))
        .collect();
    let plain: Vec<&str> = LEAN_GATES.iter().map(|gate| gate.column).collect();
    assert_eq!(columns, plain);
    assert_eq!(lean_plain_sql(), LEAN_PLAIN);
    assert_eq!(with_use(LeanGateUse::HeldNames), [WINDOW_MARKED_GATE_START]);
    // The lean scan holds each kept gate, each plain test and the
    // one-time gate of the plain window.
    let lean = crate::queue::lean_claim_query_for(None, false, false);
    let (lean_ctes, _) = split_ctes(lean);
    assert_eq!(
        where_terms(&cte_text(&lean_ctes, "seek_candidate")).len(),
        with_use(LeanGateUse::Kept).len() + dropped.len() + 1
    );
}

#[test]
#[should_panic(expected = "the lean claim needs the concurrency gate 1 time(s)")]
fn a_window_text_with_another_gate_text_panics() {
    let window = crate::queue::window_claim_query_for(None, false, false);
    let _ = lean_claim_sql(&window.replace(
        "OR concurrency_cap IS NULL",
        "OR concurrency_cap IS NOT DISTINCT FROM NULL",
    ));
}

#[test]
#[should_panic(expected = "the lean claim keeps the fence join 1 time(s)")]
fn a_window_text_that_lost_its_fence_join_panics() {
    let window = crate::queue::window_claim_query_for(None, true, false);
    let _ = lean_claim_sql(&window.replace(
        "CROSS JOIN worker_info CROSS JOIN fence ",
        "CROSS JOIN worker_info ",
    ));
}

#[test]
#[should_panic(expected = "the lean claim keeps the holder check 1 time(s)")]
fn a_window_text_that_lost_its_holder_check_panics() {
    let window = crate::queue::window_claim_query_for(None, false, true);
    let _ = lean_claim_sql(&window.replace(
        "FROM harvest_decision_owner o ",
        "FROM harvest_decision_owner own ",
    ));
}

#[test]
#[should_panic(expected = "the lean claim keeps the owned gate 1 time(s)")]
fn a_window_text_that_lost_its_owned_gate_panics() {
    let window = crate::queue::window_claim_query_for(None, false, true);
    let _ = lean_claim_sql(&window.replace(
        "(SELECT owner_on FROM owner_gate)",
        "(SELECT owner_on FROM owner_gate LIMIT 1)",
    ));
}

/// The three claim kinds of a claim loop.
const KINDS: [Option<crate::queue::TaskType>; 3] = [
    None,
    Some(crate::queue::TaskType::Workflow),
    Some(crate::queue::TaskType::Activity),
];

#[test]
fn a_new_claim_loop_sends_the_lean_form_first() {
    let skip = LeanSkip::new();
    assert_eq!(skip, LeanSkip::default());
    assert!(lean_first(skip));
    let skips = LeanSkips::new();
    assert_eq!(skips, LeanSkips::default());
    for kind in KINDS {
        assert!(skips.sends_lean(kind));
        assert_eq!(skips.of(kind), skip);
    }
}

#[test]
fn a_lean_fallback_skips_the_lean_form_for_a_longer_run_each_time() {
    let mut skip = LeanSkip::new();
    let mut spans = Vec::new();
    for _ in 0..18 {
        assert!(lean_first(skip));
        skip = lean_skip_after(skip, Some(WindowStep::Fallback));
        let mut skipped = 0_u32;
        while !lean_first(skip) {
            skip = lean_skip_after(skip, None);
            skipped += 1;
        }
        spans.push(skipped);
    }
    let want: Vec<u32> = (1..=18).map(|n| (n * LEAN_SKIP_STEP).min(64)).collect();
    assert_eq!(spans, want);
    assert_eq!(spans.first(), Some(&LEAN_SKIP_STEP));
    assert_eq!(spans.iter().max(), Some(&LEAN_SKIP_CAP));
}

#[test]
fn a_lean_claim_shortens_the_skip_and_an_empty_poll_keeps_it() {
    let mut skip = LeanSkip::new();
    for _ in 0..3 {
        skip = lean_skip_after(skip, Some(WindowStep::Fallback));
        while !lean_first(skip) {
            skip = lean_skip_after(skip, None);
        }
    }
    assert_eq!(skip, LeanSkip { left: 0, span: 12 });
    assert_eq!(lean_skip_after(skip, Some(WindowStep::Empty)), skip);
    let next = lean_skip_after(skip, Some(WindowStep::Fallback));
    assert_eq!(next, LeanSkip { left: 16, span: 16 });
    // One lean claim takes one claim off the next skip, and no more.
    let claimed = lean_skip_after(skip, Some(WindowStep::Claimed));
    assert_eq!(claimed, LeanSkip { left: 0, span: 11 });
    assert!(lean_first(claimed));
    let again = lean_skip_after(claimed, Some(WindowStep::Fallback));
    assert_eq!(again, LeanSkip { left: 15, span: 15 });
    // Twelve lean claims in a row clear the span. It stops at zero.
    let mut cleared = skip;
    for _ in 0..12 {
        cleared = lean_skip_after(cleared, Some(WindowStep::Claimed));
    }
    assert_eq!(cleared, LeanSkip::new());
    assert_eq!(
        lean_skip_after(cleared, Some(WindowStep::Claimed)),
        LeanSkip::new()
    );
}

#[test]
fn a_claim_with_no_lean_form_leaves_a_clear_skip_alone() {
    let skip = LeanSkip::new();
    assert_eq!(lean_skip_after(skip, None), skip);
}

#[test]
fn a_claim_with_no_loop_state_sends_the_window_form_first() {
    assert!(!sends_lean_first(true, None));
    assert!(!sends_lean_first(false, None));
}

#[test]
fn an_ageing_or_fair_claim_never_sends_the_lean_form() {
    assert!(!sends_lean_first(false, Some(LeanSkip::new())));
}

#[test]
fn a_windowed_claim_follows_the_skip_of_its_loop() {
    let skip = LeanSkip::new();
    assert!(sends_lean_first(true, Some(skip)));
    let mut skipping = lean_skip_after(skip, Some(WindowStep::Fallback));
    for _ in 0..LEAN_SKIP_STEP {
        assert!(!sends_lean_first(true, Some(skipping)));
        skipping = lean_skip_after(skipping, None);
    }
    assert!(sends_lean_first(true, Some(skipping)));
}

#[test]
fn each_claim_kind_of_a_loop_keeps_its_own_skip() {
    use crate::queue::TaskType;
    // The lean form of a claim of any kind falls back each time. The
    // lean form of a workflow claim takes a row each time.
    let mut skips = LeanSkips::new();
    let mut any_lean = Vec::new();
    for n in 1..=600_u32 {
        let (kind, answer) = if n % 2 == 1 {
            (None, WindowStep::Fallback)
        } else {
            (Some(TaskType::Workflow), WindowStep::Claimed)
        };
        let lean = sends_lean_first(true, Some(skips.of(kind))).then_some(answer);
        if kind.is_some() {
            assert!(lean.is_some(), "workflow claim {n} sends the lean form");
        } else if lean.is_some() {
            any_lean.push(n.div_ceil(2));
        }
        skips.record(kind, lean);
    }
    assert_eq!(
        any_lean,
        [1, 6, 15, 28, 45, 66, 91, 120, 153, 190, 231, 276],
        "a lean workflow claim leaves the skip of the other kind alone"
    );
    assert!(skips.sends_lean(Some(TaskType::Workflow)));
    assert!(skips.sends_lean(Some(TaskType::Activity)));
}

#[test]
fn a_fallback_of_one_kind_changes_the_skip_of_that_kind_only() {
    for kind in KINDS {
        let skips = LeanSkips::new().after_fallback(kind);
        for other in KINDS {
            assert_eq!(skips.sends_lean(other), other != kind, "{kind:?} {other:?}");
        }
    }
}

/// The claims of one loop that send the lean form, when the lean
/// form answers claim `n` with `answer(n)`.
fn lean_claims(claims: u32, answer: impl Fn(u32) -> WindowStep) -> Vec<u32> {
    let mut skip = LeanSkip::new();
    let mut sent = Vec::new();
    for n in 1..=claims {
        let lean = sends_lean_first(true, Some(skip)).then(|| answer(n));
        if lean.is_some() {
            sent.push(n);
        }
        skip = lean_skip_after(skip, lean);
    }
    sent
}

#[test]
fn a_loop_that_always_falls_back_sends_the_lean_form_at_a_bounded_rate() {
    let sent = lean_claims(626, |_| WindowStep::Fallback);
    assert_eq!(
        sent,
        [
            1, 6, 15, 28, 45, 66, 91, 120, 153, 190, 231, 276, 325, 378, 435, 496, 561, 626
        ]
    );
    assert!(sent.windows(2).all(|w| w[1] - w[0] <= LEAN_SKIP_CAP + 1));
}

#[test]
fn a_lean_claim_at_the_cap_takes_one_claim_off_the_skip() {
    // Claim 561 is the first lean attempt after a skip of 64 claims.
    let sent = lean_claims(627, |n| {
        if n == 561 {
            WindowStep::Claimed
        } else {
            WindowStep::Fallback
        }
    });
    assert_eq!(sent[16..], [561, 562, 627]);
}

#[test]
fn a_lean_fallback_is_one_claim_in_five_at_most() {
    // Each sequence of lean answers of up to 12 claims. Claim `n`
    // reads digit `n` of `code` when it sends the lean form.
    let answers = [WindowStep::Claimed, WindowStep::Empty, WindowStep::Fallback];
    for claims in 1..=12_u32 {
        for code in 0..3_usize.pow(claims) {
            let answer = |n: u32| answers[code / 3_usize.pow(n - 1) % 3];
            let fallbacks = lean_fallbacks(claims, answer);
            assert!(
                5 * fallbacks <= usize::try_from(claims).expect("a small count") + 4,
                "{fallbacks} fallbacks in {claims} claims, code {code}"
            );
        }
    }
    // The worst steady loop: a fallback at each clear span, and a
    // lean claim on each other lean attempt. It pays one in nine.
    let mut skip = LeanSkip::new();
    let mut fallbacks = 0;
    for _ in 0..900 {
        let lean = lean_first(skip).then(|| {
            if skip.span == 0 {
                fallbacks += 1;
                WindowStep::Fallback
            } else {
                WindowStep::Claimed
            }
        });
        skip = lean_skip_after(skip, lean);
    }
    assert_eq!(fallbacks, 100);
}

#[test]
fn a_loop_that_never_falls_back_sends_the_lean_form_on_each_claim() {
    let sent = lean_claims(40, |n| {
        if n % 3 == 0 {
            WindowStep::Empty
        } else {
            WindowStep::Claimed
        }
    });
    assert_eq!(sent, (1..=40).collect::<Vec<_>>());
}

/// The lean statements of `claims` claims that set the flag.
fn lean_fallbacks(claims: u32, answer: impl Fn(u32) -> WindowStep) -> usize {
    lean_claims(claims, &answer)
        .into_iter()
        .filter(|n| answer(*n) == WindowStep::Fallback)
        .count()
}

#[test]
fn a_loop_of_plain_and_keyed_windows_in_turn_keeps_the_window_form_first() {
    // Each second window holds a keyed row.
    let turn = |n: u32| {
        if n % 2 == 1 {
            WindowStep::Fallback
        } else {
            WindowStep::Claimed
        }
    };
    let sent = lean_claims(600, turn);
    assert!(sent.len() <= 30, "{} lean statements", sent.len());
    // One window in three holds a keyed row.
    let third = |n: u32| {
        if n % 3 == 2 {
            WindowStep::Fallback
        } else {
            WindowStep::Claimed
        }
    };
    let sent = lean_claims(600, third);
    assert!(sent.len() <= 60, "{} lean statements", sent.len());
    assert!(lean_fallbacks(600, third) <= 30);
}

#[test]
fn a_loop_with_a_rare_fallback_keeps_the_lean_form_first() {
    let rare = |n: u32| {
        if n.is_multiple_of(20) {
            WindowStep::Fallback
        } else {
            WindowStep::Claimed
        }
    };
    let sent = lean_claims(600, rare);
    assert!(sent.len() >= 450, "{} lean statements", sent.len());
}

#[test]
fn the_skip_span_never_passes_its_cap() {
    assert_eq!(lean_skip_span(0), LEAN_SKIP_STEP);
    assert_eq!(
        lean_skip_span(LEAN_SKIP_CAP - LEAN_SKIP_STEP - 1),
        LEAN_SKIP_CAP - 1
    );
    assert_eq!(
        lean_skip_span(LEAN_SKIP_CAP - LEAN_SKIP_STEP),
        LEAN_SKIP_CAP
    );
    assert_eq!(lean_skip_span(LEAN_SKIP_CAP), LEAN_SKIP_CAP);
    assert_eq!(lean_skip_span(u32::MAX), LEAN_SKIP_CAP);
}

#[test]
#[should_panic(expected = "a batch claims two rows or more")]
fn a_batch_of_one_row_panics() {
    let _ = batch_claim_sql(crate::queue::window_claim_query_for(None, false, false), 1);
}

#[test]
#[should_panic(expected = "reads dropped CTE legacy_candidate")]
fn a_kept_cte_that_reads_a_dropped_one_panics() {
    let mut sql = String::from("WITH ");
    for name in WINDOW_DROPPED_CTES {
        sql.push_str(name);
        sql.push_str(" AS ( SELECT 1 ), ");
    }
    sql.push_str(
        "seek_bounds AS ( SELECT 1 ), seek_contended AS ( SELECT 1 ), \
         seek_candidate AS ( SELECT 1 FROM legacy_candidate ), \
         candidate AS ( SELECT * FROM seek_candidate UNION ALL SELECT * FROM \
         seek_deep_candidate UNION ALL SELECT * FROM legacy_candidate ), \
         claimed AS ( SELECT 1 ) SELECT claimed.id FROM claimed",
    );
    let _ = window_claim_sql(&sql);
}
