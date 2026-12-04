//! Postgres initializes every CTE subplan at executor startup, run or not,
//! and the deep and full-scan fallbacks almost never run. So a claim first
//! sends a window form without them, and sends the full statement only
//! when the window form sets `claim_fallback`.
//!
//! Both fallback gates start with `NOT EXISTS (SELECT 1 FROM seek_candidate)`,
//! so a window row is the row the full statement would take. The flag is
//! the rest of those gates, so a clear flag means the full statement takes
//! nothing either. A set flag means the window form locked and debited
//! nothing, so the full statement is just a fresh attempt.
//!
//! The lean form goes in front of the window form (issue #2680). It is a
//! smaller statement that is exact for a window of plain rows. When its
//! window holds a row and it locks none, it sets its flag. It then
//! claimed no row and changed no row, and the unchanged window form runs.
//! A window with a row that is not plain locks no row. After a peer
//! commit on a window row, the claim keeps its lock on the skipped row.
//! The window form does the same: see `claim_seek_rows_sql`.
//! See `lean_claim_sql` and [`LeanSkips`].
//! `LEAN_PLAN_REWRITES` then changes how the lean text reads the pauses.
//! `formal/verus/src/claim_window.rs` proves the model of both steps.

pub(super) const WINDOW_DROPPED_CTES: [&str; 9] = [
    "concurrency_pending_keys",
    "concurrency_running_counts",
    "seek_deep_rows",
    "seek_deep_window",
    "seek_deep_bounds",
    "seek_deep_pending_keys",
    "seek_deep_running_counts",
    "seek_deep_candidate",
    "legacy_candidate",
];

const FULL_CANDIDATE_BODY: &str = "SELECT * FROM seek_candidate \
     UNION ALL SELECT * FROM seek_deep_candidate \
     UNION ALL SELECT * FROM legacy_candidate";

const WINDOW_CANDIDATE_BODY: &str = "SELECT * FROM seek_candidate";

pub(super) const WINDOW_FALLBACK_COLUMN: &str = "claim_fallback";

const WINDOW_FALLBACK_SQL: &str = "NOT EXISTS (SELECT 1 FROM seek_candidate) \
     AND (EXISTS (SELECT 1 FROM seek_contended) \
          OR EXISTS (SELECT 1 FROM seek_bounds) \
          OR ($4::BIGINT IS NOT NULL AND $4::BIGINT > 0))";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WindowStep {
    Claimed,
    Empty,
    Fallback,
}

/// `formal/verus/src/claim_window.rs` holds the proved copy.
pub(super) const fn window_step(claimed: bool, fallback: bool) -> WindowStep {
    if claimed {
        WindowStep::Claimed
    } else if fallback {
        WindowStep::Fallback
    } else {
        WindowStep::Empty
    }
}

#[derive(Debug)]
struct Cte<'a> {
    name: &'a str,
    text: &'a str,
    body: &'a str,
}

/// Skips single-quoted literals. Comments and dollar quotes are not
/// handled; `window_claim_sql` asserts the text has neither.
fn closing_paren(sql: &str, open: usize) -> usize {
    let bytes = sql.as_bytes();
    let mut depth = 0_usize;
    let mut in_literal = false;
    let mut i = open;
    while i < bytes.len() {
        let byte = bytes[i];
        if in_literal {
            if byte == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 1;
                } else {
                    in_literal = false;
                }
            }
        } else if byte == b'\'' {
            in_literal = true;
        } else if byte == b'(' {
            depth += 1;
        } else if byte == b')' {
            depth -= 1;
            if depth == 0 {
                return i;
            }
        }
        i += 1;
    }
    panic!("claim query has an unbalanced parenthesis at byte {open}");
}

fn split_ctes(sql: &str) -> (Vec<Cte<'_>>, &str) {
    let mut rest = sql
        .strip_prefix("WITH ")
        .unwrap_or_else(|| panic!("claim query starts with WITH"));
    let mut ctes = Vec::new();
    loop {
        let trimmed = rest.trim_start();
        let start = sql.len() - trimmed.len();
        let name_end = trimmed
            .find(" AS ")
            .unwrap_or_else(|| panic!("claim query CTE at byte {start} has no AS"));
        let name = &trimmed[..name_end];
        assert!(
            !name.is_empty() && name.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'),
            "claim query CTE name {name:?} is not a plain identifier"
        );
        let open = start
            + trimmed
                .find('(')
                .unwrap_or_else(|| panic!("claim query CTE {name} has no body"));
        let close = closing_paren(sql, open);
        ctes.push(Cte {
            name,
            text: &sql[start..=close],
            body: sql[open + 1..close].trim(),
        });
        let after = sql[close + 1..].trim_start();
        match after.strip_prefix(',') {
            Some(next) => rest = next,
            None => return (ctes, after),
        }
    }
}

fn names(text: &str, ident: &str) -> bool {
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    text.match_indices(ident).any(|(at, _)| {
        let before = text.as_bytes().get(at.wrapping_sub(1)).copied();
        let after = text.as_bytes().get(at + ident.len()).copied();
        !before.is_some_and(word) && !after.is_some_and(word)
    })
}

fn squash(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Built from the final text, after every splice, so the fence, kind and
/// owned gates carry over. Always returns one row; the task columns are
/// `NULL` when nothing was claimed.
///
/// # Panics
///
/// When `full` is not a seek-window claim. Every input is a constant.
#[must_use]
pub(super) fn window_claim_sql(full: &str) -> String {
    assert!(
        !full.contains("--") && !full.contains("/*") && !full.contains("$$"),
        "the window form needs a claim text with no comment and no dollar quote"
    );
    let (ctes, tail) = split_ctes(full);
    for dropped in WINDOW_DROPPED_CTES {
        assert_eq!(
            ctes.iter().filter(|c| c.name == dropped).count(),
            1,
            "claim query must define CTE {dropped} once"
        );
    }
    let mut kept = Vec::with_capacity(ctes.len());
    for cte in &ctes {
        if WINDOW_DROPPED_CTES.contains(&cte.name) {
            continue;
        }
        if cte.name == "candidate" {
            assert_eq!(
                squash(cte.body),
                FULL_CANDIDATE_BODY,
                "claim query candidate must be the union of the three scans"
            );
            kept.push(format!("candidate AS ( {WINDOW_CANDIDATE_BODY} )"));
            continue;
        }
        for dropped in WINDOW_DROPPED_CTES {
            assert!(
                !names(cte.text, dropped),
                "kept claim CTE {} reads dropped CTE {dropped}",
                cte.name
            );
        }
        kept.push(cte.text.to_owned());
    }
    for needed in ["seek_candidate", "seek_contended", "seek_bounds", "claimed"] {
        assert!(
            ctes.iter().any(|c| c.name == needed),
            "claim query must define CTE {needed}"
        );
    }
    let columns = tail
        .strip_prefix("SELECT ")
        .and_then(|rest| rest.trim_end().strip_suffix(" FROM claimed"))
        .unwrap_or_else(|| panic!("claim query must end with SELECT <columns> FROM claimed"));
    assert!(
        !names(tail, "legacy_candidate") && !names(tail, "seek_deep_candidate"),
        "the final query of the claim reads a dropped CTE"
    );
    format!(
        "WITH {}, claim_window_fallback AS MATERIALIZED ( SELECT {WINDOW_FALLBACK_SQL} AS \
         {WINDOW_FALLBACK_COLUMN} ) SELECT {columns}, fb.{WINDOW_FALLBACK_COLUMN} \
         FROM claim_window_fallback fb LEFT JOIN claimed ON TRUE",
        kept.join(", ")
    )
}

const SEEK_CANDIDATE_COLUMNS: &str = "SELECT id, task_type, concurrency_key, \
     concurrency_cap, rate_limit_key, activity_name, workflow_exec_id FROM harvest_task_queue";

const SEEK_CANDIDATE_LOCK: &str = "LIMIT 1 FOR UPDATE SKIP LOCKED";

const WINDOW_CANDIDATE_CTE: &str = "candidate AS ( SELECT * FROM seek_candidate )";

const RUN_EXPIRED_HEAD: &str =
    "run_expired_now AS MATERIALIZED ( SELECT EXISTS ( SELECT 1 FROM candidate c ";

const RUN_EXPIRED_TAIL: &str = " ) AS expired )";

const RUN_EXPIRED_VETO: &str = "AND NOT (SELECT expired FROM run_expired_now) ";

const CLAIM_SOURCE: &str = "FROM candidate WHERE ";

const CLAIM_LIVE_SOURCE: &str = "FROM claim_live candidate WHERE ";

/// The batch form of a window text: `seek_candidate` locks up to `rows`
/// rows, and `candidate` keeps them in claim order.
///
/// Only the first row may carry a concurrency key or a rate-limit key, so
/// `candidate` stops before the next row that carries one. The cap
/// re-check of `claimed` reads the statement snapshot, so two rows of one
/// key would both pass it. One bucket row takes one debit, however many
/// claims join it.
///
/// `run_expired_now` lists each row whose run passed its deadline by the
/// clock read after the bucket lock. The debit and the claim read
/// `claim_live`, the other rows, so one expired run does not stop the rest
/// of a batch. `claim_live` is materialized, so the claim never tests the
/// concurrency-key lock of an expired row.
///
/// # Panics
///
/// When `window` is not a window text. Every input is a constant.
#[must_use]
pub(super) fn batch_claim_sql(window: &str, rows: usize) -> String {
    assert!(rows >= 2, "a batch claims two rows or more");
    let (ctes, tail) = split_ctes(window);
    let mut kept = Vec::with_capacity(ctes.len() + 1);
    for cte in &ctes {
        match cte.name {
            "seek_candidate" => {
                let text = squash(cte.text);
                assert_eq!(text.matches(SEEK_CANDIDATE_COLUMNS).count(), 1);
                assert_eq!(text.matches(SEEK_CANDIDATE_LOCK).count(), 1);
                kept.push(
                    text.replace(
                        SEEK_CANDIDATE_COLUMNS,
                        &format!(
                            "SELECT id, task_type, concurrency_key, concurrency_cap, \
                             rate_limit_key, activity_name, workflow_exec_id, \
                             CASE WHEN sticky_worker_id = $1 AND sticky_until > NOW() \
                             THEN 1 ELSE 0 END AS claim_rank, priority AS claim_priority, \
                             {} AS claim_due FROM harvest_task_queue",
                            super::CLAIM_ORDER_DUE_SQL
                        ),
                    )
                    .replace(
                        SEEK_CANDIDATE_LOCK,
                        &format!("LIMIT {rows} FOR UPDATE SKIP LOCKED"),
                    ),
                );
            }
            "candidate" => {
                assert_eq!(squash(cte.text), WINDOW_CANDIDATE_CTE);
                kept.push(
                    "claim_ranked AS MATERIALIZED ( SELECT c.*, row_number() OVER ( \
                     ORDER BY c.claim_rank DESC, c.claim_priority DESC, c.claim_due ASC, \
                     c.id ASC ) AS claim_rn FROM seek_candidate c )"
                        .to_owned(),
                );
                kept.push(format!(
                    "candidate AS MATERIALIZED ( SELECT r.* FROM claim_ranked r \
                     WHERE r.claim_rn < COALESCE(( SELECT min(x.claim_rn) \
                     FROM claim_ranked x WHERE x.claim_rn > 1 \
                     AND (x.concurrency_key IS NOT NULL OR x.rate_limit_key IS NOT NULL) \
                     ), {}) )",
                    rows + 1
                ));
            }
            "run_expired_now" => {
                let text = squash(cte.text);
                let predicate = text
                    .strip_prefix(RUN_EXPIRED_HEAD)
                    .and_then(|rest| rest.strip_suffix(RUN_EXPIRED_TAIL))
                    .unwrap_or_else(|| panic!("run_expired_now has another shape: {text}"));
                kept.push(format!(
                    "run_expired_now AS MATERIALIZED ( SELECT c.id AS expired_id \
                     FROM candidate c {predicate} )"
                ));
                kept.push(
                    "claim_live AS MATERIALIZED ( SELECT c.* FROM candidate c \
                     WHERE NOT EXISTS (SELECT 1 FROM run_expired_now x \
                     WHERE x.expired_id = c.id) )"
                        .to_owned(),
                );
            }
            "rate_limit_debit" | "claimed" => {
                let text = squash(cte.text);
                assert_eq!(text.matches(RUN_EXPIRED_VETO).count(), 1, "{}", cte.name);
                assert_eq!(text.matches(CLAIM_SOURCE).count(), 1, "{}", cte.name);
                kept.push(
                    text.replace(RUN_EXPIRED_VETO, "")
                        .replace(CLAIM_SOURCE, CLAIM_LIVE_SOURCE),
                );
            }
            _ => kept.push(cte.text.to_owned()),
        }
    }
    assert!(
        !kept
            .iter()
            .any(|c| c.contains("SELECT expired FROM run_expired_now")),
        "every reader of run_expired_now reads it per row"
    );
    assert!(
        kept.iter().any(|c| c.starts_with("claim_ranked")),
        "a window text defines candidate"
    );
    format!("WITH {} {tail}", kept.join(", "))
}

/// The CTEs of a window text that the lean form has no copy of.
pub(super) const LEAN_DROPPED_CTES: [&str; 7] = [
    "worker_info",
    "seek_pending_keys",
    "seek_running_counts",
    "seek_held",
    "seek_contended",
    "rate_limit_debit",
    "claim_window_fallback",
];

/// The CTEs of a window text that the lean form keeps or edits.
const LEAN_NEEDED_CTES: [&str; 7] = [
    "seek_heads",
    "seek_bounds",
    "seek_candidate",
    "candidate",
    "fresh_now",
    "run_expired_now",
    "claimed",
];

/// One gate of `seek_candidate` that passes each row with a NULL column.
struct LeanGate {
    /// The column. A plain row has NULL in it.
    column: &'static str,
    /// The name of the gate in a panic message.
    what: &'static str,
    /// The gate, as `claim_candidate_gates_sql!` writes it on one line.
    text: &'static str,
}

/// The gates that the lean form replaces with the NULL test of a column.
///
/// A row is plain when each column here is NULL. Each gate starts with
/// that NULL test, so it passes a plain row. A new feature gate needs an
/// entry here, or the lean form must keep it.
/// `the_lean_form_decides_each_gate_of_the_window_candidate` fails until
/// someone makes that choice.
const LEAN_GATES: [LeanGate; 4] = [
    LeanGate {
        column: "concurrency_key",
        what: "the concurrency gate",
        text: "AND ( concurrency_key IS NULL OR concurrency_cap IS NULL OR COALESCE(( \
               SELECT rc.running_count FROM seek_running_counts rc \
               WHERE rc.concurrency_key = harvest_task_queue.concurrency_key \
               AND rc.task_type = harvest_task_queue.task_type ), 0) \
               < harvest_task_queue.concurrency_cap ) ",
    },
    LeanGate {
        column: "required_build_id",
        what: "the build gate",
        text: "AND ( required_build_id IS NULL OR ($3 <> '' AND ( required_build_id = $3 \
               OR EXISTS ( SELECT 1 FROM harvest_build_compat WHERE build_id = $3 \
               AND compatible_with = harvest_task_queue.required_build_id ) )) ) ",
    },
    LeanGate {
        column: "required_capabilities",
        what: "the capability gate",
        text: "AND ( required_capabilities IS NULL OR NOT EXISTS ( SELECT 1 \
               FROM jsonb_array_elements(required_capabilities) AS r(value) WHERE ( \
               r.value ? 'Exact' AND ( \
               worker_info.labels->>(r.value->'Exact'->>'key') IS NULL \
               OR worker_info.labels->>(r.value->'Exact'->>'key') \
               != (r.value->'Exact'->>'value') ) ) OR ( r.value ? 'In' AND ( \
               worker_info.labels->>(r.value->'In'->>'key') IS NULL OR NOT ( \
               (r.value->'In'->'values') \
               @> jsonb_build_array(worker_info.labels->>(r.value->'In'->>'key')) \
               ) ) ) ) ) ",
    },
    LeanGate {
        column: "rate_limit_key",
        what: "the rate-limit gate",
        text: super::claim_sql::CLAIM_RATE_LIMIT_GATE_SQL,
    },
];

/// The row columns of each head scan, up to the table name.
const LEAN_HEAD_ROW: &str = "task_type AS seek_task_type FROM harvest_task_queue";

/// The column list of `seek_heads`, where `seek_plain` goes.
const LEAN_HEAD_LIST: &str = "h.seek_task_type, h.head_queue";

/// The join that only the capability gate reads.
const LEAN_WORKER_JOIN: &str = "CROSS JOIN worker_info ";

/// The start of the sort of `seek_candidate`. The one-time gate goes in
/// front of it, after the last row gate.
const LEAN_CANDIDATE_SORT: &str = "ORDER BY CASE WHEN sticky_worker_id = $1 ";

/// The one-time gate of the lean `seek_candidate`: each window row is
/// plain.
const LEAN_PLAIN_WINDOW_GATE: &str =
    "AND NOT EXISTS (SELECT 1 FROM seek_heads np WHERE NOT np.seek_plain) ";

/// The bucket lock of `fresh_now`. A plain row has no bucket.
const LEAN_BUCKET_LOCK: &str = "LEFT JOIN ( SELECT 1 AS x FROM harvest_rate_limit_buckets b \
     JOIN candidate c ON b.key = c.rate_limit_key WHERE NOT (c.activity_name = ANY($5)) \
     FOR UPDATE OF b ) locked ON TRUE";

/// The lean join of `fresh_now`. It reads `candidate`, so the clock read
/// still follows the candidate lock.
const LEAN_CANDIDATE_READ: &str = "LEFT JOIN ( SELECT 1 AS x FROM candidate c ) locked ON TRUE";

/// The key lock and the cap re-check of `claimed`. A plain row has no
/// key.
const LEAN_KEY_LOCK_TEST: &str = "AND ( candidate.concurrency_key IS NULL OR ( \
     pg_try_advisory_xact_lock(hashtext(candidate.concurrency_key)::bigint) AND ( \
     candidate.concurrency_cap IS NULL OR ( SELECT COUNT(*) FROM harvest_task_queue recheck \
     WHERE recheck.concurrency_key = candidate.concurrency_key \
     AND recheck.task_type = candidate.task_type AND recheck.state = 'RUNNING' \
     AND recheck.worker_id IS NOT NULL ) < candidate.concurrency_cap ) ) ) ";

/// The debit test of `claimed`. A plain row takes no token.
const LEAN_DEBIT_TEST: &str = "AND ( candidate.rate_limit_key IS NULL \
     OR candidate.activity_name = ANY($5) OR EXISTS (SELECT 1 FROM rate_limit_debit \
     WHERE debited_key = candidate.rate_limit_key) ) ";

/// The tests that the lean `claimed` keeps.
const LEAN_CLAIM_TESTS: &str = "FROM candidate WHERE harvest_task_queue.id = candidate.id \
     AND NOT (SELECT expired FROM run_expired_now) RETURNING harvest_task_queue.* )";

/// The flag of the lean form. An empty window with ageing off leaves it
/// clear, and the window form would return no row and no flag either.
const LEAN_FALLBACK_SQL: &str = "NOT EXISTS (SELECT 1 FROM seek_candidate) \
     AND (EXISTS (SELECT 1 FROM seek_heads) \
          OR ($4::BIGINT IS NOT NULL AND $4::BIGINT > 0))";

/// The source of the flag in the final query of a window text.
const WINDOW_FLAG_SOURCE: &str = "FROM claim_window_fallback fb";

/// The owned gate of a scan, by the one text that only it holds.
const OWNED_GATE_MARK: &str = "(SELECT owner_on FROM owner_gate)";

/// The holder check of a scan, by the one text that only it holds.
const HOLDER_CHECK_MARK: &str = "FROM harvest_decision_owner o ";

/// The kind test that the kind splice adds to a scan.
const KIND_TEST_MARK: &str = "AND harvest_task_queue.task_type = '";

/// The test that a row is plain: each column of `LEAN_GATES` is NULL.
fn lean_plain_sql() -> String {
    let tests: Vec<String> = LEAN_GATES
        .iter()
        .map(|gate| format!("{} IS NULL", gate.column))
        .collect();
    format!("({})", tests.join(" AND "))
}

/// Replaces `piece` in `text`, which must hold it `count` times.
///
/// The count assertion turns an edit of the shared claim text into a
/// panic at first use. A silent miss would leave a gate in the lean
/// form, or take one out of it.
fn replace_exact(text: &str, piece: &str, count: usize, with: &str, what: &str) -> String {
    assert_eq!(
        text.matches(piece).count(),
        count,
        "the lean claim needs {what} {count} time(s)"
    );
    text.replace(piece, with)
}

/// `seek_heads` with the `seek_plain` flag of each window row.
fn lean_seek_heads(heads: &str) -> String {
    let row = format!(
        "task_type AS seek_task_type, {} AS seek_plain FROM harvest_task_queue",
        lean_plain_sql()
    );
    let heads = replace_exact(heads, LEAN_HEAD_ROW, 2, &row, "the head row columns");
    replace_exact(
        &heads,
        LEAN_HEAD_LIST,
        1,
        "h.seek_task_type, h.seek_plain, h.head_queue",
        "the head column list",
    )
}

/// `seek_candidate` with a NULL test in place of each gate of
/// `LEAN_GATES`, and with the one-time gate.
///
/// `fenced` and `owned` count the `fence` and `owner_gate` CTEs of the
/// window text: 0 or 1 each. The scan must keep the fence join, the owned
/// gate and the holder check that many times. Without the assertions, a
/// lean claim could run unfenced, or take a row of another owner.
fn lean_seek_candidate(seek: &str, fenced: usize, owned: usize) -> String {
    let kind_tests = seek.matches(KIND_TEST_MARK).count();
    let mut lean = replace_exact(seek, LEAN_WORKER_JOIN, 1, "", "the worker join");
    for gate in &LEAN_GATES {
        let test = format!("AND {} IS NULL ", gate.column);
        lean = replace_exact(&lean, gate.text, 1, &test, gate.what);
    }
    let gated = format!("{LEAN_PLAIN_WINDOW_GATE}{LEAN_CANDIDATE_SORT}");
    lean = replace_exact(&lean, LEAN_CANDIDATE_SORT, 1, &gated, "the candidate sort");
    for (mark, count, what) in [
        (SEEK_CANDIDATE_LOCK, 1, "the row lock"),
        ("CROSS JOIN fence ", fenced, "the fence join"),
        (OWNED_GATE_MARK, owned, "the owned gate"),
        (HOLDER_CHECK_MARK, owned, "the holder check"),
        (KIND_TEST_MARK, kind_tests, "the kind test"),
    ] {
        assert_eq!(
            lean.matches(mark).count(),
            count,
            "the lean claim keeps {what} {count} time(s)"
        );
    }
    lean
}

/// `claimed` with the id match and the expiry test only.
fn lean_claimed(claimed: &str) -> String {
    let claimed = replace_exact(claimed, LEAN_KEY_LOCK_TEST, 1, "", "the key lock test");
    let claimed = replace_exact(&claimed, LEAN_DEBIT_TEST, 1, "", "the debit test");
    assert!(
        claimed.ends_with(LEAN_CLAIM_TESTS),
        "the lean claim keeps the id match and the expiry test only: {claimed}"
    );
    claimed
}

/// One CTE of a lean text: its name and its text.
type LeanCte<'a> = (&'a str, String);

/// One plan-shape rewrite of the lean text. It edits the CTEs in place.
type LeanRewrite = fn(&mut [LeanCte<'_>]);

/// The plan-shape rewrites of the lean text, in the order of their use
/// (issue #2680).
///
/// Each one changes how the plan reads a value, and none changes a
/// result. They touch the lean text only. The window text, the full
/// text and the batch text keep the shared form.
///
/// Each one stands alone. Without its entry here, the others still
/// apply. `each_set_of_plan_rewrites_gives_a_lean_text` holds that.
const LEAN_PLAN_REWRITES: [LeanRewrite; 3] = [
    lean_scalar_pause_reads,
    lean_pause_arrays,
    lean_held_activity_names,
];

/// The guards of a lean text. No plan-shape rewrite can change the
/// count of one of them in a CTE.
///
/// They are the row lock, the fence join, the owned gate, the holder
/// check, both kind tests and the one-time gate.
const LEAN_GUARD_MARKS: [&str; 7] = [
    SEEK_CANDIDATE_LOCK,
    "CROSS JOIN fence ",
    OWNED_GATE_MARK,
    HOLDER_CHECK_MARK,
    KIND_TEST_MARK,
    "AND k.head_kind = '",
    LEAN_PLAIN_WINDOW_GATE,
];

/// The count of each text of `LEAN_GUARD_MARKS` in each CTE.
fn lean_guard_counts(ctes: &[LeanCte<'_>]) -> Vec<(String, Vec<usize>)> {
    ctes.iter()
        .map(|(name, text)| {
            let counts = LEAN_GUARD_MARKS
                .iter()
                .map(|mark| text.matches(mark).count())
                .collect();
            ((*name).to_owned(), counts)
        })
        .collect()
}

/// Applies `edit` to the squashed text of CTE `name`, which the lean
/// text defines once.
fn edit_lean_cte(ctes: &mut [LeanCte<'_>], name: &str, edit: impl FnOnce(&str) -> String) {
    let mut found = ctes.iter_mut().filter(|(cte, _)| *cte == name);
    let (Some((_, text)), None) = (found.next(), found.next()) else {
        panic!("the lean claim defines CTE {name} once");
    };
    *text = edit(&squash(text));
}

/// The pause joins of a scan. Each pause CTE holds one row.
const LEAN_PAUSE_JOINS: &str = "CROSS JOIN paused_queues CROSS JOIN paused_activities ";

/// The pause joins of the pin head, up to its lateral scan.
const LEAN_PIN_PAUSE_JOINS: &str =
    "FROM paused_queues CROSS JOIN paused_activities CROSS JOIN LATERAL ( ";

/// The pin head with no pause join. Its scan then reads no column of
/// another relation, so it is not lateral.
const LEAN_PIN_SOURCE: &str = "FROM ( ";

/// The array of each pause CTE: the CTE, the read through a join, and
/// the read through a scalar subquery.
///
/// The cast makes `ANY` take an array. With no cast, Postgres reads
/// `ANY ((SELECT ...))` as a test against each row of the subquery.
const LEAN_PAUSE_READS: [(&str, &str, &str); 2] = [
    (
        "paused_queues",
        "paused_queues.names",
        "(SELECT names FROM paused_queues)::text[]",
    ),
    (
        "paused_activities",
        "paused_activities.names",
        "(SELECT names FROM paused_activities)::text[]",
    ),
];

/// `scan` with a scalar subquery for each of its `count` reads of each
/// pause array.
fn lean_scalar_reads(scan: &str, count: usize) -> String {
    let mut scan = scan.to_owned();
    for (_, joined, scalar) in LEAN_PAUSE_READS {
        scan = replace_exact(&scan, joined, count, scalar, "the read of a pause array");
    }
    scan
}

/// Reads each pause array through a scalar subquery, not through a
/// join.
///
/// Each pause CTE holds one row, so the subquery reads the value that
/// the join reads. A join is one more plan node to start on each claim,
/// and it scans its CTE again for each outer row. A scalar subquery is
/// an init plan. It runs once, and each pause test becomes a test of
/// its own scan.
///
/// The planner cannot read an array of either form at plan time. The
/// activity tests of a head stay in their `CASE`, which has a fixed
/// default estimate. A queue head holds no queue test. So a queue head
/// keeps its estimate and its bounded index scan.
///
/// The queue test is now a test of the pin scan and of the candidate
/// scan. On a table with one queue name, the planner estimates that it
/// passes one row. Neither scan stops early on an estimate. The pin
/// scan reads each live pin of the worker. The candidate scan reads the
/// window by row id.
/// `the_lean_form_keeps_its_plan_on_a_deep_backlog_of_one_queue` pins
/// each plan.
fn lean_scalar_pause_reads(ctes: &mut [LeanCte<'_>]) {
    edit_lean_cte(ctes, "seek_heads", |heads| {
        let heads = replace_exact(
            heads,
            LEAN_PAUSE_JOINS,
            1,
            "",
            "the pause joins of the queue heads",
        );
        let heads = replace_exact(
            &heads,
            LEAN_PIN_PAUSE_JOINS,
            1,
            LEAN_PIN_SOURCE,
            "the pause joins of the pin head",
        );
        lean_scalar_reads(&heads, 2)
    });
    edit_lean_cte(ctes, "seek_candidate", |seek| {
        let seek = replace_exact(
            seek,
            LEAN_PAUSE_JOINS,
            1,
            "",
            "the pause joins of the candidate scan",
        );
        lean_scalar_reads(&seek, 1)
    });
    for (name, text) in ctes.iter() {
        for (pauses, _, scalar) in LEAN_PAUSE_READS {
            assert!(
                *name == pauses || text.matches(pauses).count() == text.matches(scalar).count(),
                "the lean claim reads {pauses} through a scalar subquery only: {name}"
            );
        }
    }
}

/// The array of each pause CTE: the CTE, the aggregate form and the
/// `ARRAY` form.
const LEAN_PAUSE_ARRAYS: [(&str, &str, &str); 2] = [
    (
        "paused_queues",
        "SELECT COALESCE(array_agg(queue_name), ARRAY[]::text[]) AS names \
         FROM harvest_queue_pauses WHERE queue_name = ANY($2)",
        "SELECT ARRAY( SELECT queue_name FROM harvest_queue_pauses \
         WHERE queue_name = ANY($2) ) AS names",
    ),
    (
        "paused_activities",
        "SELECT COALESCE(array_agg(activity_name), ARRAY[]::text[]) AS names \
         FROM harvest_activity_pauses",
        "SELECT ARRAY( SELECT activity_name FROM harvest_activity_pauses ) AS names",
    ),
];

/// Builds each pause array with `ARRAY(SELECT ...)`, not with an
/// aggregate.
///
/// Both forms give an empty array for no row, not NULL. Both name
/// columns are `text NOT NULL`, so both forms give a `text[]` with no
/// NULL element. An aggregate node finds its function and builds its
/// state on each claim. The `ARRAY` form has no such node.
fn lean_pause_arrays(ctes: &mut [LeanCte<'_>]) {
    for (name, aggregate, array) in LEAN_PAUSE_ARRAYS {
        edit_lean_cte(ctes, name, |cte| {
            replace_exact(cte, aggregate, 1, array, "the aggregate of a pause array")
        });
    }
}

/// The names that `$6` marks as saturated, with no marker.
const LEAN_MARKED_NAMES: &str = "SELECT substr(marked, 2) FROM unnest($6::text[]) AS marked \
     WHERE left(marked, 1) = chr(1)";

/// The rows of the paused activity array.
const LEAN_ACTIVITY_PAUSES: &str = "FROM harvest_activity_pauses";

/// The text in front of the one read of the held activity names in
/// each head, and how many heads `seek_heads` has.
const LEAN_HEAD_ACTIVITY_GUARD: (&str, usize) =
    ("WHEN task_type = 'activity' AND activity_name = ANY(", 2);

/// The text in front of the one read of the held activity names in
/// `seek_candidate`.
const LEAN_CANDIDATE_ACTIVITY_GUARD: (&str, usize) = (
    "( task_type != 'activity' OR activity_name IS NULL OR NOT (activity_name = ANY(",
    1,
);

/// Puts the saturated names of `$6` into the paused activity array.
///
/// The window text unpacks the marked names of `$6` three times: in
/// each head and in the candidate scan. Each copy is a subquery that
/// starts on each claim. Each one stands beside a test of the paused
/// activity array, under the same activity guard, with the same result:
/// the claim holds the row. So the array holds both lists here, and the
/// three tests of the marked names go.
///
/// Neither list holds a NULL. A pause row has a name, and a marked
/// element passed a test of its first character. So one test of the
/// joined array equals the two tests, for a NULL activity name too.
///
/// This is exact only while each reader of the array holds an activity
/// row for each name in it. A reader that must tell a paused name from
/// a saturated name cannot read this array. The assertions make such a
/// reader, and a reader with no activity guard, a panic at first use.
fn lean_held_activity_names(ctes: &mut [LeanCte<'_>]) {
    let held = format!(
        "FROM ( SELECT activity_name FROM harvest_activity_pauses UNION ALL \
         {LEAN_MARKED_NAMES} ) AS held(activity_name)"
    );
    let head_test = format!(
        " WHEN task_type = 'activity' AND activity_name = ANY(ARRAY( {LEAN_MARKED_NAMES} )) \
         THEN FALSE"
    );
    let gate = format!(
        "AND ( task_type != 'activity' OR activity_name IS NULL \
         OR NOT (activity_name = ANY(ARRAY( {LEAN_MARKED_NAMES} ))) ) "
    );
    edit_lean_cte(ctes, "paused_activities", |cte| {
        replace_exact(
            cte,
            LEAN_ACTIVITY_PAUSES,
            1,
            &held,
            "the paused activity rows",
        )
    });
    edit_lean_cte(ctes, "seek_heads", |heads| {
        replace_exact(heads, &head_test, 2, "", "the marked-name test of a head")
    });
    edit_lean_cte(ctes, "seek_candidate", |seek| {
        replace_exact(seek, &gate, 1, "", "the marked-name gate")
    });
    let [_, (pauses, joined, scalar)] = LEAN_PAUSE_READS;
    for (name, text) in ctes.iter() {
        let (guard, reads) = match *name {
            "paused_activities" => continue,
            "seek_heads" => LEAN_HEAD_ACTIVITY_GUARD,
            "seek_candidate" => LEAN_CANDIDATE_ACTIVITY_GUARD,
            _ => ("", 0),
        };
        let found: usize = [joined, scalar]
            .iter()
            .map(|read| text.matches(read).count())
            .sum();
        let guarded: usize = [joined, scalar]
            .iter()
            .map(|read| text.matches(&format!("{guard}{read}")).count())
            .sum();
        assert!(
            found == reads && guarded == reads && (reads > 0 || !names(text, pauses)),
            "the lean claim reads the held activity names under the activity guard, \
             {reads} time(s): {name}"
        );
        assert!(
            !text.contains("unnest($6"),
            "the lean claim unpacks the marked names once: {name}"
        );
    }
}

/// The lean form of a window text (issue #2680): a smaller statement
/// that is exact for a window of plain rows.
///
/// Postgres initializes every plan node at executor startup. It does so
/// again when a peer commits a window row before the row lock. Many
/// nodes of the window form serve only a row with a concurrency key, a
/// rate-limit key, a build pin or a capability list. A plain row has
/// NULL in each of those columns. Each gate of `LEAN_GATES` passes a
/// plain row, so the lean form holds the NULL test in place of the gate.
///
/// `seek_heads` carries `seek_plain` for each window row. A one-time
/// gate in `seek_candidate` passes no row when a window row is not
/// plain. The form then locks no row and claims no row. The flag is set
/// when no candidate exists and the window holds a row, or ageing is on.
/// The caller then sends the window form, a fresh attempt in the same
/// transaction. An empty window with ageing off returns no row and a
/// clear flag, as the window form does.
///
/// The NULL tests are row tests, not only a part of the one-time gate.
/// A row lock can re-check a newer version of a row. The re-check
/// applies each row test to that version.
///
/// `fresh_now` reads `candidate` before the clock, so the clock read
/// still follows the candidate lock. A plain row has no bucket and no
/// key. So `fresh_now` locks no bucket, no debit runs, and `claimed`
/// keeps the id match and the expiry test only.
///
/// The lean form reads binds `$1`, `$2`, `$4` and `$6`, and it keeps the
/// bind numbers of the window form. The caller binds every value of the
/// window form. `CachedClaimQuery` sends the type of each bind, so
/// Postgres accepts a bind that the text does not read.
///
/// A second step applies each rewrite of `LEAN_PLAN_REWRITES` to the
/// derived text. The rewrites change the shape of the plan only.
///
/// Each edit replaces one exact text and asserts its count, as
/// `splice_dr_fence` does. The batch form has no lean form. It keeps
/// the text that `batch_claim_sql` derives.
///
/// # Panics
///
/// When `window` is not a window text. Every input is a constant.
#[must_use]
pub(super) fn lean_claim_sql(window: &str) -> String {
    lean_claim_sql_with(window, &LEAN_PLAN_REWRITES)
}

/// [`lean_claim_sql`] with `rewrites` as its plan-shape rewrites.
fn lean_claim_sql_with(window: &str, rewrites: &[LeanRewrite]) -> String {
    let (ctes, tail) = split_ctes(window);
    let defined = |name: &str| ctes.iter().filter(|c| c.name == name).count();
    for name in LEAN_DROPPED_CTES.into_iter().chain(LEAN_NEEDED_CTES) {
        assert_eq!(defined(name), 1, "a window text defines CTE {name} once");
    }
    let (fenced, owned) = (defined("fence"), defined("owner_gate"));
    assert!(
        fenced <= 1 && owned <= 1,
        "a window text has one fence and one owner gate at most"
    );
    let mut lean: Vec<LeanCte<'_>> = Vec::with_capacity(ctes.len());
    for cte in &ctes {
        let text = match cte.name {
            name if LEAN_DROPPED_CTES.contains(&name) => continue,
            "seek_heads" => lean_seek_heads(&squash(cte.text)),
            "seek_candidate" => lean_seek_candidate(&squash(cte.text), fenced, owned),
            "candidate" => {
                assert_eq!(squash(cte.text), WINDOW_CANDIDATE_CTE);
                cte.text.to_owned()
            }
            "fresh_now" => replace_exact(
                &squash(cte.text),
                LEAN_BUCKET_LOCK,
                1,
                LEAN_CANDIDATE_READ,
                "the bucket lock",
            ),
            "claimed" => lean_claimed(&squash(cte.text)),
            _ => cte.text.to_owned(),
        };
        lean.push((cte.name, text));
    }
    let guards = lean_guard_counts(&lean);
    for rewrite in rewrites {
        rewrite(&mut lean);
    }
    assert_eq!(
        lean_guard_counts(&lean),
        guards,
        "a plan rewrite of the lean claim keeps each guard of each CTE"
    );
    let mut kept: Vec<String> = lean.into_iter().map(|(_, text)| text).collect();
    kept.push(format!(
        "claim_lean_fallback AS MATERIALIZED ( SELECT {LEAN_FALLBACK_SQL} AS \
         {WINDOW_FALLBACK_COLUMN} )"
    ));
    for cte in &kept {
        for dropped in LEAN_DROPPED_CTES {
            assert!(
                !names(cte, dropped),
                "a lean claim CTE reads dropped CTE {dropped}: {cte}"
            );
        }
    }
    let tail = replace_exact(
        tail,
        WINDOW_FLAG_SOURCE,
        1,
        "FROM claim_lean_fallback fb",
        "the flag source",
    );
    format!("WITH {} {tail}", kept.join(", "))
}

/// The longest run of claims that skip the lean form.
pub(super) const LEAN_SKIP_CAP: u32 = 64;

/// The claims that one lean fallback adds to the skip.
///
/// A lean statement that sets its flag costs more than a lean claim
/// saves. So a loop keeps the lean form first only while its lean claims
/// take more rows than this for each fallback.
pub(super) const LEAN_SKIP_STEP: u32 = 4;

/// One lean-form skip (issue #2680). A claim loop holds one for each
/// claim kind, in its [`LeanSkips`].
///
/// A lean fallback costs one statement more than a claim that sends the
/// window form first. A queue that holds keyed rows would pay that on
/// each claim. So after a fallback, the next claims send the window form
/// first. Each fallback adds 4 claims to the skip, up to 64 claims. Each
/// lean claim that takes a row takes 1 claim off the next skip. An empty
/// poll keeps the skip.
///
/// A lean claim does not end the skip. A loop can see plain windows and
/// keyed windows in turn. A skip that ended on each lean claim would
/// send a wasted lean statement on one claim in three. Here at least 4
/// window-first claims follow each fallback.
///
/// The skip changes the cost of a claim only. Both forms are exact, so
/// a claim takes the same row in every skip state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct LeanSkip {
    /// The claims left that send the window form first.
    left: u32,
    /// The length that the next skip grows from.
    span: u32,
}

impl LeanSkip {
    /// A skip that sends the lean form first.
    pub(super) const fn new() -> Self {
        Self { left: 0, span: 0 }
    }
}

/// The lean-form skips of one claim loop (issue #2680), one for each
/// claim kind.
///
/// A loop can claim any kind in one poll and one kind in the next. A
/// claim of each kind reads its own seek window. A keyed activity row
/// makes each lean claim of any kind fall back, and a workflow claim
/// still reads plain rows only. With one skip for both, each lean
/// workflow claim would shorten the skip of the other kind. So each kind
/// has its own skip.
///
/// After a lean fallback, the next claims of that kind send the window
/// form first. Each fallback adds 4 claims to the skip, up to 64 claims.
/// Each lean claim that takes a row takes 1 claim off the next skip. An
/// empty poll keeps the skip.
///
/// Each claim loop holds its own state, so one loop never changes the
/// skip of another loop. A worker with queue weights claims queue by
/// queue, and its loop holds one `LeanSkips` for each queue.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LeanSkips {
    /// The skip of the claims of any kind, of workflow rows only and of
    /// activity rows only, in the order of `LeanSkips::slot`.
    kinds: [LeanSkip; 3],
}

impl LeanSkips {
    /// The state of a new claim loop. Its first claim of each kind sends
    /// the lean form.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            kinds: [LeanSkip::new(); 3],
        }
    }

    /// True when the next windowed claim of `kind` sends the lean form
    /// first.
    #[must_use]
    pub const fn sends_lean(self, kind: Option<super::TaskType>) -> bool {
        lean_first(self.of(kind))
    }

    /// The place of the skip of `kind` in `kinds`.
    const fn slot(kind: Option<super::TaskType>) -> usize {
        match kind {
            None => 0,
            Some(super::TaskType::Workflow) => 1,
            Some(super::TaskType::Activity) => 2,
        }
    }

    /// The skip of the claims of `kind`.
    pub(super) const fn of(self, kind: Option<super::TaskType>) -> LeanSkip {
        self.kinds[Self::slot(kind)]
    }

    /// Records one claim of `kind`. `lean` is the step of its lean form,
    /// or `None` when the claim did not send it. Only the skip of `kind`
    /// changes.
    pub(super) const fn record(&mut self, kind: Option<super::TaskType>, lean: Option<WindowStep>) {
        let slot = Self::slot(kind);
        self.kinds[slot] = lean_skip_after(self.kinds[slot], lean);
    }
}

#[cfg(test)]
impl LeanSkips {
    /// The state after one lean fallback of `kind`, for a test of
    /// another module.
    pub(crate) const fn after_fallback(mut self, kind: Option<super::TaskType>) -> Self {
        self.record(kind, Some(WindowStep::Fallback));
        self
    }
}

/// True when a claim sends the lean form before the window form.
///
/// `windowed` is false for an ageing claim and for a fair claim. Those
/// send neither form. `lean` is the skip of the calling claim loop for
/// the kind of the claim. A caller with no loop state passes `None`,
/// and its claim sends the window form first.
pub(super) const fn sends_lean_first(windowed: bool, lean: Option<LeanSkip>) -> bool {
    match lean {
        Some(skip) => windowed && lean_first(skip),
        None => false,
    }
}

/// True when the next claim of the skip sends the lean form first.
///
/// `formal/verus/src/claim_window.rs` holds the proved copy.
pub(super) const fn lean_first(skip: LeanSkip) -> bool {
    skip.left == 0
}

/// The length of the skip after one more fallback: [`LEAN_SKIP_STEP`]
/// claims more, up to [`LEAN_SKIP_CAP`].
///
/// `formal/verus/src/claim_window.rs` holds the proved copy.
pub(super) const fn lean_skip_span(span: u32) -> u32 {
    if span >= LEAN_SKIP_CAP - LEAN_SKIP_STEP {
        LEAN_SKIP_CAP
    } else {
        span + LEAN_SKIP_STEP
    }
}

/// The skip after one claim. `lean` is the step of the lean form, or
/// `None` when the claim did not send it.
///
/// `formal/verus/src/claim_window.rs` holds the proved copy.
pub(super) const fn lean_skip_after(skip: LeanSkip, lean: Option<WindowStep>) -> LeanSkip {
    match lean {
        None => {
            if skip.left == 0 {
                skip
            } else {
                LeanSkip {
                    left: skip.left - 1,
                    span: skip.span,
                }
            }
        }
        Some(WindowStep::Claimed) => LeanSkip {
            left: 0,
            span: skip.span.saturating_sub(1),
        },
        Some(WindowStep::Empty) => skip,
        Some(WindowStep::Fallback) => {
            let span = lean_skip_span(skip.span);
            LeanSkip { left: span, span }
        }
    }
}

#[cfg(test)]
mod tests;
