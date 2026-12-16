//! The claim statements of owner mode.

use super::claim::ClaimFairness;
use super::claim_sql::claim_task_full_scan_query;
use super::claim_variants::claim_query_for;
use super::claim_variants::claim_task_by_id_query;
use super::claim_variants::claim_task_by_id_query_fenced;
use super::claim_variants::splice_one_row_predicates;
use super::dr_fence::splice_dr_fence;
use super::task_type::TaskType;

/// The sticky gate, in each gated scan and each head scan.
pub(super) const OWNER_STICKY_ANCHOR: &str = "AND ( sticky_worker_id IS NULL ";

/// The session gate, in each gated scan and each head scan. The owned
/// gate goes after it.
pub(super) const OWNER_SESSION_ANCHOR: &str =
    "AND ( session_id IS NULL OR sticky_worker_id = $1 ) ";

/// The workflow pause gate, once in each gated scan. The holder check
/// goes before it.
const OWNER_CANDIDATE_ANCHOR: &str = "AND ( task_type <> 'workflow' OR workflow_exec_id IS NULL ";

/// Splice the owned gate into every scan of `base` (issue #2252).
///
/// Four changes, and no other text changes:
///
/// - A first CTE, `owner_gate`. It sets `harvest.owner_claim` to the holder
///   token for this transaction, and it reads the owner-mode switch. The
///   claim guard reads the setting. The CTE is `MATERIALIZED`, so it runs
///   once, before the first workflow row passes its gate.
/// - The sticky gate passes each workflow row. The owner is the affinity.
/// - The owned gate, in each scan. A workflow row passes only with the
///   switch on, and only when it is unstamped or in an owned partition. The
///   partitions are a 64-byte mask, so one bit test serves any count.
/// - The holder check, in each gated scan: a stamped row passes only
///   when its owner row names this holder. A stale local list then skips a
///   row that the guard would refuse, and the claim takes the next row. The
///   head scans keep no such check, so each head gate is still implied by a
///   row gate.
///
/// The assertions make an edit that breaks an anchor panic at first use.
fn splice_owner_gate(base: &str, holder_bind: &str, partitions_bind: &str) -> String {
    let sticky = base.matches(OWNER_STICKY_ANCHOR).count();
    let session = base.matches(OWNER_SESSION_ANCHOR).count();
    assert!(
        sticky > 0 && sticky == session,
        "claim query owner anchors must appear once per scan: {sticky} sticky, {session} session"
    );
    assert_eq!(
        base.matches(OWNER_CANDIDATE_ANCHOR).count(),
        base.matches("CROSS JOIN worker_info").count(),
        "claim query holder anchor must appear once per gated scan"
    );
    #[expect(clippy::expect_used, reason = "every claim query is a constant")]
    let rest = base
        .strip_prefix("WITH ")
        .expect("claim query starts with WITH");
    let gate_cte = format!(
        "WITH owner_gate AS MATERIALIZED ( \
             SELECT set_config('harvest.owner_claim', {holder_bind}::text, true) AS owner_token, \
                    COALESCE((SELECT enabled FROM harvest_decision_owner_mode \
                              WHERE singleton), FALSE) AS owner_on \
         ), "
    );
    let owned_gate = format!(
        "{OWNER_SESSION_ANCHOR}AND ( task_type <> 'workflow' \
             OR ( (SELECT owner_on FROM owner_gate) \
                  AND ( decision_partition IS NULL \
                        OR get_bit({partitions_bind}::bytea, decision_partition) = 1 ) ) ) "
    );
    let holder_check = format!(
        "AND ( task_type <> 'workflow' OR decision_partition IS NULL \
             OR EXISTS ( SELECT 1 FROM harvest_decision_owner o \
                         WHERE o.partition = harvest_task_queue.decision_partition \
                           AND o.holder = {holder_bind}::text ) ) \
         {OWNER_CANDIDATE_ANCHOR}"
    );
    format!("{gate_cte}{rest}")
        .replace(
            OWNER_STICKY_ANCHOR,
            "AND ( task_type = 'workflow' OR sticky_worker_id IS NULL ",
        )
        .replace(OWNER_SESSION_ANCHOR, &owned_gate)
        .replace(OWNER_CANDIDATE_ANCHOR, &holder_check)
}

/// The owned form of each claim statement (issue #2252).
///
/// It is [`claim_query_for`] with the owned gate spliced in. The holder and
/// the partitions bind after the fence: `$7` and `$8`, or `$9` and `$10`
/// with the fence.
#[must_use]
pub fn owned_claim_query_for(
    kind: Option<TaskType>,
    fenced: bool,
    fairness: ClaimFairness,
) -> &'static str {
    use std::sync::LazyLock;
    static OWNED: LazyLock<Vec<String>> = LazyLock::new(|| {
        let mut variants = Vec::with_capacity(12);
        for kind in [None, Some(TaskType::Workflow), Some(TaskType::Activity)] {
            for fenced in [false, true] {
                for fairness in [ClaimFairness::Off, ClaimFairness::Keys] {
                    let (holder, partitions) = if fenced { ("$9", "$10") } else { ("$7", "$8") };
                    variants.push(splice_owner_gate(
                        claim_query_for(kind, fenced, fairness),
                        holder,
                        partitions,
                    ));
                }
            }
        }
        variants
    });
    let slot = match kind {
        None => 0,
        Some(TaskType::Workflow) => 4,
        Some(TaskType::Activity) => 8,
    } + 2 * usize::from(fenced)
        + usize::from(fairness == ClaimFairness::Keys);
    &OWNED[slot]
}

/// The owned form of the by-id claim (issue #2252).
///
/// The id binds `$7`, or `$9` with the fence. The holder and the partitions
/// bind after it.
#[must_use]
pub fn owned_claim_by_id_query(fenced: bool) -> &'static str {
    use std::sync::LazyLock;
    static OWNED_BY_ID: LazyLock<String> =
        LazyLock::new(|| splice_owner_gate(claim_task_by_id_query(), "$8", "$9"));
    static OWNED_BY_ID_FENCED: LazyLock<String> =
        LazyLock::new(|| splice_owner_gate(claim_task_by_id_query_fenced(), "$10", "$11"));
    if fenced {
        &OWNED_BY_ID_FENCED
    } else {
        &OWNED_BY_ID
    }
}

/// Splice the by-execution predicates into `base` (issue #2255).
///
/// It is [`splice_by_id_predicate`] keyed by the execution id of a
/// workflow row. Each run has one workflow-task row, so the claim names one
/// row. `idx_harvest_tq_workflow_task` finds it.
fn splice_by_execution_predicate(base: &str, bind: &str) -> String {
    splice_one_row_predicates(
        base,
        &format!(
            "AND harvest_task_queue.workflow_exec_id = {bind} \
             AND harvest_task_queue.task_type = 'workflow' "
        ),
        &format!("AND workflow_exec_id = {bind} AND task_type = 'workflow' "),
    )
}

/// The owned claim of the workflow task of one execution (issue #2255).
///
/// It is the full-scan claim with the by-execution predicates and the owned
/// gate. Every gate of the claim, the guard and the post-claim rechecks
/// still apply. The execution id binds `$7`, or `$9` with the fence. The
/// holder and the partitions bind after it.
#[must_use]
pub fn owned_claim_by_execution_query(fenced: bool) -> &'static str {
    use std::sync::LazyLock;
    static PLAIN: LazyLock<String> = LazyLock::new(|| {
        splice_owner_gate(
            &splice_by_execution_predicate(claim_task_full_scan_query(), "$7"),
            "$8",
            "$9",
        )
    });
    static FENCED: LazyLock<String> = LazyLock::new(|| {
        splice_owner_gate(
            &splice_by_execution_predicate(
                &splice_dr_fence(claim_task_full_scan_query(), "$7", "$8", 1),
                "$9",
            ),
            "$10",
            "$11",
        )
    });
    if fenced { &FENCED } else { &PLAIN }
}
