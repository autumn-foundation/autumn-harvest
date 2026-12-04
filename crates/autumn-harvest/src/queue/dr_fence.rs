//! The cached claim statement and the DR fence splice.

use super::claim_sql::CLAIM_AGEING_MARKER;
use super::claim_sql::claim_task_query;
use uuid::Uuid;

/// One default claim statement with its binds (issue #1971).
///
/// `diesel::sql_query` marks every statement as unsafe to cache, so each
/// claim would parse and plan the statement again. This type pushes the same
/// SQL and binds, and lets diesel cache the statement by its text. The SQL
/// text is one of a few constant strings, so the cache stays small.
///
/// The claim returns a fixed column list. A migration that adds a column
/// therefore does not change the result type of the cached statement.
pub(super) struct CachedClaimQuery<'a> {
    pub(super) sql: &'static str,
    /// Priority ageing is on. The statement then starts with
    /// [`CLAIM_AGEING_MARKER`].
    pub(super) ageing: bool,
    pub(super) worker_id: &'a str,
    pub(super) queues: &'a [String],
    pub(super) worker_build_id: &'a str,
    pub(super) aging_secs: Option<i64>,
    pub(super) circuit_breaker_activities: &'a [String],
    pub(super) ineligible_activities: &'a [String],
    pub(super) fence: Option<(Vec<i32>, Vec<i64>)>,
    /// The named row of a by-id claim (issue #1312). It binds after the
    /// fence.
    pub(super) by_id: Option<Uuid>,
    /// The holder and the partition mask of an owned claim (issue #2252).
    /// They bind last.
    pub(super) owned: Option<(&'a str, Vec<u8>)>,
}

impl diesel::query_builder::QueryId for CachedClaimQuery<'_> {
    type QueryId = ();
    const HAS_STATIC_QUERY_ID: bool = false;
}

impl diesel::query_builder::Query for CachedClaimQuery<'_> {
    type SqlType = diesel::sql_types::Untyped;
}

/// Diesel runs only a marked statement type.
impl diesel::query_dsl::RunQueryDslSupport for CachedClaimQuery<'_> {}

impl diesel::query_builder::QueryFragment<diesel::pg::Pg> for CachedClaimQuery<'_> {
    fn walk_ast<'b>(
        &'b self,
        mut out: diesel::query_builder::AstPass<'_, 'b, diesel::pg::Pg>,
    ) -> diesel::QueryResult<()> {
        use diesel::sql_types::{Array, BigInt, Binary, Integer, Nullable, Text};
        if self.ageing {
            out.push_sql(CLAIM_AGEING_MARKER);
        }
        out.push_sql(self.sql);
        out.push_bind_param_value_only::<Text, _>(self.worker_id)?;
        out.push_bind_param_value_only::<Array<Text>, _>(self.queues)?;
        out.push_bind_param_value_only::<Text, _>(self.worker_build_id)?;
        out.push_bind_param_value_only::<Nullable<BigInt>, _>(&self.aging_secs)?;
        out.push_bind_param_value_only::<Array<Text>, _>(self.circuit_breaker_activities)?;
        out.push_bind_param_value_only::<Array<Text>, _>(self.ineligible_activities)?;
        if let Some((shards, generations)) = &self.fence {
            out.push_bind_param_value_only::<Array<Integer>, _>(shards)?;
            out.push_bind_param_value_only::<Array<BigInt>, _>(generations)?;
        }
        if let Some(task_id) = &self.by_id {
            out.push_bind_param_value_only::<diesel::sql_types::Uuid, _>(task_id)?;
        }
        if let Some((holder, mask)) = &self.owned {
            out.push_bind_param_value_only::<Text, _>(*holder)?;
            out.push_bind_param_value_only::<Binary, _>(mask)?;
        }
        Ok(())
    }
}

/// Resolve the cross-region DR fence binding for a claim (issue #954).
///
/// `Some((shard_id, generation))` when this process pinned a generation for the
/// shard this connection serves. `None`, the common case, when DR fencing was
/// never enabled. That keeps the unfenced claim path byte-for-byte unchanged.
pub(super) fn fence_binding(shard: Option<crate::types::ShardId>) -> Option<(Vec<i32>, Vec<i64>)> {
    use crate::replication::FenceRegistry;

    // One acquire load; short-circuits before any lock for every deployment
    // that has not opted in.
    if !FenceRegistry::is_enabled() {
        return None;
    }
    // One registry call, so the `UNENCODED` → default-shard rule lives in
    // `replication` alone and the hot path takes one read lock, not two.
    // A claim scan is not filtered by shard. On a database that several
    // logical shards share, it checks every pin colocated there (issue
    // #1823), so a bump of any of them stops it.
    let shard = shard.unwrap_or(crate::types::ShardId::UNENCODED);
    let bindings = FenceRegistry::claim_bindings(shard)?;
    Some(
        bindings
            .into_iter()
            .map(|(shard, generation)| (shard.as_i32(), generation.as_i64()))
            .unzip(),
    )
}

/// The claim query with the cross-region DR write-authority fence spliced in
/// (issue #954).
///
/// It is [`claim_task_query`] plus one `fence` CTE cross-joined into
/// `candidate`. A worker whose pinned generation no longer matches the
/// database selects **zero** candidates and cannot claim work. Binds
/// `$7` shard id and `$8` pinned generation after the `$1..$6` of the base
/// query.
///
/// # Why a splice rather than a second literal
///
/// The base query is ~130 lines of load-bearing SQL whose every gate is pinned
/// by a test. Copying it would fork those guarantees the first time either
/// copy is edited. Splicing derives the fenced form from the base. So the
/// pause gates, build routing, sticky/session pins and ordering are the *same*
/// text by construction. `fenced_claim_query_preserves_every_unfenced_gate`
/// asserts it.
///
/// # Why `MATERIALIZED`, and where the barrier actually comes from
///
/// `MATERIALIZED` makes the probe run exactly once per claim rather than being
/// inlined into the candidate scan's per-row predicate. It reads one page of a
/// one-row-per-shard table. On a generation mismatch the plan short-circuits
/// before it touches `harvest_task_queue` (measured: 7 buffers against 890 on
/// the matching path).
///
/// The probe is a **plain read**, deliberately not `SELECT ... FOR SHARE`. The
/// commit-order barrier comes from the `ACCESS SHARE` table lock that Postgres
/// takes for the read. [`crate::replication::bump_generation`] holds the
/// conflicting `ACCESS EXCLUSIVE` on the same table. So it cannot commit while
/// this claim transaction is open. A claim that starts afterwards reads the new
/// generation and matches nothing.
///
/// A shared *row* lock looks obvious but is wrong. There is exactly one row per
/// shard, and every claim in the fleet touches it. So two concurrent
/// `FOR SHARE` holders force a `MultiXactId`. That costs an
/// `XLOG_MULTIXACT_CREATE_ID` WAL record plus SLRU traffic per claim. It also
/// dirties the same 8 KB heap page fleet-wide on every claim. See
/// `bump_generation` for the full argument.
#[must_use]
pub fn claim_task_query_fenced() -> &'static str {
    static FENCED: std::sync::LazyLock<String> =
        std::sync::LazyLock::new(|| splice_dr_fence(claim_task_query(), "$7", "$8", 4));
    &FENCED
}

/// Splice the DR `fence` CTE into a claim query (issues #954, #1823).
///
/// `shard_bind` and `generation_bind` name the two new bind positions. The
/// single-row claim and the batched claim both use this splice. So one probe
/// text guards every claim path. `base` has `scans` candidate scans.
pub(super) fn splice_dr_fence(
    base: &str,
    shard_bind: &str,
    generation_bind: &str,
    scans: usize,
) -> String {
    // One row when every listed shard is at its pinned generation and the
    // database holds no other row, and none otherwise. The lists hold the
    // claim's shard and its colocated peers. A row this process did not pin
    // can be a shard that was fenced, so it fails closed.
    let fence_cte = format!(
        "WITH fence AS MATERIALIZED ( \
             SELECT 1 AS ok FROM harvest_shard_generation g \
             LEFT JOIN unnest({shard_bind}::int4[], {generation_bind}::int8[]) \
                 AS p(shard_id, generation) \
                 ON g.shard_id = p.shard_id AND g.generation = p.generation \
             HAVING count(*) = cardinality({shard_bind}::int4[]) \
                AND count(p.shard_id) = count(*) \
         ), "
    );
    #[expect(clippy::expect_used, reason = "every claim query is a constant")]
    let base = base
        .strip_prefix("WITH ")
        .expect("claim query starts with WITH");
    let spliced = format!("{fence_cte}{base}");

    // `CROSS JOIN worker_info ` appears once in the FROM list of each
    // candidate scan and of `seek_held`. Each one joins the fence. The count assertion turns an
    // edit that duplicates or renames the anchor into a panic at first use.
    // Without it, a claim could silently run unfenced.
    let anchor = "CROSS JOIN worker_info ";
    assert_eq!(
        spliced.matches(anchor).count(),
        scans,
        "claim query fence anchor must appear once per gated scan"
    );
    spliced.replace(anchor, "CROSS JOIN worker_info CROSS JOIN fence ")
}
