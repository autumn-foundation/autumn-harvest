//! The worker list handler and the paused queue banner.

use super::DEFAULT_PAGE_SIZE;
use super::dead_letters::parse_shard_id_filter;
use super::forms::ShardWorkerResult;
use super::forms::WorkerListParams;
use super::forms::compute_fleet_stats;
use super::forms::determine_banner_state;
use super::forms::worker_sort_key;
use super::workers_render::render_workers_page;
use super::workflow_list::parse_limit_query_field;
use super::workflow_list::parse_page_query_field;
use super::workflow_list::parse_refresh_query_field;
use crate::api::HarvestApiState;
use crate::api::acquire_conn;
use crate::api::map_error;
use autumn_harvest::types::ShardId;
use autumn_harvest::workers::WorkerFilters;
use autumn_harvest::workers::WorkerHealth;
use autumn_harvest::workers::WorkerRow;
use autumn_harvest::workers::list_workers;
use autumn_web::error::AutumnError;
use autumn_web::extract::Query;
use autumn_web::reexports::axum;
use axum::Extension;
use maud::Markup;
use maud::html;

// ---------------------------------------------------------------------------
// Workers UI
// ---------------------------------------------------------------------------

pub(super) async fn list_workers_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Query(params): Query<WorkerListParams>,
) -> Result<Markup, AutumnError> {
    let stale_threshold = api_state.worker_stale_threshold();
    let pool = api_state.storage_pool().map_err(map_error)?;

    // Load all workers without status filter so fleet stats reflect true fleet
    // state regardless of the active UI filter.
    let shard_results = load_workers_from_shards(&pool, None, stale_threshold).await;

    // Issue #619: paused queues are the most likely explanation for idle
    // workers alongside a full queue, so surface them on the fleet page.
    let paused_queues = load_paused_queues_from_shards(&api_state).await;

    Ok(workers_page(&params, &shard_results, &paused_queues))
}

/// The workers page of the unfiltered worker rows of each shard.
///
/// Both backends build the page here. Each backend reads its own rows, and
/// this function applies the filters, the paging and the banner.
pub fn workers_page(
    params: &WorkerListParams,
    shard_results: &[ShardWorkerResult],
    paused_queues: &PausedQueueScan,
) -> Markup {
    // Issue: an unrecognized status/stale value used to `?`-abort the whole
    // page (bare 400, no HTML) before the filter form was ever rendered.
    // That discarded the build_id/shard filters the operator had already
    // entered. `parse_worker_status_filter`/`parse_worker_stale_filter`
    // instead degrade to "filter not applied". They hand back an error to
    // redisplay inline. So a bad value costs one field, not the page. This is
    // the same fix as `parse_started_bound` on the Workflows page (#1333).
    // The raw text is carried alongside the parsed value so pagination and
    // form resubmission do not silently drop it (#1378).
    let (status_filter, status_raw, status_error) =
        parse_worker_status_filter(params.status.as_deref());
    let (stale_only, stale_raw, stale_error) = parse_worker_stale_filter(params.stale.as_deref());
    // Same fix, applied to the numeric `shard` filter. `shard` was still
    // typed `Option<i32>` directly on the `Query<..>` extractor struct. A
    // non-numeric value aborted with a bare framework 400 before this
    // handler ever ran. That is one layer earlier than the page-abort bug
    // status/stale already fix, with no styled error at all.
    let (shard_filter, shard_raw, shard_error) =
        parse_shard_id_filter("shard", params.shard.as_deref());

    // Issue: `page`/`limit` were still typed `Option<i64>` directly on
    // `WorkerListParams` — the two fields left over after status/stale/shard
    // above got this same fix. A non-numeric value on either reaches this
    // struct through a hand-edited URL or a bookmarked link past the
    // current worker count. A pasted "Per page" value reaches it too. Any
    // of those failed axum's own query deserialization with a bare 400.
    // That happened before the filter form or any worker row rendered. It
    // discarded every other filter the operator had already entered. Same
    // fix as `parse_page_query_field`/`parse_limit_query_field` on the
    // Workflows page (#1540): degrade to a default and report the bad
    // value inline instead of aborting the page.
    let (limit, limit_raw, limit_error) =
        parse_limit_query_field(params.limit.as_deref(), DEFAULT_PAGE_SIZE);
    let (page, _page_raw, page_error) = parse_page_query_field(params.page.as_deref());

    // Same fix, `refresh` (issue #1604): reuses the DAG-detail page's own
    // `parse_refresh_query_field` (issue #1630).
    let (refresh, refresh_error) = parse_refresh_query_field(params.refresh.as_deref());
    let offset = page.saturating_mul(limit);

    let stats = compute_fleet_stats(shard_results);
    let banner_state = determine_banner_state(&stats);
    let is_multi_shard = shard_results.len() > 1;

    let mut all_workers: Vec<(ShardId, WorkerRow)> = shard_results
        .iter()
        .flat_map(|(shard_id, result)| {
            let shard_id = *shard_id;
            result
                .iter()
                .flat_map(move |rows| rows.iter().map(move |r| (shard_id, r.clone())))
        })
        .filter(|(shard_id, row)| {
            if shard_filter.is_some_and(|f| shard_id.as_i32() != f) {
                return false;
            }
            if let Some(sf) = status_filter
                && row.worker.status != sf
            {
                return false;
            }
            if stale_only && row.health != WorkerHealth::Stale {
                return false;
            }
            if let Some(ref bf) = params.build_id
                && !bf.is_empty()
                && row.worker.build_id != *bf
            {
                return false;
            }
            true
        })
        .collect();

    all_workers.sort_by(|(sa, a), (sb, b)| {
        sa.as_i32()
            .cmp(&sb.as_i32())
            .then_with(|| worker_sort_key(a).cmp(&worker_sort_key(b)))
    });

    let total_filtered = all_workers.len();
    let offset_usize = usize::try_from(offset).unwrap_or(usize::MAX);
    let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
    let has_next = total_filtered > offset_usize.saturating_add(limit_usize);
    let page_workers: Vec<(ShardId, WorkerRow)> = all_workers
        .into_iter()
        .skip(offset_usize)
        .take(limit_usize)
        .collect();

    let mut grouped: Vec<(ShardId, Vec<WorkerRow>)> = Vec::new();
    for (shard_id, row) in page_workers {
        match grouped.last_mut() {
            Some((sid, rows)) if *sid == shard_id => rows.push(row),
            _ => grouped.push((shard_id, vec![row])),
        }
    }

    let shard_errors: Vec<(ShardId, &str)> = shard_results
        .iter()
        .filter_map(|(shard_id, result)| result.as_ref().err().map(|e| (*shard_id, e.as_str())))
        .collect();

    let build_id_filter = params.build_id.as_deref().filter(|s| !s.is_empty());

    render_workers_page(
        &stats,
        banner_state,
        paused_queues,
        &grouped,
        &shard_errors,
        is_multi_shard,
        page,
        limit,
        has_next,
        status_filter,
        &status_raw,
        status_error.as_deref(),
        &shard_raw,
        shard_error.as_deref(),
        stale_only,
        &stale_raw,
        stale_error.as_deref(),
        build_id_filter,
        refresh,
        refresh_error.as_deref(),
        &limit_raw,
        limit_error.as_deref(),
        page_error.as_deref(),
    )
}

/// Parses the Workers page's `status` filter from a raw query-string value.
/// Returns `(parsed, raw_display, error)`. On success `error` is `None`. On
/// an unrecognized value `parsed` is `None`, so the filter is not applied.
/// `error` then carries a message to render next to the field. So a bad
/// value drops one filter instead of the whole page (see `list_workers_ui`).
/// `raw_display` echoes the operator's exact trimmed input in both cases.
/// On success this is a no-op, since the only valid inputs are the canonical
/// labels modulo case. The caller carries it through pagination and
/// resubmission (#1378). Without it, a bad value's error vanished on the
/// next Next/Previous click or Apply resubmit. The `<select>` and the
/// pagination query string were both built from the already-`None`d parsed
/// value. That silently discarded the operator's input. The intent is to
/// persist the error "until resolved".
pub(super) fn parse_worker_status_filter(
    raw: Option<&str>,
) -> (Option<&'static str>, String, Option<String>) {
    let Some(trimmed) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return (None, String::new(), None);
    };
    match trimmed.to_lowercase().as_str() {
        "active" => (Some("Active"), trimmed.to_string(), None),
        "draining" => (Some("Draining"), trimmed.to_string(), None),
        "stopped" => (Some("Stopped"), trimmed.to_string(), None),
        other => (
            None,
            trimmed.to_string(),
            Some(format!(
                "Unknown status '{other}'; expected Active, Draining, or Stopped. Filter not applied."
            )),
        ),
    }
}

/// Parses the Workers page's `stale` filter from a raw query-string value.
/// Returns `(parsed, raw_display, error)` with the same "filter not
/// applied, raw input carried through, error redisplayed inline" contract
/// as [`parse_worker_status_filter`].
pub(super) fn parse_worker_stale_filter(raw: Option<&str>) -> (bool, String, Option<String>) {
    let Some(trimmed) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return (false, String::new(), None);
    };
    match trimmed {
        "false" => (false, trimmed.to_string(), None),
        "true" => (true, trimmed.to_string(), None),
        other => (
            false,
            trimmed.to_string(),
            Some(format!(
                "Unknown stale value '{other}'; expected 'true' or 'false'. Filter not applied."
            )),
        ),
    }
}

/// A paused queue as rendered on the Workers page, merged across shards.
///
/// Issue #619: an operator queue pause is the most likely explanation for
/// "workers are idle but the queue is full". So it shows on the fleet page an
/// operator lands on during exactly that incident.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PausedQueueBannerRow {
    pub queue_name: String,
    pub reason: String,
    pub paused_by: String,
    pub paused_at: jiff::Timestamp,
    pub scope_shard_id: Option<i32>,
    pub held_task_count: i64,
    /// False when the shards holding this queue disagree on
    /// `(reason, paused_by, scope_shard_id)`. The displayed provenance then
    /// describes only part of the fleet, and the banner says so.
    pub provenance_uniform: bool,
    /// What the hold **actually** covers: the shards that hold it versus the
    /// expected shard set. The stored `scope_shard_id` records only the intent
    /// of the request that wrote each row.
    pub coverage: autumn_harvest::queue_pause::PauseCoverage,
}

/// Outcome of the Workers-page paused-queue scan: the merged banner rows plus
/// the shards whose pause state could not be read at all.
///
/// Issue #619: a shard whose connection or pause read fails contributes
/// **no rows**, which looks the same as "that shard is not holding
/// anything". For *coverage classification* that is the safe reading (a
/// not-holding shard makes the hold `partial_fleet`, i.e. possibly still
/// dispatching). For *presence* it is not safe at all. A hold that exists
/// **only** on an unread shard vanishes from the banner entirely. An
/// operator investigating idle workers then sees a clean page and looks
/// elsewhere, while dispatch is in fact held. The failed shard ids are
/// therefore carried alongside the rows and rendered as a warning even when
/// `rows` is empty.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PausedQueueScan {
    pub rows: Vec<PausedQueueBannerRow>,
    /// Shards whose pause state is **unknown**, not "not paused". Sorted.
    pub unreadable_shards: Vec<i32>,
}

/// Merge per-shard paused-queue rows into one banner row per queue name.
///
/// Held counts are summed across shards. The top-level provenance is the
/// **earliest** hold, the one an operator reasons about ("how long has this
/// been held?"). Shard id breaks a tie, so the choice never depends on
/// fan-out order. Rows are sorted by queue name so the banner is stable
/// across refreshes.
///
/// The shards' rows are **not** guaranteed to agree. `pause_queue` is
/// idempotent and preserves the *original* reason and operator on a re-pause.
/// The `shard_id` parameter explicitly supports holding the same queue on
/// two shards separately. Summing every shard's held tasks under one shard's
/// reason would then tell the operator an untrue story for part of the fleet.
/// So `provenance_uniform` records the disagreement and
/// `render_paused_queues_banner` marks it visibly.
///
/// The uniformity rule is identical to the one `GET /admin/queues/paused` uses
/// (`api::merge_paused_queue_rows`). It compares
/// `(reason, paused_by, scope_shard_id)` and deliberately **not** `paused_at`,
/// since each shard stamps its own `NOW()`. So the two surfaces can never
/// disagree about whether a hold is uniform.
///
/// The rendered **scope** also comes from real coverage, not the stored
/// `scope_shard_id`, via the shared
/// [`autumn_harvest::queue_pause::classify_pause_coverage`]. A fleet-wide pause
/// that only reached some shards persists `scope_shard_id = NULL` on the shards
/// it reached and no row on the ones it missed. Labelling it "fleet-wide"
/// would tell an operator the fleet is held while part of it keeps dispatching
/// (issue #619).
pub fn merge_paused_queue_banner_rows(
    per_shard: Vec<(i32, autumn_harvest::queue_pause::PausedQueue)>,
    expected_shards: &[i32],
) -> Vec<PausedQueueBannerRow> {
    let mut by_queue: std::collections::BTreeMap<
        String,
        Vec<(i32, autumn_harvest::queue_pause::PausedQueue)>,
    > = std::collections::BTreeMap::new();
    for (shard_id, row) in per_shard {
        by_queue
            .entry(row.queue_name.clone())
            .or_default()
            .push((shard_id, row));
    }

    by_queue
        .into_values()
        .map(|shard_rows| {
            #[expect(clippy::expect_used, reason = "each group has at least one row")]
            let earliest = shard_rows
                .iter()
                .min_by_key(|(shard_id, row)| (row.paused_at, *shard_id))
                .map(|(_, row)| row)
                .expect("group is non-empty by construction");
            let provenance_uniform = shard_rows.iter().all(|(_, row)| {
                row.reason == earliest.reason
                    && row.paused_by == earliest.paused_by
                    && row.scope_shard_id == earliest.scope_shard_id
            });
            let holding: Vec<i32> = shard_rows.iter().map(|(shard_id, _)| *shard_id).collect();
            let scopes: Vec<Option<i32>> = shard_rows
                .iter()
                .map(|(_, row)| row.scope_shard_id)
                .collect();
            PausedQueueBannerRow {
                queue_name: earliest.queue_name.clone(),
                reason: earliest.reason.clone(),
                paused_by: earliest.paused_by.clone(),
                paused_at: earliest.paused_at,
                scope_shard_id: earliest.scope_shard_id,
                held_task_count: shard_rows.iter().map(|(_, row)| row.held_task_count).sum(),
                provenance_uniform,
                coverage: autumn_harvest::queue_pause::classify_pause_coverage(
                    &holding,
                    &scopes,
                    expected_shards,
                ),
            }
        })
        .collect()
}

/// Render the paused-queues banner (issue #619). Empty when nothing is paused
/// **and** every shard's pause state was readable, so a healthy fleet page is
/// byte-identical to before.
///
/// A row whose shards disagree on provenance is marked "mixed across shards".
/// It never silently attributes the fleet-wide held total to one shard's
/// reason and operator. See [`merge_paused_queue_banner_rows`].
///
/// `unreadable_shards` renders its own warning **even when `rows` is empty**.
/// An unread shard's pause state is unknown. An absent banner would read as
/// "nothing is held" on the page an operator lands on when investigating
/// idle workers. See [`PausedQueueScan`].
pub fn render_paused_queues_banner(
    rows: &[PausedQueueBannerRow],
    unreadable_shards: &[i32],
) -> Markup {
    if rows.is_empty() && unreadable_shards.is_empty() {
        return html! {};
    }
    let unreadable_list = unreadable_shards
        .iter()
        .map(i32::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let held_total: i64 = rows.iter().map(|r| r.held_task_count).sum();
    let mixed = rows.iter().filter(|r| !r.provenance_uniform).count();
    // A fleet-wide hold that did not reach every shard leaves part of the fleet
    // dispatching into the outage the operator is trying to hold back. That is
    // the most important thing to say on this banner (issue #619).
    let incomplete = rows
        .iter()
        .filter(|r| r.coverage.is_incomplete_fleet())
        .count();
    html! {
        // Rendered FIRST and unconditionally on a read failure. If this is the
        // only thing on the banner, the honest answer is "we do not know whether
        // dispatch is held". An absent banner would imply a clean page instead.
        @if !unreadable_shards.is_empty() {
            div.banner.Degraded {
                strong { "Queue pause state incomplete" }
                " — could not read shard(s) " (unreadable_list) ". "
                "A hold that exists only on an unread shard is MISSING from this \
                 banner, and a hold shown below may cover more shards than its \
                 Scope column says. Check GET /admin/queues/paused before \
                 concluding dispatch is flowing."
            }
        }
        @if !rows.is_empty() {
            div.banner.Degraded {
                strong { "Queue dispatch paused" }
                " — "
                (rows.len()) " queue(s) held | " (held_total) " task(s) waiting"
                @if incomplete > 0 {
                    " | " (incomplete) " only PARTIALLY applied — some shards are \
                           still dispatching; re-issue the pause"
                }
                @if mixed > 0 {
                    " | " (mixed) " with mixed provenance across shards \
                           (see GET /admin/queues/paused for the per-shard holds)"
                }
            }
            table {
                thead {
                    tr {
                        th { "Queue" }
                        th { "Scope" }
                        th { "Held tasks" }
                        th { "Paused at" }
                        th { "By" }
                        th { "Reason" }
                    }
                }
                tbody {
                    @for row in rows {
                        tr {
                            td { code { (row.queue_name) } }
                            td {
                                // Real coverage, not the stored intent: a
                                // fleet-wide request that missed a shard must not
                                // read "fleet-wide".
                                (row.coverage.label())
                                @if let Some(shard) = row.scope_shard_id {
                                    " (shard " (shard) ")"
                                }
                            }
                            td { (row.held_task_count) }
                            td { (autumn_harvest::time::rfc3339(row.paused_at)) }
                            td {
                                (row.paused_by)
                                @if !row.provenance_uniform { " (mixed across shards)" }
                            }
                            td {
                                (row.reason)
                                @if !row.provenance_uniform { " (mixed across shards)" }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Load paused queues across every shard for the Workers-page banner.
///
/// Best-effort: an unreachable shard never fails the page. The banner is a
/// diagnostic aid, never a gate on rendering the fleet. It is **not** silent
/// about it either. The failed shard ids come back in
/// [`PausedQueueScan::unreadable_shards`] and render as their own warning.
/// Otherwise a hold that exists only on an unread shard is invisible here
/// (issue #619).
///
/// The **expected** shard set (pools plus every shard the router knows about)
/// comes from `api_state`, identical to `GET /admin/queues/paused`. So a
/// partially-applied fleet-wide hold is labelled the same way on both surfaces.
/// An unread shard counts as not-holding for *coverage*. That is the safe
/// direction, because it may still be dispatching. The warning tells the
/// operator the shown `Scope` could understate the real coverage.
async fn load_paused_queues_from_shards(api_state: &HarvestApiState) -> PausedQueueScan {
    let pools = crate::shard_fanout::pools_by_shard(api_state);
    let expected_set = crate::shard_fanout::expected_shards(api_state, &pools);

    // Fan out over the EXPECTED shard set, not just `pool.iter_shards()`.
    //
    // `expected_shards` deliberately includes a shard the router advertises but
    // this process has no pool for yet (mid a shard-add rollout). Iterating
    // only the pools would give such a shard no future, so it could never
    // enter `unreadable_shards`. If it is the ONLY shard holding a queue, the
    // Workers page would again render no pause warning at all. That is
    // the same presence-vs-coverage gap the unreadable-shard warning exists to
    // close, reached through a missing pool instead of a failing read.
    //
    // Resolution goes through the API's own `resolve_expected_shard_pools`
    // (one shared function, not a second copy of the rule). So a poolless
    // shard maps to `None` and is reported. It is never silently resolved
    // through `ShardedDbPool::pool_for`'s default-shard fallback. That would
    // query the DEFAULT shard's database in its place and let coverage read
    // `fleet`.
    let expected: Vec<i32> = expected_set.iter().copied().collect();
    let resolved = crate::api::resolve_expected_shard_pools(&expected_set, &pools);
    scan_paused_queues(resolved, &expected).await
}

/// Read the pause table on each resolved shard and fold the outcomes into a
/// [`PausedQueueScan`].
///
/// Split out from [`load_paused_queues_from_shards`] so the reporting half is
/// directly testable. Reaching a poolless-but-expected shard through
/// `api_state` requires an installed runtime with a widened router. The rule
/// under test, *a `None` pool is reported, never dropped*, needs neither. Its
/// counterpart is that a router-known poolless shard resolves to `None`, not
/// a default-fallback pool. The API side guards that in
/// `resolve_expected_shard_pools_flags_poolless_shard_not_default_fallback`.
///
/// `expected` is the same shard set `resolved` was built from, threaded through
/// for the coverage calculation in [`merge_paused_queue_banner_rows`].
pub(super) async fn scan_paused_queues(
    resolved: Vec<(i32, Option<&autumn_harvest::worker::DbPool>)>,
    expected: &[i32],
) -> PausedQueueScan {
    let futs: Vec<_> = resolved
        .into_iter()
        .map(|(shard, maybe_pool)| async move {
            // No pool for a shard the router advertises: unread, not "holding
            // nothing". Dropping it here is exactly the invisible-hold bug.
            let Some(shard_pool) = maybe_pool else {
                return Err(shard);
            };
            let read = async {
                let mut conn = acquire_conn(shard_pool).await.ok()?;
                autumn_harvest::queue_pause::list_paused_queues(&mut conn)
                    .await
                    .ok()
            }
            .await;
            // Err(shard) carries WHICH shard failed, so the banner can say so
            // instead of silently reporting it as holding nothing.
            read.map_or(Err(shard), |rows| {
                Ok(rows.into_iter().map(|row| (shard, row)).collect::<Vec<_>>())
            })
        })
        .collect();
    let mut per_shard: Vec<(i32, autumn_harvest::queue_pause::PausedQueue)> = Vec::new();
    let mut unreadable_shards: Vec<i32> = Vec::new();
    for outcome in futures::future::join_all(futs).await {
        match outcome {
            Ok(rows) => per_shard.extend(rows),
            Err(shard) => unreadable_shards.push(shard),
        }
    }
    unreadable_shards.sort_unstable();
    PausedQueueScan {
        rows: merge_paused_queue_banner_rows(per_shard, expected),
        unreadable_shards,
    }
}

async fn load_workers_from_shards(
    pool: &crate::HarvestDbPool,
    status_filter: Option<&str>,
    stale_threshold: std::time::Duration,
) -> Vec<ShardWorkerResult> {
    let futs: Vec<_> = pool
        .iter_shards()
        .map(|(shard_id, shard_pool)| {
            let unlimited = WorkerFilters {
                limit: i64::MAX,
                status: status_filter.map(str::to_string),
                ..WorkerFilters::new()
            };
            async move {
                let result = async {
                    let mut conn = acquire_conn(shard_pool).await.map_err(|e| e.to_string())?;
                    list_workers(&mut conn, &unlimited, stale_threshold)
                        .await
                        .map_err(|e| e.to_string())
                }
                .await;
                (shard_id, result)
            }
        })
        .collect();
    futures::future::join_all(futs).await
}
