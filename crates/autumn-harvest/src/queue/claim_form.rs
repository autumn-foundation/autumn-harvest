//! One step of the claim form chain, for tests and the batch claim.

use super::claim::ClaimFairness;
use super::claim_variants::WindowClaimRow;
use super::claim_variants::claim_query_for;
use super::claim_variants::lean_claim_query_for;
use super::claim_variants::window_claim_query_for;
use super::claim_window;
use super::dr_fence::CachedClaimQuery;
use super::owned_claim::owned_claim_query_for;
use super::task_type::TaskType;
use crate::decision_owner::OwnedClaim;
use crate::error::HarvestResult;
use crate::models::TaskQueueItem;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;

/// What one windowed claim form returned.
///
/// The lean form and the window form return the same columns, so one type
/// holds the step of each.
#[doc(hidden)]
#[derive(Debug)]
pub enum ClaimFormStep {
    /// The form claimed this row.
    Claimed(Box<TaskQueueItem>),
    /// The form claimed no row and left its flag clear.
    Empty,
    /// The form claimed no row and set its flag. The next form must run.
    Fallback,
}

impl ClaimFormStep {
    /// The step with no row, as the skip kernels read it.
    pub(super) const fn step(&self) -> claim_window::WindowStep {
        match self {
            Self::Claimed(_) => claim_window::WindowStep::Claimed,
            Self::Empty => claim_window::WindowStep::Empty,
            Self::Fallback => claim_window::WindowStep::Fallback,
        }
    }
}

/// Sends one windowed claim form and decodes its one row.
///
/// `query` holds the lean text or the window text. Both return the task
/// columns and the `claim_fallback` flag, so `WindowClaimRow` reads both.
pub(super) async fn claim_form_step(
    conn: &mut AsyncPgConnection,
    query: CachedClaimQuery<'_>,
) -> HarvestResult<ClaimFormStep> {
    let row: Option<WindowClaimRow> = query
        .load::<WindowClaimRow>(conn)
        .await
        .map_err(crate::error::database_error)?
        .into_iter()
        .next();
    let (task, fallback) = row.map_or((None, false), |r| (r.task, r.fallback));
    Ok(
        match (claim_window::window_step(task.is_some(), fallback), task) {
            (claim_window::WindowStep::Fallback, _) => ClaimFormStep::Fallback,
            (_, Some(task)) => ClaimFormStep::Claimed(Box::new(task)),
            (_, None) => ClaimFormStep::Empty,
        },
    )
}

/// The claim form that a test sends alone.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimFormProbe {
    /// [`lean_claim_query_for`].
    Lean,
    /// [`window_claim_query_for`].
    Window,
    /// The full statement: [`claim_query_for`] or [`owned_claim_query_for`].
    /// It has no flag, so its step is never [`ClaimFormStep::Fallback`].
    Full,
}

/// The variant and the binds of one windowed claim form, for a test.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct ClaimFormBinds<'a> {
    /// `$1`, the worker id.
    pub worker_id: &'a str,
    /// `$2`, the polled queues.
    pub queues: &'a [String],
    /// `$3`, the build id of the worker.
    pub worker_build_id: &'a str,
    /// `$5`, the activities that a circuit breaker tracks.
    pub circuit_breaker_activities: &'a [String],
    /// `$6`, the ineligible activities.
    pub ineligible_activities: &'a [String],
    /// The task kind of the text.
    pub kind: Option<TaskType>,
    /// The shards and the generations of the DR fence. `Some` picks the
    /// fenced text.
    pub fence: Option<(&'a [i32], &'a [i64])>,
    /// The holder and the partitions of an owned claim. `Some` picks the
    /// owned text.
    pub owned: Option<&'a OwnedClaim>,
}

/// Sends one claim form alone, for a test.
///
/// The statement goes through `CachedClaimQuery`, as a claim sends it. The
/// caller opens the transaction and sets the plan settings. Priority ageing
/// is off, because an ageing claim sends neither windowed form.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] when the statement fails.
#[doc(hidden)]
pub async fn claim_form_step_for_test(
    conn: &mut AsyncPgConnection,
    form: ClaimFormProbe,
    binds: ClaimFormBinds<'_>,
) -> HarvestResult<ClaimFormStep> {
    let (fenced, owned) = (binds.fence.is_some(), binds.owned.is_some());
    let sql = match form {
        ClaimFormProbe::Lean => lean_claim_query_for(binds.kind, fenced, owned),
        ClaimFormProbe::Window => window_claim_query_for(binds.kind, fenced, owned),
        ClaimFormProbe::Full if owned => {
            owned_claim_query_for(binds.kind, fenced, ClaimFairness::Off)
        }
        ClaimFormProbe::Full => claim_query_for(binds.kind, fenced, ClaimFairness::Off),
    };
    let query = CachedClaimQuery {
        sql,
        ageing: false,
        worker_id: binds.worker_id,
        queues: binds.queues,
        worker_build_id: binds.worker_build_id,
        aging_secs: None,
        circuit_breaker_activities: binds.circuit_breaker_activities,
        ineligible_activities: binds.ineligible_activities,
        fence: binds
            .fence
            .map(|(shards, generations)| (shards.to_vec(), generations.to_vec())),
        by_id: None,
        owned: binds.owned.map(|o| (o.holder.as_str(), o.mask())),
    };
    if form == ClaimFormProbe::Full {
        let rows: Vec<TaskQueueItem> = query
            .load(conn)
            .await
            .map_err(crate::error::database_error)?;
        return Ok(rows
            .into_iter()
            .next()
            .map_or(ClaimFormStep::Empty, |task| {
                ClaimFormStep::Claimed(Box::new(task))
            }));
    }
    claim_form_step(conn, query).await
}
