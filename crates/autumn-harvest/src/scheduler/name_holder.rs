//! Classification of the row that holds a workflow name, and release of a squatted name.

use jiff_diesel::ToDiesel;

use diesel::QueryDsl;
use diesel::{BoolExpressionMethods, ExpressionMethods};
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;

use crate::error::HarvestResult;
use crate::models::HarvestSchedule;

/// What the row currently holding a `workflow_name` means for the registration
/// that wants to claim it (issue #1157, defect 1/1b).
///
/// The reconciler used to look for a holder only among rows with
/// `dag_name IS NULL`. A holder with a non-NULL, non-matching `dag_name`
/// matched nothing. The resolver then handed back the `dag_name = D` row. The
/// next `UPDATE ... SET workflow_name = D` ran while another row still held
/// `D`. That `harvest_schedules_workflow_name_unique` violation re-issued
/// once per second, forever.
///
/// The classification turns on *who owns the contested name by right*, not on
/// whether a row's two names happen to differ.
/// [`DagInfo::as_workflow_schedule`](crate::info::DagInfo::as_workflow_schedule)
/// always sets `workflow_name == dag_name`. So a DAG registering under its own
/// name has a first claim to it. A row that squats that name while it answers
/// to a different `dag_name` is the shape issue #1157 reported, and it yields.
/// A row whose two names merely differ is **not** presumed corrupt (see
/// [`Self::Conflict`]). `WorkflowSchedule` has always exposed the two as
/// independent public fields, and earlier versions persisted them that way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WorkflowNameHolder {
    /// Nothing holds the name — the write is unobstructed.
    Vacant,
    /// A legacy workflow-only row (`dag_name IS NULL`). This is the documented
    /// upgrade shape. Merge its pause metadata into the DAG row and drop it.
    /// Or adopt it outright when no DAG row exists yet. Behaviour predates #1157.
    WorkflowOnly,
    /// An internally inconsistent row: non-NULL `dag_name` that differs from
    /// the `workflow_name` it holds. Registration cannot produce it, so it is
    /// corrupt. Release the name it squats. The row keeps its own identity,
    /// pause state and counters, and its rightful owner re-stamps it.
    Squatter,
    /// Another row holds the name and the registrant has no claim to it.
    /// Either a well-formed row answers to it, or the registrant does not own
    /// the name by right of its own `dag_name` (then *any* foreign holder).
    /// Refuse to write rather than flap the name between them at 1 Hz. Report
    /// both sides so an operator can rename one.
    Conflict,
}

/// The `dag_name` of the row currently holding a `workflow_name`, if any.
///
/// The caller resolves "the holder *is* the row we are about to write" by id
/// before classifying, so [`Self::OwnedBy`]/[`Self::Unowned`] here always
/// describe a *different* row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum NameHolder<'a> {
    /// No row holds the name.
    Absent,
    /// A row holds it with `dag_name IS NULL` (a legacy workflow-only row).
    Unowned,
    /// A row holds it and carries this non-NULL `dag_name`.
    OwnedBy(&'a str),
}

/// Classify the row holding `registering_workflow`, if any.
///
/// The gate on [`WorkflowNameHolder::Squatter`] is the load-bearing part.
/// `dag_name != workflow_name` is **not** by itself proof of corruption.
/// `WorkflowSchedule` exposes the two as independent public fields.
/// `validate_workflow_schedules` has never required them to agree. Earlier
/// versions persisted such rows, so an upgrading deployment can legitimately
/// hold them. The distinguisher is narrower: **does the registrant
/// own this `workflow_name` by right of its own `dag_name`?** Only then does a
/// foreign holder demonstrably squat a name that is not its own. That is
/// issue #1157's reported repro. A registrant that does not own the name by
/// right reconciles a free one. It reports a foreign holder as a named
/// [`WorkflowNameHolder::Conflict`]. So the repair path never manufactures a
/// victim by stripping a row it has no claim against.
pub(super) const fn classify_workflow_name_holder(
    registering_dag: &str,
    registering_workflow: &str,
    holder: NameHolder<'_>,
) -> WorkflowNameHolder {
    let owns_name_by_right = const_str_eq(registering_dag, registering_workflow);

    match holder {
        NameHolder::Absent => WorkflowNameHolder::Vacant,
        NameHolder::Unowned => WorkflowNameHolder::WorkflowOnly,
        // We own this name by right of our own `dag_name`, and the holder's own
        // `dag_name` disagrees with the name it holds: corrupt, release it.
        NameHolder::OwnedBy(dag)
            if owns_name_by_right && !const_str_eq(dag, registering_workflow) =>
        {
            WorkflowNameHolder::Squatter
        }
        // Either a well-formed row that legitimately answers to this name, or a
        // holder we have no claim against. Genuine collision either way.
        NameHolder::OwnedBy(_) => WorkflowNameHolder::Conflict,
    }
}

/// `const`-callable string equality (`str::eq` is not `const` on this MSRV).
pub(super) const fn const_str_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

/// Release a corrupt row's squat on `workflow_name` (issue #1157).
///
/// Sets `workflow_name = NULL` rather than deleting the row. The row's
/// identity is its `dag_name`. Nulling keeps its pause state, buffered runs,
/// `runs_started` and `next_run_at`, and its rightful owner's registration
/// re-stamps it in the same pass. `harvest_schedules_kind_check` still holds
/// because the row's `dag_name` is non-NULL by construction here.
///
/// **This is a compare-and-swap, not an id-keyed write, and that is
/// load-bearing.** The `WHERE` clause re-asserts the exact squatter condition.
/// The row still holds `contested_name`, and its own `dag_name` still is not
/// that name. `dag_name <> $1` also excludes a NULL
/// `dag_name`, which is the [`WorkflowNameHolder::WorkflowOnly`] shape and a
/// different arm entirely.
///
/// The public registration path deliberately takes no advisory lock (see
/// [`REGISTRATION_LOCK_KEY`]). A peer can correct the holder between the
/// resolver's read and this write. An id-only `UPDATE` then nulls a
/// `workflow_name` the holder has just legitimately claimed. The due list
/// requires `workflow_name IS NOT NULL`, so that schedule stops firing
/// *silently and permanently*. That trades a loud storm for a quiet outage,
/// the failure this change set exists to avoid. Returns whether the release
/// applied. `false` means the row changed underneath, and the caller must not
/// proceed as though the name were freed.
#[doc(hidden)]
pub async fn release_squatted_workflow_name(
    conn: &mut AsyncPgConnection,
    row: &HarvestSchedule,
    contested_name: &str,
) -> HarvestResult<bool> {
    use crate::schema::harvest_schedules::dsl;

    let released = diesel::update(dsl::harvest_schedules.find(row.id))
        .filter(
            dsl::workflow_name
                .eq(contested_name)
                .and(dsl::dag_name.ne(contested_name)),
        )
        .set((
            dsl::workflow_name.eq(Option::<String>::None),
            dsl::updated_at.eq(Timestamp::now().to_diesel()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?
        == 1;

    if released {
        tracing::warn!(
            schedule_id = %row.id,
            dag_name = ?row.dag_name,
            workflow_name = ?row.workflow_name,
            "harvest: releasing a workflow_name squatted by a schedule row whose \
             dag_name disagrees with it; the row keeps its own identity"
        );
    }
    Ok(released)
}
