//! Shard rebalancing — migrating quiescent workflows across shards (issue #964).
//!
//! ## Why
//!
//! The sharding contract used to end at *"cross-shard rebalancing of existing
//! workflows is out of scope"*. The consequences compound. A new shard only
//! helps **new** starts. So a hot shard stays hot for as long as its residents
//! live, which is forever for a continue-as-new entity workflow. And a shard
//! can never be decommissioned. This module is the operator-initiated primitive
//! that fixes that, scoped to what the replay engine can actually prove.
//!
//! ## The shape
//!
//! ```text
//! copy ──▶ replay-verify ──▶ ONE atomic cutover commit ──▶ sealed source
//! ```
//!
//! The restriction to **quiescent** executions makes the rest tractable. It
//! turns a live distributed-migration problem into a copy-verify-cutover of an
//! *inert, append-only event log*. That is exactly the artifact Harvest's
//! replay engine exists to verify. So the design needs no catch-up phase,
//! which every online shard-move in the literature needs. With it go the
//! dual-write and the two-phase commit.
//!
//! ## The identity decision (issue #964 AC4)
//!
//! **A migrated execution keeps its `ExecutionId`.** The first two bytes no
//! longer mean "the shard this run lives on". They mean "the shard this run
//! **originated** on": its routing entry point, not its residence. No holder
//! of an id has to learn anything, because no id changed. These all keep
//! resolving structurally, not by enumeration: parents' recorded
//! `ChildWorkflowStarted.child_id`, stored handles, external signal/cancel
//! targets, webhooks and schedule lineage.
//!
//! Resolution is two-level:
//!
//! 1. **Origin-shard forwarding** — the sealed source row (`MIGRATED`) carries
//!    `migrated_to_shard`. An id-routed operation lands on the origin shard as
//!    it always did, finds the seal, and follows the pointer
//!    ([`resolve_execution_shard`]). Chains (A→B→C) are followed up to
//!    [`MAX_FORWARD_HOPS`] and then fail closed rather than loop.
//! 2. **Router-declared shard forwards** — for a shard that has been *removed*,
//!    `ShardRouter::with_shard_forwards` maps its id straight to the successor
//!    with no origin database involved.
//!
//! See `docs/plans/2026-09-02-shard-rebalancing.md` for the full design note
//! (AC4 requires one) and `docs/sharding.md` for the operator contract.
//!
//! ## Relationship to the append-only invariant
//!
//! Nothing here appends to, reorders, or rewrites `harvest_events`. The copy
//! `INSERT`s new rows on a **different** database and never touches a stored row
//! on the source. So shard rebalancing is **not** a fourth exception to the
//! `harvest_events` invariant in `CLAUDE.md`. It is an instance of it, and it
//! introduces **zero** new `WorkflowEvent` variants.

mod fingerprint;
mod forward_chain;
mod phase;
mod quiescence;

pub use fingerprint::{
    COPIED_EVENT_COLUMNS, COPIED_RELATIONS, SCHEMA_PARITY_RELATIONS, history_fingerprint,
    raw_history_fingerprint,
};
pub use forward_chain::{MAX_FORWARD_HOPS, MAX_RESUME_STEPS, resolve_forward_chain};
pub use phase::{MigrationAction, MigrationObservation, MigrationPhase, next_migration_action};
pub use quiescence::{Quiescence, QuiescenceBlocker, QuiescenceObservation, assess_quiescence};

#[cfg(feature = "db")]
pub use db::{
    MigrationBatchReport, MigrationOutcome, MigrationRecord, MigrationScanCursor, ResidentConn,
    SealReconciliationFailure, ShardMigrationCandidate, abort_migration, activate_target,
    assert_schema_parity, begin_migration, bind_to_shard, commit_cutover,
    conn_for_execution_forwarded, conn_for_execution_forwarded_with_shard, conn_for_live_shard,
    conn_for_shard, forward_of_held_row, list_migration_candidates, load_migration,
    migrate_execution, migrate_quiescent_executions, migrate_quiescent_executions_after,
    observe_quiescence, reconcile_migrated_seal_terminality, reconcile_migrated_seals,
    reconcile_migrated_seals_after, release_legal_hold_forwarded, residence_chain,
    resolve_execution_shard, resolve_execution_shard_holding, resolve_target_shard,
    resolve_target_shard_holding, resume_incomplete_migrations, resume_stalled_cutovers,
    set_legal_hold_forwarded, shard_of_held_row, stage_copy, verify_target_copy,
};

// This is `pub(crate)`, not part of the `pub use` block above (issue #1596).
// `forwarding_hop_conflict` itself is a plain `pub` function inside
// a private module, so this re-export is what actually bounds it to the
// crate. Only a crate-internal caller, such as
// `crate::execution::walk_retry_chain`, may reach it here.
#[cfg(feature = "db")]
pub(crate) use db::forwarding_hop_conflict;

/// Statement texts that a plan gate reads (issues #2424, #2367). They are not
/// an API.
#[cfg(feature = "db")]
#[doc(hidden)]
pub use db::{
    OBSERVE_SQL, QUIESCENCE_SQL, SIGNAL_REPEND_SQL, STAGED_CHILD_DELETES, STAGED_SIGNALS_SQL,
    STAGED_TASK_SQL, STAGED_TIMERS_SQL,
};

#[cfg(feature = "db")]
mod db;
