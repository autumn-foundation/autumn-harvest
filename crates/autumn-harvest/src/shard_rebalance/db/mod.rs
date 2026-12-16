//! The database half of shard rebalancing.

/// The fork lineage of every open fork, as `lineage.source_ref` rows (issue
/// #2000). It starts at the source of each open fork. It then follows
/// `start_source_ref` up while the row is a fork, for at most 65 links. A
/// reset of a fork names the sealed fork as its source, but its marker
/// names the original source. So the walk must reach past the sealed
/// fork. A macro, so both predicates use one literal.
///
/// The partial index `idx_harvest_we_fork_source` serves the seed, so it
/// reads only fork rows. The step joins on the primary key. A reference
/// that is not a UUID ends the walk instead of failing the cast.
///
/// Retention reads the same open-fork predicate and link bound (issue
/// #2122). A `FAILED` fork with a dead letter is open, because a redrive
/// can reopen it.
macro_rules! live_fork_lineage_sql {
    () => {
        concat!(
            "WITH RECURSIVE lineage(source_ref, depth) AS ( \
            SELECT f.start_source_ref, 1 FROM harvest_workflow_executions f \
             WHERE f.start_source = 'fork' \
               AND ",
            crate::fork::open_fork_sql!(),
            " \
            UNION \
            SELECT p.start_source_ref, l.depth + 1 FROM lineage l \
              JOIN harvest_workflow_executions p ON p.id = CASE \
                WHEN l.source_ref ~* \
                  '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' \
                THEN l.source_ref::uuid END \
             WHERE p.start_source = 'fork' AND l.depth < ",
            crate::fork::max_stored_fork_links_sql!(),
            " \
         ) SELECT 1 FROM lineage l WHERE l.source_ref = e.id::text"
        )
    };
}

mod abort;
mod activate;
mod candidates;
mod conn;
mod cutover;
mod discard;
mod legal_hold;
mod migrate;
mod observe;
mod record;
mod resolve;
mod resume;
mod schema_parity;
mod seal;
mod stage;
mod target;
mod verify;

pub use abort::abort_migration;
pub use activate::activate_target;
pub use candidates::{MigrationScanCursor, ShardMigrationCandidate, list_migration_candidates};
pub use conn::{
    ResidentConn, bind_to_shard, conn_for_execution_forwarded,
    conn_for_execution_forwarded_with_shard, conn_for_live_shard, conn_for_shard,
};
pub use cutover::commit_cutover;
pub use discard::{
    SIGNAL_REPEND_SQL, STAGED_CHILD_DELETES, STAGED_SIGNALS_SQL, STAGED_TASK_SQL, STAGED_TIMERS_SQL,
};
pub use legal_hold::{release_legal_hold_forwarded, set_legal_hold_forwarded};
pub use migrate::{
    MigrationBatchReport, MigrationOutcome, migrate_execution, migrate_quiescent_executions,
    migrate_quiescent_executions_after,
};
pub use observe::{OBSERVE_SQL, QUIESCENCE_SQL, observe_quiescence};
pub use record::{MigrationRecord, begin_migration, load_migration};
pub use resolve::{
    forward_of_held_row, residence_chain, resolve_execution_shard, resolve_execution_shard_holding,
    resolve_target_shard_holding, shard_of_held_row,
};
pub use resume::{resume_incomplete_migrations, resume_stalled_cutovers};
pub use schema_parity::assert_schema_parity;
pub use seal::{
    SealReconciliationFailure, forwarding_hop_conflict, reconcile_migrated_seal_terminality,
    reconcile_migrated_seals, reconcile_migrated_seals_after,
};
pub use stage::stage_copy;
pub use target::resolve_target_shard;
pub use verify::verify_target_copy;
