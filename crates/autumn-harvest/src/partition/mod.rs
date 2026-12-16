//! Opt-in native Postgres declarative partitioning for `harvest_events`
//! (issue #958).
//!
//! # The problem
//!
//! `harvest_events` is one append-only heap with a `BIGSERIAL` primary key.
//! Retention reclaims space through the `ON DELETE CASCADE` on
//! `harvest_workflow_executions`. Deleting an expired execution row deletes its
//! event rows one at a time. At sustained volume that is the classic Postgres
//! failure mode: millions of dead tuples per pass bloat the heap and every
//! index. The autovacuum pressure competes with the non-blocking task-claim
//! query and the append hot path. Dropping a partition is a metadata
//! operation: O(1), no dead tuples, no vacuum debt.
//!
//! # The partition key
//!
//! The key is **not** `harvest_events.timestamp`. Postgres requires the
//! partition key in every `UNIQUE` constraint. A `timestamp` key would turn
//! `UNIQUE (workflow_exec_id, event_id)` into `UNIQUE (workflow_exec_id,
//! event_id, timestamp)`. That silently destroys the per-execution id
//! uniqueness that *is* the engine's optimistic-concurrency detector.
//! `timestamp` is also caller-settable and back-datable by operator tooling,
//! so it is not a safe routing key.
//!
//! The key is a dedicated `cohort` column: the row's **append instant**,
//! floored to a fixed width by a plain column `DEFAULT`. Two properties follow.
//!
//! 1. `cohort` comes from a `DEFAULT`, never from a statement the engine
//!    issues. So `UNIQUE (workflow_exec_id, event_id, cohort)` still rejects
//!    exactly what the old constraint rejected: a second row for the same
//!    `(execution, event_id)`. The concurrency contract is preserved.
//! 2. **Past partitions are sealed.** A cohort's range is a window of wall
//!    clock that has already closed. The `DEFAULT` only produces a cohort at
//!    or after "now". So no future `INSERT` can route into a partition whose
//!    upper bound is in the past. Once the sweeper proves a closed partition
//!    holds no live execution's rows, nothing can race an append into it
//!    before the drop. The safety argument is structural, not a lock.
//!
//! ## Why a `DEFAULT` and not a trigger
//!
//! The first iteration of this module stamped `cohort` from the owning
//! execution's `created_at` in a `BEFORE INSERT` trigger. Every event of one
//! execution then landed in one partition. **Postgres forbids that.** Tuple
//! routing happens *before* row triggers fire. A trigger that changes the
//! partition key fails with `moving row to another partition during a BEFORE
//! FOR EACH ROW trigger is not supported`. Worse, it silently succeeds when
//! the pre-trigger and post-trigger destinations coincide, for example both
//! the `DEFAULT` partition. That looks like it works. The value must be present
//! before routing. For a column the engine's SQL never mentions, that means a
//! `DEFAULT`.
//!
//! That trades whole-execution cohesion for sealed partitions. Issue #958
//! anticipates exactly this trade ("an execution's events span time"). The
//! drop gate is exact about it.
//!
//! # The drop gate
//!
//! A closed partition is droppable when **no row in it belongs to a
//! still-existing execution**. Two tiers answer that:
//!
//! - **Fast path** — `NOT EXISTS (SELECT 1 FROM harvest_workflow_executions
//!   WHERE created_at < upper)`. An execution cannot have appended a row before
//!   it existed. If nothing predates the partition's upper bound, nothing that
//!   could own a row in it survives. One index probe. This is the steady
//!   state, because retention collects oldest-first.
//! - **Exact path** — only when the fast probe says "maybe". A bounded
//!   semi-join proves that no row in the partition has a live owner. It runs
//!   under a `statement_timeout`, so one huge partition cannot stall the tick.
//!
//! Legal holds (#747), per-type overrides (#737) and long-running executions
//! need **no special-casing at all**. Each keeps its execution row alive. That
//! keeps its rows owned, which blocks the drop. No second copy of the
//! retention policy can drift out of sync with the first.
//!
//! # What this costs, honestly
//!
//! - **No foreign key.** The partitioned layout drops
//!   `harvest_events_workflow_exec_id_fkey`. That FK's `ON DELETE CASCADE`
//!   *is* the delete storm being eliminated. A validate-only trigger restores
//!   its insert-time half. Both do a primary-key probe. The trigger takes no
//!   `FOR KEY SHARE` lock, so it costs less lock traffic than the FK trigger
//!   it replaces. The delete-time cascade is deliberately *not* restored.
//!   Deleting an execution leaves orphan event rows, and the sweeper is their
//!   garbage collector. Orphans are invisible to every read path in the
//!   engine. Each one filters by a `workflow_exec_id` the caller resolved.
//! - **Reads do not prune.** History reads filter on `workflow_exec_id`, not on
//!   `cohort`, so each one probes every partition's index. Keep the live
//!   partition count small: retention horizon ÷ cohort width, plus the
//!   lookahead window. `docs/partitioned-events.md` publishes the measured
//!   cost and the sizing rule.
//! - **A long-running execution pins the cohorts it wrote into.** Its
//!   siblings' rows in those cohorts are reclaimed late.
//!   [`SweepOptions::straggler_grace`] opts into a targeted orphan `DELETE` for
//!   that case. It is **off by default**, so the default configuration never
//!   issues a row-level delete against `harvest_events`.
//!
//! # Invisible to Diesel
//!
//! `cohort` is absent from [`crate::schema`] on purpose. Diesel always emits
//! explicit column lists. So no generated statement reads or writes a column
//! that Diesel does not know about. Every read and write SQL string is
//! byte-for-byte identical in both layouts. AC2 ("per-execution semantics are
//! byte-identical") therefore holds *by construction*, not by testing luck.

mod catalog;
mod cohort;
mod config;
mod constants;
mod create;
mod disable;
#[cfg(feature = "db")]
mod drain;
mod enable;
mod maintain;
mod plan;
mod plan_guards;
mod preflight;
#[cfg(feature = "db")]
mod reclaim;
mod sql;
#[cfg(feature = "db")]
mod sweep;
#[cfg(test)]
mod tests;

#[cfg(feature = "db")]
pub use catalog::detect_layout;
#[cfg(feature = "db")]
pub use catalog::list_partitions;
pub use cohort::cohort_start;
pub use cohort::parse_cohort_width;
pub use cohort::parse_partition_bound;
pub use cohort::partition_name;
pub use config::EnableMode;
pub use config::EnableOptions;
pub use config::EnableReport;
pub use config::EventLayout;
pub use config::PartitionInfo;
pub use config::SweepOptions;
pub use config::SweepOutcome;
pub use constants::CHANGED_REASON;
pub use constants::DEFAULT_COHORT_WIDTH_SECS;
pub use constants::DEFAULT_LOOKAHEAD_COHORTS;
pub use constants::DEFAULT_PARTITION;
pub use constants::EXPORT_BUSY_REASON;
pub use constants::EXPORT_CHECK_BUDGET_REASON;
pub use constants::EXPORT_FAILED_REASON;
pub use constants::EXPORT_REQUIRED_REASON;
pub use constants::LEGACY_PARTITION;
pub use constants::MAX_COHORT_WIDTH_SECS;
pub use constants::MIN_COHORT_WIDTH_SECS;
pub use constants::OWNED_REASON;
pub use constants::PARTITION_PREFIX;
pub use constants::RECHECK_REASON;
pub use constants::SCAN_BUDGET_REASON;
pub use constants::SWEEP_REASONS;
pub use constants::UNBOUNDED_REASON;
#[cfg(feature = "db")]
pub use create::ensure_cohort;
#[cfg(feature = "db")]
pub use create::ensure_partitions;
pub use create::is_deadlock;
pub use create::is_lock_timeout;
pub use create::is_statement_timeout;
pub use disable::DisableReport;
#[cfg(feature = "db")]
pub use disable::disable_partitioning;
#[cfg(feature = "db")]
pub use drain::DRAIN_MAX_COHORTS;
#[cfg(feature = "db")]
pub use drain::drain_default;
#[cfg(feature = "db")]
pub use drain::drain_default_bounded;
#[cfg(feature = "db")]
pub use enable::enable_partitioning;
pub use enable::enable_sql;
pub use maintain::MaintenanceOutcome;
#[cfg(feature = "db")]
pub use maintain::maintain;
#[cfg(feature = "db")]
pub use maintain::maintain_exporting;
#[cfg(feature = "db")]
pub use maintain::maintain_with_progress;
pub use plan::PlanStep;
pub use plan::migration_plan;
pub use plan::migration_plan_steps;
#[cfg(feature = "db")]
pub use preflight::constraint_backed_unique_indexes_on_partitioned_parent;
#[cfg(feature = "db")]
pub use preflight::dependent_views;
#[cfg(feature = "db")]
pub use preflight::explicitly_published_by;
#[cfg(feature = "db")]
pub use preflight::inbound_foreign_keys;
#[cfg(feature = "db")]
pub use preflight::incompatible_publications;
#[cfg(feature = "db")]
pub use preflight::operator_triggers;
#[cfg(feature = "db")]
pub use preflight::row_security_config;
#[cfg(feature = "db")]
pub use preflight::unique_indexes_missing_cohort;
#[cfg(feature = "db")]
pub use preflight::unreplayable_constraints;
pub use sql::cohort_function_sql;
#[cfg(feature = "db")]
pub(crate) use sql::exec;
#[cfg(feature = "db")]
pub use sql::exec_with_session_limits_off;
#[cfg(feature = "db")]
pub(crate) use sql::quote_ident;
#[cfg(feature = "db")]
pub use sweep::evaluate;
#[cfg(feature = "db")]
pub use sweep::sweep;
#[cfg(feature = "db")]
pub use sweep::sweep_exporting;
