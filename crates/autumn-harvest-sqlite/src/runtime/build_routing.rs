//! The build routing state of the file of this runtime, and the build of
//! its worker. See [`build_routing`](crate::build_routing) for the rules.

use autumn_harvest::build_routing::{BuildCompatEntry, BuildPolicy};
use uuid::Uuid;

use crate::error::SqliteResult;
use crate::store;

use super::SqliteRuntime;

impl SqliteRuntime {
    /// Set the build id of the worker of this runtime. The default is
    /// empty.
    ///
    /// The inline claim and the decisions of this runtime then take only
    /// the runs that the build may run. These are a run with no build, a
    /// run of this build, and a run of a build that a compat pair names for
    /// it. A worker with no build runs no pinned run, as on Postgres. With a
    /// served queue list, the market takes each other run.
    pub fn set_worker_build(&mut self, build_id: impl Into<String>) {
        self.worker_build = build_id.into();
    }

    /// Whether the worker of this runtime may run a run with `config`.
    pub(super) fn runs_build_of(&self, config: &store::RunConfig) -> SqliteResult<bool> {
        crate::build_routing::eligible(&self.conn, &self.worker_build, config.assigned_build())
    }

    /// Set the base build of `queue_name`, as the Postgres
    /// `build_routing::set_build_policy_with_ramp_id` does. The call writes
    /// nothing to the history.
    ///
    /// # Errors
    ///
    /// - [`BuildRoutingConflict`](crate::SqliteError::BuildRoutingConflict)
    ///   for a keyed retry that a later write superseded.
    /// - A persistence error if the write fails.
    pub fn set_build_policy(
        &mut self,
        queue_name: &str,
        build_id: &str,
        deployment_name: Option<&str>,
        ramp_id: Uuid,
    ) -> SqliteResult<BuildPolicy> {
        let now = (self.now_fn)();
        crate::build_routing::set_policy(
            &mut self.conn,
            queue_name,
            build_id,
            deployment_name,
            ramp_id,
            now,
        )
    }

    /// Ramp `percent` of the new starts of `queue_name` to
    /// `target_build_id`, as the Postgres
    /// `build_routing::set_build_ramp_with_id` does.
    ///
    /// # Errors
    ///
    /// - [`InvalidPause`](crate::SqliteError::InvalidPause) for a percent
    ///   outside `0..=100`.
    /// - [`BuildRoutingConflict`](crate::SqliteError::BuildRoutingConflict)
    ///   when the queue has no base policy, or for a retired request.
    /// - A persistence error if the write fails.
    pub fn set_build_ramp(
        &mut self,
        queue_name: &str,
        target_build_id: &str,
        percent: i32,
        ramp_id: Uuid,
    ) -> SqliteResult<BuildPolicy> {
        let now = (self.now_fn)();
        crate::build_routing::set_ramp(
            &mut self.conn,
            queue_name,
            target_build_id,
            percent,
            ramp_id,
            now,
        )
    }

    /// Clear the ramp of `queue_name`, as the Postgres
    /// `build_routing::clear_build_ramp` does. `None` when the queue has no
    /// policy.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the write fails.
    pub fn clear_build_ramp(&mut self, queue_name: &str) -> SqliteResult<Option<BuildPolicy>> {
        let now = (self.now_fn)();
        crate::build_routing::clear_ramp(&mut self.conn, queue_name, now)
    }

    /// Clear the ramp of `queue_name` when it still ramps `base` to
    /// `target` at `step`. See [`crate::build_routing::abort_ramp`].
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the write fails.
    pub fn abort_build_ramp(
        &mut self,
        queue_name: &str,
        base: &str,
        target: &str,
        step: jiff::Timestamp,
    ) -> SqliteResult<bool> {
        let now = (self.now_fn)();
        crate::build_routing::abort_ramp(&mut self.conn, queue_name, base, target, step, now)
    }

    /// Declare that a worker of `build_id` may run the runs of
    /// `compatible_with`, as the Postgres `build_routing::declare_compat`
    /// does.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the write fails.
    pub fn declare_build_compat(
        &mut self,
        build_id: &str,
        compatible_with: &str,
    ) -> SqliteResult<BuildCompatEntry> {
        let now = (self.now_fn)();
        crate::build_routing::declare_compat(&self.conn, build_id, compatible_with, now)
    }

    /// Revoke a compat pair, as the Postgres `build_routing::revoke_compat`
    /// does. Returns `true` when a pair went.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the delete fails.
    pub fn revoke_build_compat(
        &mut self,
        build_id: &str,
        compatible_with: &str,
    ) -> SqliteResult<bool> {
        crate::build_routing::revoke_compat(&self.conn, build_id, compatible_with)
    }
}
