//! The operator controls of the circuit breakers and the token buckets.
//!
//! The admin routes of the plugin call them, as the Postgres routes change
//! the breaker registry and `harvest_rate_limit_buckets`. A pacing change
//! moves each waiting first attempt of its bucket to now. So the next claim
//! gates it again at the new pacing, as the next Postgres poll does.

use std::sync::{Arc, OnceLock};

use autumn_harvest::circuit_breaker::{CircuitBreakerRegistry, CircuitSnapshot};

use crate::error::SqliteResult;
use crate::rate_limit_admin::{self, RatePacing};

impl super::SqliteRuntime {
    /// The circuit breakers of this runtime.
    ///
    /// A registration can build a new registry. So a caller reads this for
    /// each request and never keeps the `Arc`.
    #[must_use]
    pub fn circuit_breakers(&self) -> Arc<CircuitBreakerRegistry> {
        Arc::clone(&self.breakers)
    }

    /// Share the circuit breakers of `shared` with the other runtimes of
    /// this process.
    ///
    /// A Postgres worker process keeps one breaker registry for all of its
    /// shards. So a force, and each automatic trip, holds the activity on
    /// each shard of that process. The first runtime puts its own registry
    /// in `shared`. Each later runtime takes that registry, so a file that
    /// opens later sees each force and each trip too.
    ///
    /// Returns `false`, and keeps the own registry, when the policies of
    /// `shared` differ from the policies that this runtime registered.
    /// One registry cannot hold two policies for one activity.
    #[must_use]
    pub fn share_circuit_breakers(
        &mut self,
        shared: &OnceLock<Arc<CircuitBreakerRegistry>>,
    ) -> bool {
        let breakers = shared.get_or_init(|| Arc::clone(&self.breakers));
        if Arc::ptr_eq(breakers, &self.breakers) {
            return true;
        }
        let same = breakers.tracked_activity_names().len() == self.breaker_policies.len()
            && self
                .breaker_policies
                .iter()
                .all(|(name, policy)| breakers.policy(name) == Some(*policy));
        if same {
            self.breakers = Arc::clone(breakers);
        }
        same
    }

    /// Force the breaker of `activity` open, or clear a force and close it.
    ///
    /// A forced breaker holds the next claim of the activity. Returns the
    /// breaker after the change, or `None` when the activity declares no
    /// breaker.
    #[must_use]
    pub fn force_circuit(&self, activity: &str, open: bool) -> Option<CircuitSnapshot> {
        let breakers = &self.breakers;
        if !breakers.has_policy(activity) {
            return None;
        }
        let now = std::time::Instant::now();
        if open {
            breakers.force_open(activity, now);
        } else {
            breakers.force_close(activity);
        }
        breakers.snapshot(activity, now)
    }

    /// Set the permanent baseline of the bucket `key`, as the Postgres
    /// `POST /admin/rate-limits/{key}` route does.
    ///
    /// A start throttle key writes the throttle bucket. A new bucket starts
    /// full. A registration keeps the baseline.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
    /// write fails.
    pub fn set_rate_limit(&mut self, key: &str, refill_rate: f64, burst: f64) -> SqliteResult<()> {
        let now = (self.now_fn)().as_millisecond();
        let tx = self.conn.transaction()?;
        rate_limit_admin::set_baseline(&tx, key, (refill_rate, burst), now)?;
        rate_limit_admin::wake_waiting(&tx, key, now)?;
        tx.commit()?;
        Ok(())
    }

    /// Set the operator override of the activity bucket `key`.
    ///
    /// `declared` is the declared rate and burst. It seeds a bucket that
    /// does not exist yet. The route checks `pacing`, as on Postgres.
    /// Returns the stored rate and burst after the write.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
    /// write fails.
    pub fn set_rate_limit_override(
        &mut self,
        key: &str,
        declared: (f64, f64),
        pacing: RatePacing,
    ) -> SqliteResult<(f64, f64)> {
        let now = (self.now_fn)().as_millisecond();
        let tx = self.conn.transaction()?;
        let baseline = rate_limit_admin::set_override(&tx, key, declared, &pacing, now)?;
        rate_limit_admin::wake_waiting(&tx, key, now)?;
        tx.commit()?;
        Ok(baseline)
    }

    /// Clear the operator override of the activity bucket `key`.
    ///
    /// Returns the stored rate and burst, or `None` when the bucket does not
    /// exist.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
    /// write fails.
    pub fn clear_rate_limit_override(&mut self, key: &str) -> SqliteResult<Option<(f64, f64)>> {
        let now = (self.now_fn)().as_millisecond();
        let tx = self.conn.transaction()?;
        let baseline = rate_limit_admin::clear_override(&tx, key, now)?;
        rate_limit_admin::wake_waiting(&tx, key, now)?;
        tx.commit()?;
        Ok(baseline)
    }
}
