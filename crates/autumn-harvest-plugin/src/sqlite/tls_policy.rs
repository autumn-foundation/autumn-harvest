//! The TLS key exchange policy routes on SQLite.

use autumn_harvest::pq_tls::KxPolicy;
use autumn_harvest_sqlite::SqliteAuthStore;

/// The refresh of the stored policy in one process.
#[derive(Default)]
#[cfg_attr(not(test), allow(dead_code))]
pub(super) struct TlsPolicyRefresh;

#[cfg_attr(not(test), allow(dead_code))]
impl TlsPolicyRefresh {
    /// Read the stored row. Returns the policy to apply, or `None` to keep
    /// the policy that the process has.
    #[allow(
        clippy::unused_self,
        clippy::missing_const_for_fn,
        clippy::needless_pass_by_ref_mut
    )]
    pub(super) fn tick(&mut self, _store: &SqliteAuthStore, _config: KxPolicy) -> Option<KxPolicy> {
        None
    }
}

#[cfg(test)]
mod tests {
    use autumn_harvest::pq_tls::KxPolicy;
    use autumn_harvest_sqlite::{SqliteAuthStore, SqliteRuntime, tls_policy};

    use super::TlsPolicyRefresh;

    fn store(store: &SqliteAuthStore, policy: Option<&str>) {
        store
            .write_tx(|conn| tls_policy::store(conn, policy, "ops"))
            .expect("store");
    }

    /// A file where no operator stored a policy leaves the policy of the
    /// boot alone.
    #[test]
    fn a_fresh_file_leaves_the_boot_policy() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.harvest.db");
        let _runtime = SqliteRuntime::open(&path).unwrap();
        let auth = SqliteAuthStore::open(&path).unwrap();
        let mut refresh = TlsPolicyRefresh::default();
        assert_eq!(refresh.tick(&auth, KxPolicy::RequirePq), None);
    }

    /// Each stored change applies once. A reset gives the decision back to
    /// the config.
    #[test]
    fn a_stored_change_applies_at_the_next_tick() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.harvest.db");
        let _runtime = SqliteRuntime::open(&path).unwrap();
        let auth = SqliteAuthStore::open(&path).unwrap();
        let mut refresh = TlsPolicyRefresh::default();

        store(&auth, Some("require-pq"));
        assert_eq!(
            refresh.tick(&auth, KxPolicy::PreferHybrid),
            Some(KxPolicy::RequirePq)
        );
        assert_eq!(refresh.tick(&auth, KxPolicy::PreferHybrid), None);

        store(&auth, None);
        assert_eq!(
            refresh.tick(&auth, KxPolicy::PreferHybrid),
            Some(KxPolicy::PreferHybrid)
        );
    }

    /// An unreadable table keeps the last policy that the process read. An
    /// outage must never turn `require-pq` off.
    #[test]
    fn an_unreadable_table_keeps_the_last_policy() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.harvest.db");
        let _runtime = SqliteRuntime::open(&path).unwrap();
        let auth = SqliteAuthStore::open(&path).unwrap();
        let mut refresh = TlsPolicyRefresh::default();
        store(&auth, Some("require-pq"));
        assert_eq!(
            refresh.tick(&auth, KxPolicy::PreferHybrid),
            Some(KxPolicy::RequirePq)
        );

        let conn = autumn_harvest_sqlite::Connection::open(&path).unwrap();
        conn.execute_batch("DROP TABLE harvest_tls_policy").unwrap();
        assert_eq!(refresh.tick(&auth, KxPolicy::PreferHybrid), None);
    }
}
