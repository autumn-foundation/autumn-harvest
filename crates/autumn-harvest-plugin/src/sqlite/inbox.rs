//! The inbox of the control database, for writes to a file that another
//! process or host drives.
#![allow(dead_code, clippy::unused_async, clippy::unused_async_trait_impl)]

use std::time::Duration;

use autumn_harvest_sqlite::{InboxOp, InboxOutcome};
use autumn_web::db::RuntimeConnection;
use autumn_web::fleet_layout::FleetDbKey;
use diesel_async::pooled_connection::deadpool::Pool;

use super::handle::HarvestSqlite;

/// The inbox on the control database.
pub struct Inbox {
    pool: Pool<RuntimeConnection>,
    keep: Duration,
}

impl Inbox {
    /// Create the inbox table, and return the inbox.
    pub async fn open(pool: Pool<RuntimeConnection>, keep: Duration) -> Result<Self, String> {
        Ok(Self { pool, keep })
    }

    /// Post `op` for the file `key`.
    pub async fn post(&self, _id: &str, _key: &FleetDbKey, _op: &InboxOp) -> Result<(), String> {
        Err("the inbox is not built".to_owned())
    }

    /// The outcome of the row `id`, once it is done.
    pub async fn outcome(&self, _id: &str) -> Result<Option<InboxOutcome>, String> {
        Err("the inbox is not built".to_owned())
    }

    /// Mark the row `id` done.
    pub async fn mark_done(
        &self,
        _id: &str,
        _outcome: &InboxOutcome,
        _epoch: u64,
    ) -> Result<bool, String> {
        Err("the inbox is not built".to_owned())
    }

    /// Apply the rows of the file `key`.
    pub async fn drain(&self, _file: &HarvestSqlite, _key: &FleetDbKey) -> Result<usize, String> {
        Err("the inbox is not built".to_owned())
    }
}

#[cfg(test)]
mod tests {
    // The `#[workflow]` macro needs an `async fn`.
    #![allow(clippy::unused_async)]

    use std::path::Path;
    use std::sync::Arc;

    use autumn_harvest::prelude::*;
    use autumn_harvest_sqlite::{SignalAnswer, SqliteRuntime};
    use serde_json::{Value, json};

    use super::super::driver::{Driver, Registry, Retention};
    use super::super::handle::Catalog;
    use super::*;

    #[workflow]
    async fn waits_for_go(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
        ctx.wait_for_signal("go")
            .await
            .map_err(|error| error.to_string())
    }

    fn control(dir: &Path) -> Pool<RuntimeConnection> {
        autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
            url: Some(format!("sqlite://{}", dir.join("control.db").display())),
            ..autumn_web::config::DatabaseConfig::default()
        })
        .expect("pool")
        .expect("a url gives a pool")
    }

    async fn inbox(dir: &Path) -> Inbox {
        Inbox::open(control(dir), Duration::from_secs(40))
            .await
            .expect("the inbox table")
    }

    fn registry() -> Registry {
        Registry {
            workflows: vec![waits_for_go_info()],
            ..Registry::empty()
        }
    }

    /// An ownership epoch for a fenced open. It admits each commit.
    struct EpochFence(u64);

    impl autumn_harvest_sqlite::fence::WriteFence for EpochFence {
        fn admits(&self) -> bool {
            true
        }

        fn epoch(&self) -> Option<u64> {
            Some(self.0)
        }
    }

    /// A handle and its driver on the file `path`, opened under `epoch`.
    fn file(path: &Path, epoch: u64) -> (HarvestSqlite, Driver) {
        let registry = registry();
        let runtime =
            Driver::open_fenced(path, &registry, false, Arc::new(EpochFence(epoch))).expect("open");
        let retention = Arc::new(Retention::new(&registry.retention));
        let driver = Driver::start(
            runtime,
            Duration::from_millis(20),
            Arc::clone(&retention),
            None,
        );
        let reader = autumn_harvest_sqlite::SqliteReader::open(path).expect("a reader");
        let harvest = HarvestSqlite::new(
            driver.sender.clone(),
            reader,
            path.to_path_buf(),
            Arc::new(Catalog::of(&registry)),
            retention,
            Arc::clone(&driver.hub),
        );
        (harvest, driver)
    }

    /// Start a run of `waits_for_go` and wait for its signal wait.
    async fn target(harvest: &HarvestSqlite) -> ExecutionId {
        harvest
            .run(|runtime: &mut SqliteRuntime| runtime.start_workflow("waits_for_go", json!(0)))
            .await
            .expect("the driver")
            .expect("a start")
    }

    /// The count of `SignalReceived` events of `exec`.
    async fn signals_of(harvest: &HarvestSqlite, exec: ExecutionId) -> usize {
        harvest
            .history(exec)
            .await
            .expect("history")
            .iter()
            .filter(|event| event.type_name() == "SignalReceived")
            .count()
    }

    /// Wait until `exec` holds a signal, or fail.
    async fn signalled(harvest: &HarvestSqlite, exec: ExecutionId) -> usize {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let count = signals_of(harvest, exec).await;
            if count > 0 {
                return count;
            }
            assert!(std::time::Instant::now() < deadline, "no signal");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn signal(target: ExecutionId) -> InboxOp {
        InboxOp::Signal {
            target,
            by_id: false,
            signal_name: "go".to_owned(),
            payload: json!("inbox"),
            key: "relay:caller:1".to_owned(),
        }
    }

    fn slot_key() -> FleetDbKey {
        FleetDbKey::slot(8192).expect("a slot")
    }

    /// A DONE write under an older epoch than the row changes nothing. A
    /// write under the same or a newer epoch wins. Twin of the wake rows,
    /// `an_older_epoch_never_overwrites_a_newer_one`.
    #[tokio::test]
    async fn an_older_epoch_never_overwrites_a_done_outcome() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = inbox(dir.path()).await;
        let op = InboxOp::Cancel {
            target: ExecutionId::new(),
        };
        inbox.post("row", &slot_key(), &op).await.expect("post");
        assert!(inbox.outcome("row").await.unwrap().is_none(), "pending");

        let delivered = InboxOutcome::Signal(SignalAnswer::Delivered);
        let failed = InboxOutcome::Signal(SignalAnswer::Failed("late".to_owned()));
        assert!(inbox.mark_done("row", &delivered, 5).await.unwrap());
        assert!(
            !inbox.mark_done("row", &failed, 3).await.unwrap(),
            "the old owner writes late, under epoch 3"
        );
        assert!(matches!(
            inbox.outcome("row").await.unwrap(),
            Some(InboxOutcome::Signal(SignalAnswer::Delivered))
        ));
        // A second post of the same row changes nothing.
        inbox.post("row", &slot_key(), &op).await.expect("post");
        assert!(matches!(
            inbox.outcome("row").await.unwrap(),
            Some(InboxOutcome::Signal(SignalAnswer::Delivered))
        ));
        assert!(inbox.mark_done("row", &failed, 6).await.unwrap());
        assert!(matches!(
            inbox.outcome("row").await.unwrap(),
            Some(InboxOutcome::Signal(SignalAnswer::Failed(_)))
        ));
    }

    /// The driver applies a row, and its process dies before the row is
    /// DONE. The next drain reads the applied set of the file. It marks the
    /// row DONE with the stored outcome and applies nothing again.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_crash_between_target_apply_and_source_record_delivers_once() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = inbox(dir.path()).await;
        let (harvest, driver) = file(&dir.path().join("slot.harvest.db"), 1);
        let exec = target(&harvest).await;
        let op = signal(exec);
        inbox.post("row", &slot_key(), &op).await.expect("post");
        // The apply commits, and the process dies before the DONE write.
        let applied = op.clone();
        let first = harvest
            .run(move |runtime: &mut SqliteRuntime| runtime.apply_inbox("row", &applied))
            .await
            .expect("the driver")
            .expect("the apply");
        assert!(matches!(
            first,
            InboxOutcome::Signal(SignalAnswer::Delivered)
        ));
        assert!(inbox.outcome("row").await.unwrap().is_none(), "not DONE");
        assert_eq!(signalled(&harvest, exec).await, 1);

        // The run ended, so a second delivery would fail. The drain reads
        // the stored outcome.
        assert_eq!(inbox.drain(&harvest, &slot_key()).await.expect("drain"), 1);
        assert!(matches!(
            inbox.outcome("row").await.unwrap(),
            Some(InboxOutcome::Signal(SignalAnswer::Delivered))
        ));
        assert_eq!(inbox.drain(&harvest, &slot_key()).await.expect("drain"), 0);
        assert_eq!(
            signals_of(&harvest, exec).await,
            1,
            "the signal landed once"
        );
        driver.shutdown().await;
    }

    /// A takeover restores a copy of the file that lacks an apply. The
    /// first drain under the new epoch re-applies the DONE row once. A
    /// second drain under that epoch re-applies nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_lost_apply_is_reapplied_by_the_next_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = inbox(dir.path()).await;
        let path = dir.path().join("slot.harvest.db");
        let copy = dir.path().join("copy.harvest.db");
        let (harvest, driver) = file(&path, 1);
        let exec = target(&harvest).await;
        let snapshot = rusqlite::Connection::open(&path).unwrap();
        snapshot
            .execute("VACUUM INTO ?1", [copy.display().to_string()])
            .unwrap();
        drop(snapshot);
        inbox
            .post("row", &slot_key(), &signal(exec))
            .await
            .expect("post");
        assert_eq!(inbox.drain(&harvest, &slot_key()).await.expect("drain"), 1);
        assert!(matches!(
            inbox.outcome("row").await.unwrap(),
            Some(InboxOutcome::Signal(SignalAnswer::Delivered))
        ));
        assert_eq!(signalled(&harvest, exec).await, 1);
        drop(harvest);
        driver.shutdown().await;

        // The new owner restores the older copy under epoch 2.
        std::fs::remove_file(&path).unwrap();
        std::fs::rename(&copy, &path).unwrap();
        let (harvest, driver) = file(&path, 2);
        assert_eq!(
            signals_of(&harvest, exec).await,
            0,
            "the copy lost the apply"
        );
        assert_eq!(inbox.drain(&harvest, &slot_key()).await.expect("drain"), 1);
        assert_eq!(signalled(&harvest, exec).await, 1);
        assert_eq!(inbox.drain(&harvest, &slot_key()).await.expect("drain"), 0);
        assert_eq!(
            signals_of(&harvest, exec).await,
            1,
            "the signal landed once"
        );
        driver.shutdown().await;
    }
}
