//! The write ledger export of a SQLite app (issue #3074).
//!
//! It is the twin of the Postgres stream that the audit checker runs. The
//! claim and the apply are writes, so each one runs on the driver task, in
//! turn with every other write. The delivery runs on this task. The driver
//! then stays free while the sink answers.
//!
//! Each file draws a random shard once, when it is created, and has its own
//! seq. So a file that a fleet creates again never repeats a record key.
//! The control file streams as `harvest_write_ledger`. Each fleet tenant
//! file streams under its own stream id, so a receiver never mixes two
//! files.

use std::time::Duration;

use autumn_harvest::audit_export::ExportOutcome;
use autumn_harvest::write_ledger::{
    LedgerClaim, LedgerCode, WRITE_LEDGER_STREAM, WriteLedgerExport,
};
use autumn_harvest_sqlite::deliver_write_ledger_claim;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::handle::HarvestSqlite;

/// What one turn of the pump did.
#[derive(Debug, PartialEq, Eq)]
enum Turn {
    /// The sink acknowledged this many records.
    Sent(usize),
    /// Nothing was due, or the turn failed. The pump waits one interval.
    Idle,
    /// The stop token fired, or the driver is gone.
    Stopped,
}

/// The end of a delivery.
enum Delivery {
    /// The sink answered, or the delivery bound ran out.
    Done(ExportOutcome),
    /// The stop token fired first.
    Stopped,
}

/// Start the pump of the control file, if its switch has an export.
///
/// It reads the export from the runtime, so the pump and the driver use
/// one switch. Returns `None` with no export: no task runs and no query is
/// sent.
pub(super) async fn start(
    harvest: &HarvestSqlite,
    every: Duration,
) -> Option<(CancellationToken, JoinHandle<()>)> {
    let export = harvest
        .run(|runtime| runtime.write_ledger_export())
        .await
        .ok()
        .flatten()?;
    let stop = CancellationToken::new();
    let task = spawn(harvest.clone(), export, every, stop.clone());
    Some((stop, task))
}

/// Spawn the pump of `harvest` until `stop` fires.
pub(super) fn spawn(
    harvest: HarvestSqlite,
    export: WriteLedgerExport,
    every: Duration,
    stop: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(pump(harvest, export, every, stop))
}

/// The stream id of the file of a fleet tenant: the ledger stream, then
/// the name of the key, such as `harvest_write_ledger:tenant:acme`.
///
/// Each file has its own seq from 1, so each needs its own stream id.
/// Returns `None` when the id is longer than a code: a tenant id over 36
/// bytes. That file records its ledger, but no pump streams it.
pub(super) fn tenant_stream(key_name: &str) -> Option<LedgerCode> {
    LedgerCode::new(&format!("{WRITE_LEDGER_STREAM}:{key_name}")).ok()
}

/// Stream every due batch of `harvest` now, then return.
///
/// A fleet wake calls it after the driver settles and before the fleet
/// closes the tenant. A closed file runs no pump, so rows that the woken
/// drive wrote would otherwise wait for the next open. It returns at once
/// with no export. A failed claim, a failed delivery or a backoff ends it.
pub(super) async fn drain(harvest: &HarvestSqlite) {
    let Ok(Some(export)) = harvest.run(|runtime| runtime.write_ledger_export()).await else {
        return;
    };
    let stop = CancellationToken::new();
    while let Turn::Sent(sent) = turn(harvest, &export, &stop).await {
        if sent == 0 {
            return;
        }
    }
}

/// Run turns until the stop token fires or the driver stops.
async fn pump(
    harvest: HarvestSqlite,
    export: WriteLedgerExport,
    every: Duration,
    stop: CancellationToken,
) {
    loop {
        match turn(&harvest, &export, &stop).await {
            Turn::Stopped => return,
            // A batch went out, so more rows can be due. Claim again now.
            Turn::Sent(sent) if sent > 0 => {
                tokio::task::yield_now().await;
                continue;
            }
            Turn::Sent(_) | Turn::Idle => {}
        }
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(every) => {}
        }
    }
}

/// Claim, deliver and apply one batch.
async fn turn(
    harvest: &HarvestSqlite,
    export: &WriteLedgerExport,
    stop: &CancellationToken,
) -> Turn {
    let claim = match harvest
        .run(|runtime| runtime.claim_write_ledger_export())
        .await
    {
        Err(_) => return Turn::Stopped,
        Ok(Err(error)) => {
            tracing::warn!(%error, "the write ledger claim failed; the pump waits one interval");
            return Turn::Idle;
        }
        Ok(Ok(None)) => return Turn::Idle,
        Ok(Ok(Some(claim))) => claim,
    };
    match deliver(export, &claim, stop).await {
        Delivery::Done(outcome) => apply(harvest, claim, outcome).await,
        Delivery::Stopped => {
            // The release ends the lease, so the next boot sends the same
            // rows at once. A failed release costs one lease of delay.
            if let Ok(Err(error)) = harvest
                .run(move |runtime| runtime.release_write_ledger_export(&claim))
                .await
            {
                tracing::warn!(%error, "the write ledger claim was not released");
            }
            Turn::Stopped
        }
    }
}

/// Deliver `claim`, or stop first.
async fn deliver(
    export: &WriteLedgerExport,
    claim: &LedgerClaim,
    stop: &CancellationToken,
) -> Delivery {
    tokio::select! {
        () = stop.cancelled() => Delivery::Stopped,
        outcome = deliver_write_ledger_claim(export, claim) => Delivery::Done(outcome),
    }
}

/// Apply `outcome` on the driver. The apply is guarded on the epoch of the
/// claim, so a late apply moves nothing.
async fn apply(harvest: &HarvestSqlite, claim: LedgerClaim, outcome: ExportOutcome) -> Turn {
    match harvest
        .run(move |runtime| runtime.apply_write_ledger_export(&claim, &outcome))
        .await
    {
        Err(_) => Turn::Stopped,
        Ok(Ok(sent)) => Turn::Sent(sent),
        Ok(Err(error)) => {
            tracing::warn!(%error, "the write ledger apply failed; the batch goes again");
            Turn::Idle
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use autumn_harvest::audit_chain::AuditChainKey;
    use autumn_harvest::audit_export::{SinkAttempt, SinkFuture};
    use autumn_harvest::completion_callback::CallbackSecret;
    use autumn_harvest::ledger_digest::LedgerRoot;
    use autumn_harvest::types::{ActivityExecId, ExecutionId};
    use autumn_harvest::write_ledger::{
        LedgerCode, LedgerStep, WriteLedgerBatch, WriteLedgerConfig, WriteLedgerEntry,
        WriteLedgerRecord, WriteLedgerSink,
    };

    use super::super::driver::{Driver, Registry, Retention};
    use super::super::handle::Catalog;
    use super::*;

    /// A sink that keeps each record it acknowledges.
    #[derive(Default)]
    struct Keep(Mutex<Vec<WriteLedgerRecord>>);

    impl WriteLedgerSink for Keep {
        fn deliver<'a>(&'a self, batch: &'a WriteLedgerBatch<'a>) -> SinkFuture<'a> {
            self.0
                .lock()
                .expect("lock")
                .extend_from_slice(batch.records);
            Box::pin(async { SinkAttempt::success(200) })
        }
    }

    fn code(text: &str) -> LedgerCode {
        LedgerCode::new(text).expect("a code")
    }

    /// A driver and a handle on a new file with the switch set to `ledger`.
    fn harvest(
        dir: &tempfile::TempDir,
        ledger: WriteLedgerConfig,
    ) -> (HarvestSqlite, Driver, std::path::PathBuf) {
        let registry = Registry {
            write_ledger: Some(Arc::new(ledger)),
            ..Registry::empty()
        };
        let path = dir.path().join("ledger.harvest.db");
        let runtime = Driver::open(&path, &registry).expect("open");
        let retention = Arc::new(Retention::new(&registry.retention));
        let driver = Driver::start(
            runtime,
            Duration::from_millis(20),
            Arc::clone(&retention),
            None,
        );
        let reader = autumn_harvest_sqlite::SqliteReader::open(&path).expect("a reader");
        let harvest = HarvestSqlite::new(
            driver.sender.clone(),
            reader,
            path.clone(),
            Arc::new(Catalog::of(&registry)),
            retention,
            Arc::clone(&driver.hub),
        );
        (harvest, driver, path)
    }

    /// The pump streams each row of the file: the claim and the apply run
    /// on the driver, and the sink gets a dense seq.
    #[tokio::test]
    async fn the_pump_streams_the_ledger_of_the_file() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let sink = Arc::new(Keep::default());
        let chain = AuditChainKey::new(vec![3; 32]).expect("a chain key");
        let export = WriteLedgerExport::new(
            Arc::clone(&sink) as Arc<dyn WriteLedgerSink>,
            CallbackSecret::new(b"ledger".to_vec()),
            chain,
        )
        .expect("an export");
        let ledger =
            WriteLedgerConfig::new(code("root-1"), LedgerRoot::generate()).with_export(export);
        let (harvest, driver, path) = harvest(&dir, ledger);
        let conn = rusqlite::Connection::open(&path).expect("connect");
        for _ in 0..3 {
            let entry = WriteLedgerEntry::new(
                ExecutionId::new(),
                ActivityExecId::new(),
                code("agent_tool_effect"),
                1,
                LedgerStep::Call,
                autumn_harvest::time::Timestamp::now(),
            );
            autumn_harvest_sqlite::write_ledger::insert_entries(&conn, &[entry]).expect("insert");
        }

        let (stop, task) = start(&harvest, Duration::from_millis(10))
            .await
            .expect("the switch has an export");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while sink.0.lock().expect("lock").len() < 3 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the pump did not stream the rows"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stop.cancel();
        task.await.expect("the pump stops");
        driver.shutdown().await;

        let records = sink.0.lock().expect("lock").clone();
        let seqs: Vec<i64> = records.iter().map(|r| r.stamp().seq).collect();
        assert_eq!(seqs, vec![1, 2, 3]);
        for record in &records {
            record.check().expect("a valid record");
        }
    }

    /// Each fleet tenant file gets its own stream id. An id that does not
    /// fit a code gets none.
    #[test]
    fn each_tenant_file_streams_under_its_own_id() {
        let acme = tenant_stream("tenant:acme").expect("a stream id");
        assert_eq!(acme.as_str(), "harvest_write_ledger:tenant:acme");
        let slot = tenant_stream("slot:00012").expect("a stream id");
        assert_eq!(slot.as_str(), "harvest_write_ledger:slot:00012");
        let uuid = "0b8f5c1e-7a35-4c2f-9c3e-1f7d2a6b9e40";
        assert!(tenant_stream(&format!("tenant:{uuid}")).is_some());
        assert!(tenant_stream(&format!("tenant:{uuid}x")).is_none());
    }

    /// With no export, no pump starts, so no query runs for the stream.
    #[tokio::test]
    async fn no_export_starts_no_pump() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let ledger = WriteLedgerConfig::new(code("root-1"), LedgerRoot::generate());
        let (harvest, driver, _path) = harvest(&dir, ledger);
        assert!(start(&harvest, Duration::from_millis(10)).await.is_none());
        driver.shutdown().await;
    }
}
