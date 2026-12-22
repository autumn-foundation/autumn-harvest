//! The completion-callback delivery pump of a SQLite app.
//!
//! It is the twin of the Postgres scanner that the timeout checker runs.
//! The claim and the apply are writes, so each one runs on the driver task,
//! in turn with every other write. The posts run on this task. The driver
//! then stays free while a target answers.
//!
//! The control file and each open fleet tenant file run their own pump. A
//! closed tenant runs none: its wake sends the due deliveries before the
//! fleet closes it again.

use std::time::Duration;

use autumn_harvest_sqlite::{COMPLETION_DELIVERY_BATCH, DeliveryReport};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::handle::HarvestSqlite;

/// What one turn of the pump did.
#[derive(Debug, PartialEq, Eq)]
enum Turn {
    /// The pass resolved this many rows.
    Resolved(usize),
    /// Nothing was due, or the turn failed. The pump waits one interval.
    Idle,
    /// The stop token fired, or the driver is gone.
    Stopped,
}

/// Start the pump of the control file, if it has a completion-callback
/// config.
///
/// Returns `None` with no config: no task runs and no query is sent.
pub(super) async fn start(
    harvest: &HarvestSqlite,
    every: Duration,
) -> Option<(CancellationToken, JoinHandle<()>)> {
    if !configured(harvest).await {
        return None;
    }
    let stop = CancellationToken::new();
    let task = spawn(harvest.clone(), every, stop.clone());
    Some((stop, task))
}

/// Spawn the pump of `harvest` until `stop` fires.
pub(super) fn spawn(
    harvest: HarvestSqlite,
    every: Duration,
    stop: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(pump(harvest, every, stop))
}

/// Send every due delivery of `harvest` now, then return.
///
/// A fleet wake calls it after the driver settles and before the fleet
/// closes the tenant. A closed file runs no pump, so a due delivery would
/// otherwise wait for the next open. It returns at once with no config.
/// The wake budget bounds it, so a target that hangs cannot hold the
/// tenant open.
pub(super) async fn drain(harvest: &HarvestSqlite) {
    if !configured(harvest).await {
        return;
    }
    let stop = CancellationToken::new();
    while let Turn::Resolved(resolved) = turn(harvest, &stop).await {
        if resolved < COMPLETION_DELIVERY_BATCH {
            return;
        }
    }
}

/// Whether the runtime of `harvest` has a completion-callback config.
async fn configured(harvest: &HarvestSqlite) -> bool {
    harvest
        .run(|runtime| runtime.completion_callback_config().is_some())
        .await
        .unwrap_or(false)
}

/// Run turns until the stop token fires or the driver stops.
async fn pump(harvest: HarvestSqlite, every: Duration, stop: CancellationToken) {
    loop {
        match turn(&harvest, &stop).await {
            Turn::Stopped => return,
            // A full batch can leave more rows due. Claim again now.
            Turn::Resolved(resolved) if resolved >= COMPLETION_DELIVERY_BATCH => {
                tokio::task::yield_now().await;
                continue;
            }
            Turn::Resolved(_) | Turn::Idle => {}
        }
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(every) => {}
        }
    }
}

/// Claim, send and apply one batch.
///
/// A stop during the posts drops the claim. Its rows stay `INFLIGHT` until
/// their lease ends, and the next claim sends them again. A crash of the
/// Postgres scanner has the same result.
async fn turn(harvest: &HarvestSqlite, stop: &CancellationToken) -> Turn {
    let claim = match harvest
        .run(|runtime| runtime.claim_completion_deliveries())
        .await
    {
        Err(_) => return Turn::Stopped,
        Ok(Err(error)) => {
            tracing::warn!(%error, "the completion-callback claim failed; the pump waits one interval");
            return Turn::Idle;
        }
        Ok(Ok(None)) => return Turn::Idle,
        Ok(Ok(Some(claim))) => claim,
    };
    let report = tokio::select! {
        () = stop.cancelled() => return Turn::Stopped,
        report = claim.deliver() => report,
    };
    apply(harvest, report).await
}

/// Apply `report` on the driver. Each write is guarded on the attempt of
/// the claim, so a late apply changes nothing.
async fn apply(harvest: &HarvestSqlite, report: DeliveryReport) -> Turn {
    match harvest
        .run(move |runtime| runtime.apply_completion_deliveries(report))
        .await
    {
        Err(_) => Turn::Stopped,
        Ok(Ok(resolved)) => Turn::Resolved(resolved),
        Ok(Err(error)) => {
            tracing::warn!(%error, "the completion-callback apply failed; the rows go again after their lease");
            Turn::Idle
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::super::driver::{Driver, Registry, Retention};
    use super::super::handle::Catalog;
    use super::*;

    /// With no completion-callback config, no pump starts, so no query
    /// runs for the deliveries.
    #[tokio::test]
    async fn no_config_starts_no_pump() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let registry = Registry::empty();
        let path = dir.path().join("callbacks.harvest.db");
        let runtime = Driver::open(&path, &registry).expect("open");
        let retention = Arc::new(Retention::new(&registry.retention));
        let driver = Driver::start(runtime, Duration::from_millis(20), Arc::clone(&retention));
        let reader = autumn_harvest_sqlite::SqliteReader::open(&path).expect("a reader");
        let harvest = HarvestSqlite::new(
            driver.sender.clone(),
            reader,
            path,
            Arc::new(Catalog::of(&registry)),
            retention,
            Arc::clone(&driver.hub),
        );
        assert!(start(&harvest, Duration::from_millis(10)).await.is_none());
        drain(&harvest).await;
        driver.shutdown().await;
    }
}
