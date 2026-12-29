//! The activity pause counter of the SQLite pause routes.
//!
//! The Postgres routes record `harvest_activity_pause_actions_total` once
//! for each call that changes the hold. An unregistered name counts under
//! the sentinel label, so a caller cannot mint a series. These tests read
//! the recorder of the driver through the routes.

// A `#[activity]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::{ActivityPauseAction, MetricsRecorder, UNREGISTERED_ACTIVITY_NAME};
use autumn_web::reexports::axum::body::Bytes;
use autumn_web::reexports::axum::extract::{Path, State};
use autumn_web::reexports::axum::http::{HeaderMap, StatusCode};

use super::super::api::ApiState;
use super::super::driver::{Driver, Registry, Retention};
use super::super::handle::{Catalog, HarvestSqlite};
use super::{ActivityParams, pause_activity, resume_activity};
use crate::api::HarvestApiState;

#[activity]
async fn pm_mail(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Records each activity pause call.
#[derive(Default)]
struct Spy(Mutex<Vec<(String, ActivityPauseAction)>>);

impl Spy {
    fn calls(&self) -> Vec<(String, ActivityPauseAction)> {
        self.0.lock().expect("lock").clone()
    }
}

impl MetricsRecorder for Spy {
    fn record_activity_pause_action(&self, activity_name: &str, action: ActivityPauseAction) {
        self.0
            .lock()
            .expect("lock")
            .push((activity_name.to_owned(), action));
    }
}

/// A driver on a new file with `pm_mail` registered, its handle as the
/// control Harvest of the routes, and the spy as the engine recorder.
fn state(dir: &tempfile::TempDir, spy: &Arc<Spy>) -> (ApiState, Driver) {
    let registry = Registry {
        activities: vec![pm_mail_info()],
        metrics: Arc::clone(spy) as Arc<dyn MetricsRecorder>,
        ..Registry::empty()
    };
    let path = dir.path().join("pause.harvest.db");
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
        path,
        Arc::new(Catalog::of(&registry)),
        retention,
        Arc::clone(&driver.hub),
    );
    let handle = crate::sqlite::ControlCell::default();
    handle.set(harvest);
    let state = ApiState {
        handle: Arc::new(handle),
        fleet: Arc::new(OnceLock::new()),
        workers: Arc::new(OnceLock::new()),
        inbox: Arc::new(OnceLock::new()),
        gates: Arc::new(OnceLock::new()),
        serving_breakers: Arc::new(OnceLock::new()),
        flags: HarvestApiState::new(),
    };
    (state, driver)
}

async fn pause(state: &ApiState, name: &str) -> StatusCode {
    let params = ActivityParams {
        activity_name: name.to_owned(),
    };
    pause_activity(
        State(state.clone()),
        Path(params),
        HeaderMap::new(),
        Bytes::new(),
    )
    .await
    .status()
}

async fn resume(state: &ApiState, name: &str) -> StatusCode {
    let params = ActivityParams {
        activity_name: name.to_owned(),
    };
    resume_activity(
        State(state.clone()),
        Path(params),
        HeaderMap::new(),
        Bytes::new(),
    )
    .await
    .status()
}

/// A pause and a resume that change the hold count once each. A repeat
/// call changes nothing, so it counts nothing, as on Postgres.
#[tokio::test]
async fn a_hold_change_counts_once_with_the_activity_name() {
    let dir = tempfile::tempdir().expect("temp dir");
    let spy = Arc::new(Spy::default());
    let (state, driver) = state(&dir, &spy);

    assert_eq!(pause(&state, "pm_mail").await, StatusCode::OK);
    assert_eq!(pause(&state, "pm_mail").await, StatusCode::OK);
    assert_eq!(resume(&state, "pm_mail").await, StatusCode::OK);
    assert_eq!(resume(&state, "pm_mail").await, StatusCode::OK);
    driver.shutdown().await;

    assert_eq!(
        spy.calls(),
        vec![
            ("pm_mail".to_owned(), ActivityPauseAction::Pause),
            ("pm_mail".to_owned(), ActivityPauseAction::Resume),
        ]
    );
}

/// An unregistered name counts under the sentinel label, as on Postgres.
#[tokio::test]
async fn an_unregistered_name_counts_under_the_sentinel() {
    let dir = tempfile::tempdir().expect("temp dir");
    let spy = Arc::new(Spy::default());
    let (state, driver) = state(&dir, &spy);

    assert_eq!(pause(&state, "tenant_42_mail").await, StatusCode::OK);
    driver.shutdown().await;

    assert_eq!(
        spy.calls(),
        vec![(
            UNREGISTERED_ACTIVITY_NAME.to_owned(),
            ActivityPauseAction::Pause
        )]
    );
}
