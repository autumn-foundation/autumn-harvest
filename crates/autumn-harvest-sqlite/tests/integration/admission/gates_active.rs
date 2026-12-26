//! The `harvest.admission.gates_active` gauge. Mirrors the Postgres gate
//! routes and the gate refresh of the plugin boot.
//!
//! Postgres records the count of the active gates after a create and after a
//! lift, when its reload answers. Its gate refresh records the count once a
//! second. A runtime records the count after a create and a lift of its
//! own file. A pass records it at most once a second. The count is the
//! active gates of the own file and of the gate store. The gate store of a
//! fleet records its count after its own create and lift.

use std::sync::{Arc, Mutex};

use autumn_harvest::admission_gate::GateScope;
use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::MetricsRecorder;
use autumn_harvest_sqlite::{FileGateStore, FleetGateStore, GateStore, SqliteRuntime};
use serde_json::Value;

use super::runtime;

#[workflow]
async fn gauge_plain(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

/// Keeps each sample of `harvest.admission.gates_active`.
#[derive(Default)]
struct GaugeSpy(Mutex<Vec<i64>>);

impl GaugeSpy {
    fn samples(&self) -> Vec<i64> {
        self.0.lock().unwrap().clone()
    }
}

impl MetricsRecorder for GaugeSpy {
    fn record_admission_gates_active(&self, count: i64) {
        self.0.lock().unwrap().push(count);
    }
}

/// A runtime that records on the returned spy.
fn spied() -> (SqliteRuntime, super::Clock, Arc<GaugeSpy>) {
    let (mut rt, clock) = runtime(&[gauge_plain_info()]);
    let spy = Arc::new(GaugeSpy::default());
    rt.set_metrics(Arc::clone(&spy) as Arc<dyn MetricsRecorder>);
    (rt, clock, spy)
}

fn by_name(name: &str) -> GateScope {
    GateScope::WorkflowName(name.to_string())
}

/// A create records the count of the active gates after the write, and so
/// does a lift, as the Postgres gate routes do.
#[test]
fn a_create_and_a_lift_record_the_active_gate_count() {
    let (mut rt, _clock, spy) = spied();
    let first = rt
        .create_admission_gate(&GateScope::Fleet, "incident", None, "ops", None)
        .unwrap();
    rt.create_admission_gate(&by_name("gauge_plain"), "freeze", None, "ops", None)
        .unwrap();
    assert_eq!(spy.samples(), [1, 2]);

    assert!(rt.lift_admission_gate(first.id.0, "ops").unwrap());
    assert_eq!(spy.samples(), [1, 2, 1]);
}

/// A refused create and a lift that lifts nothing change no gate, so they
/// record nothing. The Postgres routes record only after a write.
#[test]
fn a_refused_create_and_a_repeat_lift_record_nothing() {
    let (mut rt, _clock, spy) = spied();
    assert!(
        rt.create_admission_gate(&GateScope::Fleet, "  ", None, "ops", None)
            .is_err()
    );
    assert!(!rt.lift_admission_gate(uuid::Uuid::new_v4(), "ops").unwrap());
    assert_eq!(spy.samples(), [] as [i64; 0]);
}

/// The gate store on the control database records its count after its
/// create and its lift, as the Postgres routes do on the default shard.
#[test]
fn the_fleet_store_records_the_count_after_a_create_and_a_lift() {
    let dir = tempfile::tempdir().unwrap();
    let spy = Arc::new(GaugeSpy::default());
    let store = FleetGateStore::open(dir.path().join("control.db"))
        .unwrap()
        .with_metrics(Arc::clone(&spy) as Arc<dyn MetricsRecorder>);
    let gate = store
        .create_gate(&GateScope::Fleet, "incident", None, "ops", None)
        .unwrap();
    assert_eq!(spy.samples(), [1]);
    assert!(store.lift_gate(gate.id.0, "ops").unwrap());
    assert!(!store.lift_gate(gate.id.0, "ops").unwrap(), "a repeat lift");
    assert_eq!(spy.samples(), [1, 0]);
}

/// A pass refreshes the count at most once a second of the runtime clock,
/// as the Postgres refresh does each second. The count of a file that
/// reads a control file is the gates of the control file.
#[tokio::test]
async fn a_pass_refreshes_the_count_of_the_control_file_once_a_second() {
    let dir = tempfile::tempdir().unwrap();
    let control_path = dir.path().join("control.db");
    let mut control = SqliteRuntime::open(&control_path).unwrap();
    let gate = control
        .create_admission_gate(&GateScope::Fleet, "incident", None, "ops", None)
        .unwrap();
    let (mut rt, clock, spy) = spied();
    let store: Arc<dyn GateStore> = Arc::new(FileGateStore::new(&control_path));
    rt.set_gate_store(Some(store));

    rt.poll_once().await.unwrap();
    rt.poll_once().await.unwrap();
    assert_eq!(spy.samples(), [1], "one refresh in the first second");

    control.lift_admission_gate(gate.id.0, "ops").unwrap();
    clock.set(1_000);
    rt.poll_once().await.unwrap();
    assert_eq!(spy.samples(), [1, 0]);
}

/// A pass of a file that reads the control database refreshes the count of
/// the gates there.
#[tokio::test]
async fn a_pass_refreshes_the_count_of_the_control_database() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(FleetGateStore::open(dir.path().join("control.db")).unwrap());
    store
        .create_gate(&GateScope::Fleet, "incident", None, "ops", None)
        .unwrap();
    store
        .create_gate(&by_name("gauge_plain"), "freeze", None, "ops", None)
        .unwrap();
    let (mut rt, _clock, spy) = spied();
    rt.set_gate_store(Some(store as Arc<dyn GateStore>));

    rt.poll_once().await.unwrap();
    assert_eq!(spy.samples(), [2]);
}
