//! Opens of the stores on a brand-new file while another connection writes.
//!
//! A new file starts in the rollback journal mode. Each open switches it to
//! WAL. The switch first reads the file, and then asks for the write lock.
//! `SQLite` does not call the busy handler for that lock upgrade. So the
//! switch fails at once when another connection holds the write lock. Each
//! open must wait for that writer, and then succeed.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};
use std::time::Duration;

use autumn_harvest_sqlite::{
    SqliteAgentStoreDb, SqliteAuthStore, SqliteOverlayLog, SqlitePolicyLog, SqliteResult,
    SqliteRuntime, SqliteSwarmBoard,
};
use rusqlite::Connection;

/// How long the other writer holds its write lock.
const HOLD: Duration = Duration::from_millis(300);

/// Call `open` on a new file while another connection holds the write
/// lock of that file for [`HOLD`]. Return the result of `open`.
fn open_behind_a_writer(open: fn(&Path) -> SqliteResult<()>) -> SqliteResult<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("fresh.harvest.db");
    let writer = Connection::open(&path).expect("open the writer");
    writer
        .execute_batch("BEGIN IMMEDIATE")
        .expect("take the write lock");
    let release = std::thread::spawn(move || {
        std::thread::sleep(HOLD);
        writer.execute_batch("COMMIT").expect("release the lock");
    });
    let opened = open(&path);
    release.join().expect("join the writer");
    opened
}

#[test]
fn an_auth_store_open_waits_for_a_writer_on_a_new_file() {
    open_behind_a_writer(|path| SqliteAuthStore::open(path).map(drop))
        .expect("the open waits for the writer");
}

#[test]
fn an_overlay_log_open_waits_for_a_writer_on_a_new_file() {
    open_behind_a_writer(|path| SqliteOverlayLog::open(path).map(drop))
        .expect("the open waits for the writer");
}

#[test]
fn a_policy_log_open_waits_for_a_writer_on_a_new_file() {
    open_behind_a_writer(|path| SqlitePolicyLog::open(path).map(drop))
        .expect("the open waits for the writer");
}

#[test]
fn an_agent_store_open_waits_for_a_writer_on_a_new_file() {
    open_behind_a_writer(|path| SqliteAgentStoreDb::open(path).map(drop))
        .expect("the open waits for the writer");
}

#[test]
fn a_swarm_board_open_waits_for_a_writer_on_a_new_file() {
    open_behind_a_writer(|path| SqliteSwarmBoard::open(path).map(drop))
        .expect("the open waits for the writer");
}

#[test]
fn a_runtime_open_waits_for_a_writer_on_a_new_file() {
    open_behind_a_writer(|path| SqliteRuntime::open(path).map(drop))
        .expect("the open waits for the writer");
}

/// The number of threads that open one new file at once.
const OPENS: usize = 16;

/// The number of new files.
const ROUNDS: usize = 16;

/// Many threads open the stores of one new file at once, as a server that
/// opens each store from its own task. Each open succeeds.
#[test]
fn concurrent_store_opens_of_a_new_file_all_succeed() {
    let mut errors = Vec::new();
    for round in 0..ROUNDS {
        let dir = tempfile::tempdir().expect("tempdir");
        let path: PathBuf = dir.path().join(format!("fresh-{round}.harvest.db"));
        let barrier = Arc::new(Barrier::new(OPENS));
        let handles: Vec<_> = (0..OPENS)
            .map(|index| {
                let path = path.clone();
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    match index % 5 {
                        0 => SqliteAuthStore::open(&path).map(drop),
                        1 => SqliteOverlayLog::open(&path).map(drop),
                        2 => SqlitePolicyLog::open(&path).map(drop),
                        3 => SqliteAgentStoreDb::open(&path).map(drop),
                        _ => SqliteSwarmBoard::open(&path).map(drop),
                    }
                })
            })
            .collect();
        for handle in handles {
            if let Err(error) = handle.join().expect("join") {
                errors.push(error.to_string());
            }
        }
    }
    assert!(errors.is_empty(), "failed opens: {errors:?}");
}
