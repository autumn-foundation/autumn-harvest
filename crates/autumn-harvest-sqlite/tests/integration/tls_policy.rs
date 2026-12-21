//! The stored TLS key exchange policy of a SQLite app.
//!
//! These tests mirror `tls_policy_db_tests.rs` of the core crate. An
//! operator stores a policy in the control file. Each process reads the row
//! with its own connection, as a Postgres process reads its default shard.
//!
//! This crate has no TLS provider. So each test checks the stored row that a
//! second connection reads. The plugin twins in `tls_policy_parity.rs` apply
//! that row to a second policy and run the handshakes.

use std::path::{Path, PathBuf};

use autumn_harvest_sqlite::tls_policy::{self, StoredTlsPolicy, TlsPolicyChange};
use autumn_harvest_sqlite::{SqliteAuthStore, SqliteError, SqliteRuntime};
use tempfile::TempDir;

/// A Harvest file with its runtime open, as the plugin holds it.
struct ControlFile {
    _dir: TempDir,
    path: PathBuf,
    _runtime: SqliteRuntime,
}

fn control_file() -> ControlFile {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("control.harvest.db");
    let runtime = SqliteRuntime::open(&path).expect("open the runtime");
    ControlFile {
        _dir: dir,
        path,
        _runtime: runtime,
    }
}

/// Store `policy` as `actor` in one writer turn of the store at `path`.
fn store(path: &Path, policy: Option<&str>, actor: &str) -> Result<TlsPolicyChange, SqliteError> {
    let store = SqliteAuthStore::open(path).expect("open the store");
    store.write_tx(|conn| tls_policy::store(conn, policy, actor))
}

/// The row that another process reads with its own connection.
fn peer_read(path: &Path) -> Option<StoredTlsPolicy> {
    SqliteAuthStore::open(path)
        .expect("open the peer store")
        .tls_policy()
        .expect("the peer reads the row")
}

/// A stored `require-pq` is the row that a second process reads at its
/// next refresh.
#[test]
fn a_stored_require_pq_reaches_a_second_process_within_one_refresh() {
    let file = control_file();
    assert_eq!(peer_read(&file.path), None, "no operator stored a policy");

    let change = store(&file.path, Some("require-pq"), "ops").expect("store");
    assert_eq!(
        change,
        TlsPolicyChange {
            old: None,
            new: Some("require-pq".to_owned()),
            revision: 1,
        }
    );

    let row = peer_read(&file.path).expect("the peer reads the stored row");
    assert_eq!(row.key_exchange.as_deref(), Some("require-pq"));
    assert_eq!(row.revision, 1);
    assert_eq!(row.updated_by, "ops");
}

/// A reset gives the decision back to the config of each process, and the
/// revision never goes back.
#[test]
fn a_reset_returns_each_process_to_its_config() {
    let file = control_file();
    store(&file.path, Some("prefer-hybrid"), "ops").expect("store");

    let change = store(&file.path, None, "ops-2").expect("reset");
    assert_eq!(
        change,
        TlsPolicyChange {
            old: Some("prefer-hybrid".to_owned()),
            new: None,
            revision: 2,
        }
    );

    let row = peer_read(&file.path).expect("the reset keeps its row");
    assert_eq!(row.key_exchange, None);
    assert_eq!(row.revision, 2);
    assert_eq!(row.updated_by, "ops-2");

    let change = store(&file.path, Some("require-pq"), "ops").expect("store");
    assert_eq!(change.old, None, "a reset stores no policy");
    assert_eq!(change.revision, 3);
}

/// A read of an unreadable table fails. It never reads as "no policy", so
/// the refresh of a process keeps the last policy that it applied.
#[test]
fn an_unreadable_table_keeps_the_last_policy() {
    let file = control_file();
    store(&file.path, Some("require-pq"), "ops").expect("store");
    let peer = SqliteAuthStore::open(&file.path).expect("open the peer store");
    assert!(peer.tls_policy().expect("read").is_some());

    let conn = rusqlite::Connection::open(&file.path).expect("open");
    conn.execute_batch("DROP TABLE harvest_tls_policy")
        .expect("drop the table");
    assert!(peer.tls_policy().is_err(), "the read fails");
}

/// A change with no actor is refused with the Postgres text, and the row
/// does not move.
#[test]
fn a_change_needs_an_actor() {
    let file = control_file();
    for actor in ["", "  "] {
        let error = store(&file.path, Some("require-pq"), actor).expect_err("refused");
        assert!(
            matches!(&error, SqliteError::InvalidTlsPolicy(text)
                if text == "a TLS key exchange policy change needs an actor"),
            "{error}"
        );
    }
    assert_eq!(peer_read(&file.path), None);
}

/// The table refuses a value that names no policy, as the Postgres check
/// does.
#[test]
fn the_table_refuses_an_unknown_policy() {
    let file = control_file();
    assert!(store(&file.path, Some("classical"), "ops").is_err());
    assert_eq!(peer_read(&file.path), None);
}

/// A failed audit insert in the same writer turn rolls the change back. So
/// a change never lands without its audit row.
#[test]
fn a_failed_audit_insert_rolls_back_the_policy_change() {
    let file = control_file();
    let store = SqliteAuthStore::open(&file.path).expect("open the store");
    let result: Result<(), SqliteError> = store.write_tx(|conn| {
        tls_policy::store(conn, Some("require-pq"), "ops")?;
        conn.execute("INSERT INTO harvest_audit_log (id) VALUES ('x')", [])?;
        Ok(())
    });
    assert!(result.is_err(), "the audit insert fails");
    assert_eq!(peer_read(&file.path), None, "the change rolled back");
}
