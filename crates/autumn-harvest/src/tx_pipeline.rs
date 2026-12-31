//! A transaction whose `BEGIN` shares a round trip with its first reads.
//!
//! `conn.transaction` sends `BEGIN` and waits, then sends the first statement
//! and waits again. A [`TxStart`] sends both in one pipeline. The server still
//! runs them in order.
//!
//! # The three rules
//!
//! 1. **Only reads and row locks go out with `BEGIN`.** `BEGIN` can fail on
//!    its own, for example on a query cancel. Each later statement of the
//!    pipeline then runs in autocommit. A read leaves nothing behind, and its
//!    row lock ends with it. A write would commit on its own.
//! 2. **Writes go out after the replies that allow them.** They can share one
//!    pipeline, because `COMMIT` has not gone out yet.
//! 3. **`COMMIT` goes out alone, after every reply.** A statement can fail in
//!    the client before it is sent. The server then sees no error, and a
//!    `COMMIT` in the same pipeline would keep a partial write.
//!
//! `formal/verus/src/tx_pipeline.rs` proves that these rules keep a
//! transaction atomic, also when any one statement fails.
//!
//! # The order on the server
//!
//! `batch_execute` sends on its first poll and takes no lock before that. So
//! `BEGIN` goes first when [`TxStart::send`] is the first future of the join.
//! Every other statement takes the statement cache lock before it sends. That
//! lock is fair, so the statements go out in the argument order of the join,
//! also while one of them prepares. See
//! [`crate::queue::apply_post_claim_rechecks`] for the same argument. It needs
//! builtin bind types only.
//!
//! Use `join`, not `try_join`. Every reply must be in before the rollback.

use crate::error::{HarvestResult, database_error};
use diesel::QueryResult;
use diesel::connection::{InstrumentationEvent, TransactionDepthChange, TransactionManagerStatus};
use diesel::result::Error;
use diesel_async::{
    AnsiTransactionManager, AsyncConnection as _, AsyncPgConnection, SimpleAsyncConnection as _,
    TransactionManager as _,
};

/// A transaction that is open for the driver, and whose `BEGIN` is not sent.
///
/// Call [`send`](Self::send) as the first future of a join, then
/// [`check`](Self::check) with its reply. End with [`finish`] or [`discard`].
#[must_use = "an opened transaction needs its BEGIN and an end"]
pub struct TxStart {
    sql: String,
    /// It stands for a savepoint in the transaction of a caller.
    nested: bool,
}

impl TxStart {
    /// Mark a transaction as open on `conn`. It sends nothing.
    ///
    /// Inside an open transaction, it stands for a savepoint, as
    /// `conn.transaction` does.
    ///
    /// The depth goes up before the first send. So a future that is dropped in
    /// the pipeline leaves an open depth, and the pool drops the connection.
    ///
    /// # Errors
    ///
    /// Returns a database error when the transaction manager of `conn` is
    /// broken.
    pub fn open(conn: &mut AsyncPgConnection) -> HarvestResult<Self> {
        Self::open_inner(conn).map_err(database_error)
    }

    /// [`open`](Self::open) with `sql` in place of the `BEGIN`.
    ///
    /// # Errors
    ///
    /// Same as [`open`](Self::open).
    #[doc(hidden)]
    pub fn open_with_sql_for_test(conn: &mut AsyncPgConnection, sql: &str) -> HarvestResult<Self> {
        Self::open(conn).map(|opened| Self {
            sql: sql.to_string(),
            ..opened
        })
    }

    fn open_inner(conn: &mut AsyncPgConnection) -> QueryResult<Self> {
        let status = AnsiTransactionManager::transaction_manager_status_mut(conn);
        let depth = status.transaction_depth()?;
        // With no open transaction, this is true only after a dropped `BEGIN`
        // or `COMMIT`. The state of the session is then unknown.
        if depth.is_none() && AnsiTransactionManager::is_broken_transaction_manager(conn) {
            return Err(Error::BrokenTransactionManager);
        }
        let sql = depth.map_or_else(
            || "BEGIN".to_string(),
            |depth| format!("SAVEPOINT diesel_savepoint_{depth}"),
        );
        match AnsiTransactionManager::transaction_manager_status_mut(conn) {
            TransactionManagerStatus::Valid(valid) => {
                valid.change_transaction_depth(TransactionDepthChange::IncreaseDepth)?;
            }
            TransactionManagerStatus::InError => return Err(Error::BrokenTransactionManager),
        }
        let depth = AnsiTransactionManager::transaction_manager_status_mut(conn)
            .transaction_depth()?
            .unwrap_or(std::num::NonZeroU32::MIN);
        conn.instrumentation()
            .on_connection_event(InstrumentationEvent::begin_transaction(depth));
        Ok(Self {
            nested: sql != "BEGIN",
            sql,
        })
    }

    /// Send the `BEGIN`. It must be the first future of its join.
    ///
    /// # Errors
    ///
    /// Returns the error of the server. Hand it to [`check`](Self::check).
    pub async fn send(&self, shared: &AsyncPgConnection) -> QueryResult<()> {
        let mut shared = shared;
        shared.batch_execute(&self.sql).await
    }

    /// Read the reply of the `BEGIN`, before any other reply of the pipeline.
    ///
    /// # Errors
    ///
    /// Returns the error of the `BEGIN`, after a rollback. The rollback error
    /// never hides it. A failed rollback breaks the transaction manager, so
    /// the pool drops the connection.
    ///
    /// A savepoint that failed was never set, so it gets no rollback. The
    /// names of savepoints repeat. A rollback would then return to an older
    /// one, and an outer transaction that failed could commit a part.
    pub async fn check(
        self,
        conn: &mut AsyncPgConnection,
        begin: QueryResult<()>,
    ) -> HarvestResult<()> {
        let Err(error) = begin else {
            return Ok(());
        };
        if self.nested {
            if let TransactionManagerStatus::Valid(valid) =
                AnsiTransactionManager::transaction_manager_status_mut(conn)
            {
                // The depth is above one, so this cannot fail.
                let _ = valid.change_transaction_depth(TransactionDepthChange::DecreaseDepth);
            }
        } else {
            let _ = AnsiTransactionManager::rollback_transaction(conn).await;
        }
        Err(database_error(error))
    }
}

/// End the transaction of a [`TxStart`]: commit on `Ok`, roll back on `Err`.
///
/// It gives the same result as the end of `conn.transaction`. A failed
/// rollback wins over the error of the body, unless the manager was already
/// broken.
///
/// # Errors
///
/// Returns the error of the body, of the commit or of the rollback.
pub async fn finish<T>(conn: &mut AsyncPgConnection, body: HarvestResult<T>) -> HarvestResult<T> {
    match body {
        Ok(value) => {
            AnsiTransactionManager::commit_transaction(conn)
                .await
                .map_err(database_error)?;
            Ok(value)
        }
        Err(error) => match AnsiTransactionManager::rollback_transaction(conn).await {
            Ok(()) | Err(Error::BrokenTransactionManager) => Err(error),
            Err(rollback_error) => Err(database_error(rollback_error)),
        },
    }
}

/// Roll back the transaction of a [`TxStart`] whose result is not an error.
///
/// A lost claim is the example. Its writes went out in the same pipeline as
/// the claim check, so they must not commit.
///
/// # Errors
///
/// Returns the error of the rollback.
pub async fn discard(conn: &mut AsyncPgConnection) -> HarvestResult<()> {
    AnsiTransactionManager::rollback_transaction(conn)
        .await
        .map_err(database_error)
}
