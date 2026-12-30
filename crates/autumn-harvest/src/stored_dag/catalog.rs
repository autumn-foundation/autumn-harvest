//! The version store behind the stored DAG routes and the `harvest dag` CLI.
//!
//! [`DagVersionStore`] has each read and write of the store, with one shape
//! for Postgres and `SQLite`. The plugin installs one store, and its routes
//! call only this trait. [`PgDagSource`](super::PgDagSource) is the Postgres
//! store. `autumn-harvest-sqlite` implements the trait on its `SqliteDagStore`.

use std::future::Future;
use std::pin::Pin;

use super::check::CheckedDag;
use super::source::ActiveDagSource;
use super::store::{ActivateOutcome, ActivationRow, Expected, PublishOutcome, StoredDagRow};

/// The future of a [`DagVersionStore`] call. A failed call gives its text.
pub type StoreFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, String>> + Send + 'a>>;

/// What an activation expects the active pointer to be, with owned text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpectedActive {
    /// Move the pointer from any state.
    Any,
    /// Move only when the name has no active version.
    Empty,
    /// Move only when this hash is active.
    Hash(String),
}

impl ExpectedActive {
    /// The expectation from a hash that a caller read. `None` means that the
    /// caller read no active version.
    #[must_use]
    pub fn read(hash: Option<String>) -> Self {
        hash.map_or(Self::Empty, Self::Hash)
    }

    /// The borrowed form that the store queries take.
    #[must_use]
    pub fn as_expected(&self) -> Expected<'_> {
        match self {
            Self::Any => Expected::Any,
            Self::Empty => Expected::Empty,
            Self::Hash(hash) => Expected::Hash(hash),
        }
    }
}

/// Each read and write of a stored DAG version store.
///
/// A store is also an [`ActiveDagSource`], so the same value serves the
/// routes and the runs by name.
pub trait DagVersionStore: ActiveDagSource {
    /// Store a checked version. A stored hash keeps its first publisher.
    fn publish<'a>(
        &'a self,
        checked: &'a CheckedDag,
        published_by: &'a str,
    ) -> StoreFuture<'a, PublishOutcome>;

    /// Move the active pointer of `name` to `hash`, when `expected` holds.
    fn activate<'a>(
        &'a self,
        name: &'a str,
        hash: &'a str,
        expected: &'a ExpectedActive,
        actor: &'a str,
    ) -> StoreFuture<'a, ActivateOutcome>;

    /// The active version of each name, in name order.
    fn active_all(&self) -> StoreFuture<'_, Vec<StoredDagRow>>;

    /// One stored version of `name`, or `None`.
    fn get<'a>(&'a self, name: &'a str, hash: &'a str) -> StoreFuture<'a, Option<StoredDagRow>>;

    /// Each stored version of `name`, oldest first.
    fn list<'a>(&'a self, name: &'a str) -> StoreFuture<'a, Vec<StoredDagRow>>;

    /// Each move of the active pointer of `name`, oldest first.
    fn activations<'a>(&'a self, name: &'a str) -> StoreFuture<'a, Vec<ActivationRow>>;
}

/// The version that a rollback activates: the version that was active
/// before the last move. `None` when the log has no earlier version.
#[must_use]
pub fn rollback_target(log: &[ActivationRow]) -> Option<&str> {
    log.last().and_then(|last| last.from_hash.as_deref())
}

#[cfg(feature = "db")]
impl DagVersionStore for super::PgDagSource {
    fn publish<'a>(
        &'a self,
        checked: &'a CheckedDag,
        published_by: &'a str,
    ) -> StoreFuture<'a, PublishOutcome> {
        Box::pin(async move {
            let mut conn = self.pool().get().await.map_err(|e| e.to_string())?;
            super::store::publish_dag_definition(&mut conn, checked, published_by)
                .await
                .map_err(|e| e.to_string())
        })
    }

    fn activate<'a>(
        &'a self,
        name: &'a str,
        hash: &'a str,
        expected: &'a ExpectedActive,
        actor: &'a str,
    ) -> StoreFuture<'a, ActivateOutcome> {
        Box::pin(async move {
            let mut conn = self.pool().get().await.map_err(|e| e.to_string())?;
            super::store::activate_dag_definition(
                &mut conn,
                name,
                hash,
                expected.as_expected(),
                actor,
            )
            .await
            .map_err(|e| e.to_string())
        })
    }

    fn active_all(&self) -> StoreFuture<'_, Vec<StoredDagRow>> {
        Box::pin(async move {
            let mut conn = self.pool().get().await.map_err(|e| e.to_string())?;
            super::store::active_dag_definitions(&mut conn)
                .await
                .map_err(|e| e.to_string())
        })
    }

    fn get<'a>(&'a self, name: &'a str, hash: &'a str) -> StoreFuture<'a, Option<StoredDagRow>> {
        Box::pin(async move {
            let mut conn = self.pool().get().await.map_err(|e| e.to_string())?;
            super::store::get_dag_definition(&mut conn, name, hash)
                .await
                .map_err(|e| e.to_string())
        })
    }

    fn list<'a>(&'a self, name: &'a str) -> StoreFuture<'a, Vec<StoredDagRow>> {
        Box::pin(async move {
            let mut conn = self.pool().get().await.map_err(|e| e.to_string())?;
            super::store::list_dag_definitions(&mut conn, name)
                .await
                .map_err(|e| e.to_string())
        })
    }

    fn activations<'a>(&'a self, name: &'a str) -> StoreFuture<'a, Vec<ActivationRow>> {
        Box::pin(async move {
            let mut conn = self.pool().get().await.map_err(|e| e.to_string())?;
            super::store::dag_definition_activations(&mut conn, name)
                .await
                .map_err(|e| e.to_string())
        })
    }
}
