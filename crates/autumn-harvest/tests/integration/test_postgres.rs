#![cfg(feature = "db")]
//! One Postgres database for one test.
//!
//! With `HARVEST_TEST_DATABASE_URL` set, [`TestPg`] makes a new database on
//! that server, and its drop removes the database. Otherwise it starts a
//! testcontainers Postgres 16, and its drop stops the container.
//!
//! Each test gets its own database on both paths. A worker claims every
//! ready task in its database, and some suites truncate engine tables. So a
//! shared database lets one test take the work of another.

use diesel_async::{AsyncConnection, AsyncPgConnection, SimpleAsyncConnection};
use testcontainers::{ContainerAsync, ImageExt, runners::AsyncRunner};
use testcontainers_modules::postgres::Postgres;

use crate::throwaway_db::ThrowawayDb;

/// The guard that keeps the database alive. Hold it for the whole test.
#[derive(Debug)]
pub struct TestPg {
    url: String,
    _guard: Guard,
}

#[derive(Debug)]
enum Guard {
    Container(Box<ContainerAsync<Postgres>>),
    Throwaway(ThrowawayDb),
}

impl TestPg {
    /// A database with the full test schema (`autumn_harvest::test_init_sql`).
    ///
    /// `prefix` names the database on a shared server. It must match
    /// `[a-z0-9_]{1,30}`.
    ///
    /// # Panics
    /// Panics when the server does not start or the migration fails.
    pub async fn migrated(prefix: &str) -> Self {
        let db = Self::empty(prefix).await;
        db.connect()
            .await
            .batch_execute(&autumn_harvest::test_init_sql())
            .await
            .expect("migrate the test database");
        db
    }

    /// A database with no schema. A suite that applies its own schema, or
    /// that tests the migrations, uses this form.
    ///
    /// # Panics
    /// Panics when the server does not start.
    pub async fn empty(prefix: &str) -> Self {
        if let Ok(admin_url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
            let db = ThrowawayDb::create_empty_on(&admin_url, prefix).await;
            return Self {
                url: db.url(),
                _guard: Guard::Throwaway(db),
            };
        }
        let container = Postgres::default()
            .with_tag("16")
            .start()
            .await
            .expect("start a Postgres container");
        let host = container.get_host().await.expect("container host");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("container port");
        Self {
            url: format!("postgres://postgres:postgres@{host}:{port}/postgres"),
            _guard: Guard::Container(Box::new(container)),
        }
    }

    /// The connection URL of the database.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// A new connection to the database.
    ///
    /// # Panics
    /// Panics when the connection fails.
    pub async fn connect(&self) -> AsyncPgConnection {
        AsyncPgConnection::establish(&self.url)
            .await
            .expect("connect to the test database")
    }
}
