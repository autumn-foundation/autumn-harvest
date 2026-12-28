#![cfg(feature = "db")]
//! A fresh migrated Postgres database for one test.
//!
//! Some scans read every row of the database: the SLA scan, the scheduler
//! tick and the retention tick. Other suites scrub shared tables. So a test
//! of such a scan uses its own database.

use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use uuid::Uuid;

/// A new migrated database for one test, and its container guard.
///
/// A test whose scan reads every row of the database uses it.
pub async fn fresh_database() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(shared) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        let name = format!("harvest_fresh_{}", Uuid::new_v4().simple());
        let mut admin = AsyncPgConnection::establish(&shared)
            .await
            .expect("connect to the shared server");
        diesel::sql_query(format!("CREATE DATABASE {name}"))
            .execute(&mut admin)
            .await
            .expect("create the test database");
        let (base, query) = shared
            .split_once('?')
            .map_or((shared.as_str(), None), |(base, query)| (base, Some(query)));
        let (prefix, _) = base.rsplit_once('/').expect("a database URL has a path");
        let url = query.map_or_else(
            || format!("{prefix}/{name}"),
            |query| format!("{prefix}/{name}?{query}"),
        );
        AsyncPgConnection::establish(&url)
            .await
            .expect("connect to the test database")
            .batch_execute(&autumn_harvest::test_init_sql())
            .await
            .expect("apply migrations");
        return (url, None);
    }
    let container = Postgres::default()
        .with_init_sql(autumn_harvest::test_init_sql().as_bytes().to_vec())
        .with_tag("16")
        .start()
        .await
        .expect("start Postgres");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, Some(container))
}
