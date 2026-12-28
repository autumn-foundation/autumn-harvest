//! One Postgres database for one test.
//!
//! With `HARVEST_TEST_DATABASE_URL` set, [`TestPg`] makes a new database on
//! that server, and its drop removes the database. Otherwise it starts a
//! testcontainers Postgres 16, and its drop stops the container.
//!
//! Each test gets its own database on both paths. A worker claims every
//! ready task in its database, and some suites truncate engine tables. So a
//! shared database lets one test take the work of another.
//!
//! A test file includes this module with `#[path]`. Not every file uses
//! every item.
#![allow(dead_code)]

use diesel_async::{AsyncConnection, AsyncPgConnection, SimpleAsyncConnection};
use testcontainers::{ContainerAsync, ImageExt, runners::AsyncRunner};
use testcontainers_modules::postgres::Postgres;

/// The guard that keeps the database alive. Hold it for the whole test.
#[derive(Debug)]
pub struct TestPg {
    url: String,
    guard: Guard,
    /// The databases that [`TestPg::sibling`] made on a shared server.
    siblings: std::sync::Mutex<Vec<String>>,
    /// The roles that [`TestPg::drop_role_after`] names. Roles belong to
    /// the whole server, so a database drop does not remove them.
    roles: std::sync::Mutex<Vec<String>>,
}

#[derive(Debug)]
enum Guard {
    Container(Box<ContainerAsync<Postgres>>),
    /// The admin URL and the name of a database that this guard drops.
    Database {
        admin_url: String,
        name: String,
    },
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

    /// A database with no schema. A suite that applies its own schema uses
    /// this form.
    ///
    /// # Panics
    /// Panics when the server does not start.
    pub async fn empty(prefix: &str) -> Self {
        if let Ok(admin_url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
            return Self::create_on(&admin_url, prefix).await;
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
            guard: Guard::Container(Box::new(container)),
            siblings: std::sync::Mutex::default(),
            roles: std::sync::Mutex::default(),
        }
    }

    /// Makes an empty database named `prefix` plus a unique suffix on the
    /// server of `admin_url`.
    async fn create_on(admin_url: &str, prefix: &str) -> Self {
        let name = create_database(admin_url, prefix).await;
        Self {
            url: with_database(admin_url, &name),
            guard: Guard::Database {
                admin_url: admin_url.to_owned(),
                name,
            },
            siblings: std::sync::Mutex::default(),
            roles: std::sync::Mutex::default(),
        }
    }

    /// Makes one more empty database on the same server, and returns its
    /// URL. A multi-shard test uses one sibling for each shard. The drop of
    /// `self` removes the siblings too.
    ///
    /// # Panics
    /// Panics when the create fails.
    pub async fn sibling(&self, prefix: &str) -> String {
        let admin_url = match &self.guard {
            Guard::Container(_) => self.url.clone(),
            Guard::Database { admin_url, .. } => admin_url.clone(),
        };
        let name = create_database(&admin_url, prefix).await;
        if matches!(self.guard, Guard::Database { .. }) {
            self.siblings
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(name.clone());
        }
        with_database(&admin_url, &name)
    }

    /// Drops the role `role` after the databases of this guard, also when the
    /// test fails. A container takes its roles with it, so the call does
    /// nothing there.
    pub fn drop_role_after(&self, role: &str) {
        if matches!(self.guard, Guard::Database { .. }) {
            self.roles
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(role.to_owned());
        }
    }

    /// Like [`TestPg::sibling`], with the full test schema.
    ///
    /// # Panics
    /// Panics when the create or the migration fails.
    pub async fn migrated_sibling(&self, prefix: &str) -> String {
        let url = self.sibling(prefix).await;
        AsyncPgConnection::establish(&url)
            .await
            .expect("connect to the sibling database")
            .batch_execute(&autumn_harvest::test_init_sql())
            .await
            .expect("migrate the sibling database");
        url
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

impl Drop for TestPg {
    /// Drops the database on a shared server, also during an unwind.
    ///
    /// A drop cannot await, and it can run on a runtime thread. So a new
    /// thread with its own runtime removes the database. The guard ends the
    /// open sessions first, because `DROP DATABASE ... WITH (FORCE)` needs
    /// PostgreSQL 13. A failed drop leaks one database. It never fails the
    /// test.
    fn drop(&mut self) {
        let Guard::Database { admin_url, name } = &self.guard else {
            return;
        };
        let admin_url = admin_url.clone();
        let mut names = std::mem::take(
            &mut *self
                .siblings
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        names.push(name.clone());
        let roles = std::mem::take(
            &mut *self
                .roles
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        let dropper = std::thread::spawn(move || {
            let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            rt.block_on(async {
                let Ok(mut admin) = AsyncPgConnection::establish(&admin_url).await else {
                    return;
                };
                for name in names {
                    drop_database(&mut admin, &name).await;
                }
                // The role grants lived in the dropped databases, so the
                // role owns nothing now.
                for role in roles {
                    if admin
                        .batch_execute(&format!("DROP ROLE IF EXISTS \"{role}\""))
                        .await
                        .is_err()
                    {
                        eprintln!("warning: could not drop test role {role}");
                    }
                }
            });
        });
        let _ = dropper.join();
    }
}

/// Makes an empty database named `prefix` plus a unique suffix, and returns
/// its name.
async fn create_database(admin_url: &str, prefix: &str) -> String {
    // The name goes into SQL text, and Postgres cuts a name at 63 bytes.
    // A short `[a-z0-9_]` prefix keeps it safe and whole.
    assert!(
        (1..=30).contains(&prefix.len())
            && prefix
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'),
        "a test database prefix must match [a-z0-9_]{{1,30}}: {prefix:?}"
    );
    let name = format!("{prefix}_{}", uuid::Uuid::new_v4().simple());
    AsyncPgConnection::establish(admin_url)
        .await
        .expect("connect to the admin database")
        .batch_execute(&format!("CREATE DATABASE \"{name}\""))
        .await
        .expect("create the test database");
    name
}

/// Drops the database `name`. A new session can race the drop, so it tries
/// again. A drop that still fails prints a warning.
///
/// The two statements go as separate queries. Postgres runs a multi-statement
/// query in one implicit transaction, and `DROP DATABASE` refuses to run in
/// a transaction.
async fn drop_database(admin: &mut AsyncPgConnection, name: &str) {
    let terminate = format!(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
         WHERE datname = '{name}' AND pid <> pg_backend_pid()"
    );
    let drop = format!("DROP DATABASE IF EXISTS \"{name}\"");
    for _ in 0..5 {
        if admin.batch_execute(&terminate).await.is_ok() && admin.batch_execute(&drop).await.is_ok()
        {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    eprintln!("warning: could not drop test database {name}");
}

/// The URL `url` with its database set to `database`. A URL keeps its
/// query options, such as `sslmode`.
fn with_database(url: &str, database: &str) -> String {
    let (base, query) = url
        .split_once('?')
        .map_or((url, None), |(base, query)| (base, Some(query)));
    let scheme_end = base.find("://").map_or(0, |i| i + 3);
    let authority_end = base[scheme_end..]
        .find('/')
        .map_or(base.len(), |i| scheme_end + i);
    let prefix = &base[..authority_end];
    query.map_or_else(
        || format!("{prefix}/{database}"),
        |query| format!("{prefix}/{database}?{query}"),
    )
}

#[cfg(test)]
mod tests {
    use super::with_database;

    #[test]
    fn with_database_replaces_the_path_and_keeps_the_query() {
        assert_eq!(
            with_database("postgres://u:p@h:5432/postgres?sslmode=disable", "t1"),
            "postgres://u:p@h:5432/t1?sslmode=disable"
        );
        assert_eq!(with_database("postgres://u@h", "t1"), "postgres://u@h/t1");
    }
}
