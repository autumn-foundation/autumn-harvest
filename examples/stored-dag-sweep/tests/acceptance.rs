//! The no-build acceptance test of stored DAGs.
//!
//! The test builds the `stored-dag-sweep` deploy once and starts it. Then it
//! adds two new cron jobs to the running process. The first job comes
//! through the `harvest` CLI, and the second through the Vantage forms. Each
//! job deletes old rows in its own table. The process never restarts.
//!
//! `HARVEST_TEST_DATABASE_URL` gives the test a fresh database on that
//! server. Otherwise the test starts a Postgres 16 container.

#![cfg(unix)]

use std::fs::File;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use autumn_harvest_cli::{Cli, run_cli};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use serde_json::Value;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
const JOB_TIMEOUT: Duration = Duration::from_secs(90);

/// Every request times out, so a hung deploy fails the test.
static HTTP: LazyLock<reqwest::Client> = LazyLock::new(|| {
    autumn_harvest::pq_tls::install_default();
    reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("the HTTP client should build")
});

/// Parse `words` as the `harvest` binary does.
fn parse_cli(words: &[&str]) -> Cli {
    use clap::Parser as _;
    Cli::try_parse_from(words).expect("the CLI words should parse")
}

// ---------------------------------------------------------------------------
// Database
// ---------------------------------------------------------------------------

/// Keeps the test database alive. Drop removes a shared database.
enum DbGuard {
    /// A database on the `HARVEST_TEST_DATABASE_URL` server.
    Shared { base_url: String, name: String },
    /// A Postgres container.
    Container(#[allow(dead_code)] Box<ContainerAsync<Postgres>>),
}

impl Drop for DbGuard {
    fn drop(&mut self) {
        let Self::Shared { base_url, name } = self else {
            return;
        };
        let sql = format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)");
        let base_url = base_url.clone();
        let dropped = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a cleanup runtime should build");
            runtime.block_on(async move {
                let mut admin = AsyncPgConnection::establish(&base_url).await.ok()?;
                diesel::sql_query(sql).execute(&mut admin).await.ok()
            })
        })
        .join();
        if !matches!(dropped, Ok(Some(_))) {
            eprintln!("could not drop the test database {name}");
        }
    }
}

fn suffix() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("the clock is after the epoch")
        .as_nanos();
    format!("{}_{nanos}", std::process::id())
}

/// `url` with its database name replaced by `name`. The query is kept.
fn with_database(url: &str, name: &str) -> String {
    let (location, query) = url
        .split_once('?')
        .map_or((url, None), |(l, q)| (l, Some(q)));
    let (authority, _) = location
        .rsplit_once('/')
        .filter(|(authority, _)| authority.contains("//") && !authority.ends_with('/'))
        .unwrap_or((location, ""));
    query.map_or_else(
        || format!("{authority}/{name}"),
        |query| format!("{authority}/{name}?{query}"),
    )
}

/// A fresh, empty database.
async fn empty_database() -> (String, DbGuard) {
    if let Ok(base_url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        let name = format!("stored_dag_sweep_{}", suffix());
        let mut admin = AsyncPgConnection::establish(&base_url)
            .await
            .expect("connect to the base database");
        diesel::sql_query(format!("CREATE DATABASE \"{name}\""))
            .execute(&mut admin)
            .await
            .expect("create a database");
        let url = with_database(&base_url, &name);
        return (url, DbGuard::Shared { base_url, name });
    }
    let container = Postgres::default()
        .with_tag("16")
        .start()
        .await
        .expect("the Postgres container should start");
    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("container port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, DbGuard::Container(Box::new(container)))
}

/// Run `statements` on `url`.
async fn execute(url: &str, statements: &[&str]) {
    let mut conn = AsyncPgConnection::establish(url)
        .await
        .expect("connect to the shop database");
    for statement in statements {
        diesel::sql_query(*statement)
            .execute(&mut conn)
            .await
            .expect("the statement should run");
    }
}

#[derive(diesel::QueryableByName)]
struct Count {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    n: i64,
}

/// The value of `SELECT count(*) AS n ...` on `url`.
async fn count(url: &str, query: &str) -> i64 {
    let mut conn = AsyncPgConnection::establish(url)
        .await
        .expect("connect to the shop database");
    let rows: Vec<Count> = diesel::sql_query(query)
        .load(&mut conn)
        .await
        .expect("the count should run");
    rows.first().map_or(0, |row| row.n)
}

// ---------------------------------------------------------------------------
// The deploy
// ---------------------------------------------------------------------------

/// The `stored-dag-sweep` binary, running. Drop kills it.
struct Deploy {
    child: Child,
    base: String,
    log: PathBuf,
}

impl Deploy {
    /// Start the binary on a free port and wait until it serves.
    async fn start(database_url: &str) -> Self {
        let port = TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .expect("a free port")
            .port();
        let log = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("sweep-{}.log", suffix()));
        let file = File::create(&log).expect("create the deploy log");
        let child = Command::new(env!("CARGO_BIN_EXE_stored-dag-sweep"))
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .env("AUTUMN_PROFILE", "dev")
            .env("AUTUMN_DATABASE__URL", database_url)
            .env("SHOP_DATABASE_URL", database_url)
            .env("AUTUMN_SERVER__HOST", "127.0.0.1")
            .env("AUTUMN_SERVER__PORT", port.to_string())
            .env_remove("AUTUMN_ENV")
            .stdin(Stdio::null())
            .stdout(file.try_clone().expect("share the log file"))
            .stderr(file)
            .spawn()
            .expect("the deploy binary should spawn");
        let mut deploy = Self {
            child,
            base: format!("http://127.0.0.1:{port}"),
            log,
        };
        deploy.wait_until_ready().await;
        deploy
    }

    async fn wait_until_ready(&mut self) {
        let deadline = Instant::now() + STARTUP_TIMEOUT;
        loop {
            self.assert_running();
            if let Ok(response) = HTTP.get(self.url("/api/harvest/stored-dags")).send().await
                && response.status().is_success()
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the deploy did not start\n{}",
                self.log()
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    /// The process is the one that the test started.
    fn assert_running(&mut self) {
        if let Some(status) = self.child.try_wait().expect("poll the child") {
            panic!("the deploy exited: {status}\n{}", self.log());
        }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    fn api(&self) -> String {
        self.url("/api/harvest")
    }

    /// Post a Vantage form, as a browser on the same origin does.
    async fn form(&self, path: &str, fields: &[(&str, &str)]) -> (u16, String, String) {
        let response = HTTP
            .post(self.url(path))
            .header("sec-fetch-site", "same-origin")
            .header("origin", &self.base)
            .form(fields)
            .send()
            .await
            .expect("the form should post");
        let status = response.status().as_u16();
        let location = response
            .headers()
            .get("location")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        let text = response.text().await.unwrap_or_default();
        (status, location, text)
    }

    async fn get_json(&self, path: &str) -> Value {
        HTTP.get(self.url(path))
            .send()
            .await
            .expect("the request should send")
            .json()
            .await
            .expect("the answer should be JSON")
    }

    /// Wait until `query` counts zero rows. The deploy must stay up.
    async fn wait_for_zero(&mut self, url: &str, query: &str, job: &str) {
        let deadline = Instant::now() + JOB_TIMEOUT;
        loop {
            self.assert_running();
            if count(url, query).await == 0 {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the {job} job did not run\n{}",
                self.log()
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
}

impl Drop for Deploy {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The stack of the thread that runs a `harvest` command. A debug build of
/// the CLI parser needs more than the 2 MiB of a test thread. The `harvest`
/// binary uses the same size.
const CLI_STACK_BYTES: usize = 16 * 1024 * 1024;

/// Run one `harvest` command against the deploy, as the binary does.
fn harvest(deploy: &Deploy, words: &[&str]) {
    let mut all = vec!["harvest".to_owned(), "--base-url".to_owned(), deploy.api()];
    all.extend(words.iter().map(|word| (*word).to_owned()));
    let line = all.join(" ");
    let outcome = std::thread::Builder::new()
        .stack_size(CLI_STACK_BYTES)
        .spawn(move || {
            let words: Vec<&str> = all.iter().map(String::as_str).collect();
            let cli = parse_cli(&words);
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a CLI runtime should build")
                .block_on(run_cli(cli))
                .map_err(|error| error.to_string())
        })
        .expect("the CLI thread should spawn")
        .join()
        .expect("the CLI thread should not panic");
    if let Err(error) = outcome {
        panic!("`{line}` failed: {error}\n{}", deploy.log());
    }
}

fn job_path(file: &str) -> String {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("jobs")
        .join(file)
        .to_string_lossy()
        .into_owned()
}

// ---------------------------------------------------------------------------
// The test
// ---------------------------------------------------------------------------

/// A running deploy takes a new cron job from the CLI and another from
/// Vantage. Neither job needs a build or a restart.
#[tokio::test(flavor = "multi_thread")]
async fn a_running_deploy_takes_new_cron_jobs_with_no_build() {
    let (url, _db) = empty_database().await;
    let mut deploy = Deploy::start(&url).await;
    let pid = deploy.child.id();

    execute(
        &url,
        &[
            "CREATE TABLE carts (id int PRIMARY KEY, age_days int NOT NULL)",
            "INSERT INTO carts VALUES (1, 45), (2, 90), (3, 2)",
            "CREATE TABLE sessions (id int PRIMARY KEY, expired bool NOT NULL)",
            "INSERT INTO sessions VALUES (1, true), (2, true), (3, false)",
        ],
    )
    .await;

    // The CLI path: one publish. The document carries its schedule. The copy
    // fires each second, so the test does not wait for 03:00.
    let nightly = std::fs::read_to_string(job_path("cart_sweep.yaml")).expect("read the cart job");
    assert!(nightly.contains(r#"cron: "0 3 * * *""#), "{nightly}");
    let cart_job = std::env::temp_dir().join(format!("cart_sweep_{}.yaml", suffix()));
    std::fs::write(
        &cart_job,
        nightly.replace(r#"cron: "0 3 * * *""#, r#"cron: "interval:1""#),
    )
    .expect("write the cart job copy");
    let cart_job = cart_job.to_string_lossy().into_owned();
    harvest(&deploy, &["dag", "check", &cart_job]);
    harvest(&deploy, &["dag", "publish", &cart_job, "--activate"]);
    deploy
        .wait_for_zero(
            &url,
            "SELECT count(*) AS n FROM carts WHERE age_days > 30",
            "cart_sweep",
        )
        .await;
    assert_eq!(count(&url, "SELECT count(*) AS n FROM carts").await, 1);

    // The Vantage path: upload, publish and schedule in the browser forms.
    let document =
        std::fs::read_to_string(job_path("session_sweep.yaml")).expect("read the session job");
    let (status, _, text) = deploy
        .form(
            "/api/harvest/ui/stored-dags/check",
            &[("document", &document)],
        )
        .await;
    assert_eq!(status, 200, "{text}");
    let (status, location, text) = deploy
        .form(
            "/api/harvest/ui/stored-dags/publish",
            &[
                ("document", &document),
                ("activate", "on"),
                ("expected", ""),
            ],
        )
        .await;
    assert_eq!(status, 303, "{text}\n{}", deploy.log());
    assert!(
        location.starts_with("dag/session_sweep?flash="),
        "{location}"
    );
    let (status, location, text) = deploy
        .form(
            "/api/harvest/ui/stored-dags/dag/session_sweep/schedule",
            &[
                ("schedule_expr", "interval:1"),
                ("timezone", "UTC"),
                ("input", ""),
            ],
        )
        .await;
    assert_eq!(status, 303, "{text}\n{}", deploy.log());
    assert!(location.contains("flash=Scheduled"), "{location}");
    deploy
        .wait_for_zero(
            &url,
            "SELECT count(*) AS n FROM sessions WHERE expired",
            "session_sweep",
        )
        .await;
    assert_eq!(count(&url, "SELECT count(*) AS n FROM sessions").await, 1);

    // Both schedules target a stored DAG name, and the process never
    // restarted.
    let schedules = deploy
        .get_json("/api/harvest/admin/schedules")
        .await
        .to_string();
    assert!(
        schedules.contains("harvest_stored_dag@cart_sweep"),
        "{schedules}"
    );
    assert!(
        schedules.contains("harvest_stored_dag@session_sweep"),
        "{schedules}"
    );
    deploy.assert_running();
    assert_eq!(deploy.child.id(), pid);
}
