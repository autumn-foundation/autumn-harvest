//! Zero-setup local dev runtime (issue #525).
//!
//! One command brings up a **fully working** local Harvest. It starts an
//! ephemeral Postgres, applies the ordinary embedded migrations, polls with a
//! worker, and serves the management API + Vantage UI. There is no Docker, no
//! hand-authored `compose.yaml`, no `DATABASE_URL` to set and no
//! `diesel migration run` to remember.
//!
//! ```text
//! cargo dev
//! ```
//!
//! # What this is not
//!
//! It is **not** a second storage backend. The cluster it starts is real
//! `PostgreSQL` with the engine's real schema and real migrations. So a
//! workflow that runs here is byte-for-byte the workflow it will be in
//! production. Only the Postgres *lifecycle* is automated. The engine, the
//! event contract and replay do not change. There is no "dev mode lies to you"
//! gap, which is exactly why a SQLite or in-memory backend was rejected.
//!
//! It is also **not** for production, and says so on every start. It refuses
//! anything it cannot show to be a local development database
//! ([`classify_database_url`]). Everything it creates is reclaimed on exit,
//! also after a `SIGKILL`, via [`reap_stale_sessions`].
//!
//! # Layout
//!
//! | Module | Responsibility |
//! |--------|----------------|
//! | [`safety`] | Refuse anything that is not a local development database |
//! | [`discovery`] | Find `PostgreSQL` server binaries already on the machine |
//! | [`acquire`] | Download one when the machine has none (`dev-runtime-managed`) |
//! | [`postgres`] | `initdb` → start → create database → stop → delete |
//! | [`session`] | On-disk session record and the pure reap decision |
//! | [`reaper`] | Reclaim what a killed run left behind |
//! | [`banner`] | The start banner and the copy-pasteable trigger command |
//! | `dsn` | How a DSN is spelled, shared by `safety` and `banner` |
//! | [`sample`] | The built-in `dev_greeting` sample workflow |

pub mod banner;
pub mod discovery;
mod dsn;
pub mod postgres;
pub mod reaper;
pub mod safety;
pub mod sample;
pub mod session;

#[cfg(feature = "dev-runtime-managed")]
pub mod acquire;

use std::path::PathBuf;
use std::sync::Arc;

use autumn_web::config::{ConfigError, Env, OsEnv};
use tokio::sync::Mutex;

use crate::config::{HarvestMode, HarvestModeSource, resolve_harvest_mode_source};

pub use banner::{BannerInputs, StorageDescription, redact_dsn, render_banner};
pub use discovery::{
    DiscoveryEnv, Platform, PostgresBinaries, REQUIRED_TOOLS, candidate_bin_dirs, install_remedy,
    resolve_bin_dir,
};
use postgres::refuse_to_run_as_root;
pub use postgres::{
    EphemeralPostgres, MAX_UNIX_SOCKET_PATH_LEN, ephemeral_dsn, escape_conf_string,
    postgres_conf_lines, running_as_root, unix_socket_path_len, write_private_atomic,
};
#[cfg(target_os = "linux")]
pub use reaper::parse_proc_status_uid;
pub use reaper::{
    proc_stat_is_live, proc_stat_start_time, process_is_alive, process_start_token,
    reap_stale_sessions, rewrite_owner_pid_for_test, session_root,
};
pub use safety::{DatabaseSafety, RefusalReason, SuspicionReason, classify_database_url};
pub use sample::SAMPLE_WORKFLOW;
pub use session::{
    PostmasterIdentity, ReapDecision, SESSION_DIR_PREFIX, SESSION_RECORD_FILE, SESSION_ROOT_PREFIX,
    SessionRecord, SkipReason, decide_reap, effective_postmaster_pid, is_session_dir,
    parse_postmaster_pid, record_is_self_consistent,
};

/// Environment variable naming a database to use instead of provisioning one.
pub const BYO_DATABASE_URL_ENV: &str = "HARVEST_DEV_DATABASE_URL";

/// Everything wrong that can happen bringing the dev runtime up.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DevError {
    /// No `PostgreSQL` server binaries anywhere, and no managed tier compiled in.
    #[error(
        "no PostgreSQL server binaries found (probed {probed} locations). \
         The dev runtime needs a real Postgres to run the engine's real schema — {remedy}"
    )]
    NoPostgresBinaries {
        /// How many directories were probed.
        probed: usize,
        /// The platform-specific remedy.
        remedy: String,
    },

    /// The managed tier could not obtain a `PostgreSQL` build.
    #[error("could not acquire a PostgreSQL build: {detail}")]
    Acquire {
        /// What went wrong, and what to do about it.
        detail: String,
    },

    /// A session file or directory could not be created, read or removed.
    #[error("dev runtime storage at {path}: {source}")]
    SessionDir {
        /// The path involved.
        path: PathBuf,
        /// The underlying I/O error.
        source: std::io::Error,
    },

    /// A Postgres tool could not be executed at all.
    #[error("could not run `{tool}`: {source}")]
    Spawn {
        /// Which tool.
        tool: &'static str,
        /// The underlying I/O error.
        source: std::io::Error,
    },

    /// A Postgres tool ran and failed.
    #[error("`{tool}` failed: {stderr}")]
    Tool {
        /// Which tool.
        tool: &'static str,
        /// Its own stderr, plus the server log where one exists.
        stderr: String,
    },

    /// No loopback port could be reserved for the cluster.
    #[error("could not reserve a local port for the ephemeral Postgres: {source}")]
    ReservePort {
        /// The underlying I/O error.
        source: std::io::Error,
    },

    /// `postmaster.pid` was missing or unreadable after a successful start.
    #[error("the server started but {path} did not contain a process id")]
    PostmasterPid {
        /// The pid file.
        path: PathBuf,
    },

    /// The session record could not be serialised.
    #[error("could not record the dev session: {0}")]
    SessionRecord(#[source] serde_json::Error),

    /// A statement against the ephemeral cluster failed.
    #[error("dev runtime {what} failed: {detail}")]
    Sql {
        /// Which operation.
        what: &'static str,
        /// The rendered database error.
        detail: String,
    },

    /// A blocking task did not join.
    #[error("dev runtime {what} did not complete: {source}")]
    Join {
        /// Which operation.
        what: &'static str,
        /// The join error.
        source: tokio::task::JoinError,
    },

    /// The supplied database is not one the dev runtime will ever touch.
    #[error(
        "refusing to start against this database: {reason}.\n\
         The dev runtime applies migrations and runs a worker against whatever it is \
         pointed at, so it only ever talks to an ephemeral local database. Unset \
         {BYO_DATABASE_URL_ENV} to have one provisioned for you."
    )]
    RefusedDatabase {
        /// Why it was refused.
        reason: RefusalReason,
    },

    /// The supplied database is local but looks production-shaped.
    #[error(
        "refusing to start against this database: {reason}.\n\
         It is on this machine, so if that name really is just a local database, re-run with \
         `--allow-suspicious-database-name`."
    )]
    SuspiciousDatabase {
        /// Why it needs an opt-in.
        reason: SuspicionReason,
    },

    /// The app did not become reachable.
    #[error("the dev runtime's HTTP server did not become ready at {url} within {seconds}s")]
    ServerNotReady {
        /// The URL that was polled.
        url: String,
        /// How long we waited.
        seconds: u64,
    },

    /// The process is `root`, which `PostgreSQL` refuses to run as.
    #[error(
        "refusing to provision a cluster as root — PostgreSQL will not run as root, by design.\n\
         Run as an ordinary user, or point the dev runtime at a database you already have \
         with {BYO_DATABASE_URL_ENV}."
    )]
    RunningAsRoot,

    /// The per-user session root is not one we can trust.
    #[error(
        "refusing to use the dev-runtime session directory {path}: {reason}. \
         It holds records that say which processes to stop and which directories to delete, \
         so it must be private to you"
    )]
    UntrustedSessionRoot {
        /// The offending directory.
        path: PathBuf,
        /// Why it is not trusted.
        reason: &'static str,
    },

    /// The configured HTTP bind address is not loopback.
    #[error(
        "refusing to serve the dev runtime on {host}, which is not loopback. The management \
         API is mounted without authentication because it is only ever reachable from this \
         machine — binding it anywhere else would expose starting and mutating workflows to \
         the network. Use 127.0.0.1 or ::1."
    )]
    NonLoopbackHttpHost {
        /// The host as configured.
        host: String,
    },

    /// The requested HTTP port cannot be bound.
    #[error(
        "cannot bind http://127.0.0.1:{port} ({source}). Something else is already listening \
         there — stop it, or pass `--port <PORT>` (or `--port 0` to have one chosen for you)"
    )]
    HttpPortUnavailable {
        /// The port that was asked for.
        port: u16,
        /// The underlying bind error.
        source: std::io::Error,
    },

    /// The generated Unix socket path is longer than the kernel allows.
    #[error(
        "the ephemeral cluster's socket path would be {len} bytes ({path}), over the {limit}-byte \
         limit a Unix socket address has. Pass a shorter `--session-root` (or set a shorter \
         TMPDIR)"
    )]
    SocketPathTooLong {
        /// The socket directory that does not fit.
        path: PathBuf,
        /// How long the resulting socket path would be.
        len: usize,
        /// The kernel's limit.
        limit: usize,
    },

    /// A cluster could not be shown to have stopped.
    #[error(
        "the ephemeral PostgreSQL (pid {pid}) could not be confirmed stopped, so its data \
         directory was left in place rather than deleted out from under a live server. \
         The next run will reclaim it"
    )]
    StopUnconfirmed {
        /// The postmaster still believed to be running.
        pid: u32,
    },

    /// The thread the HTTP server runs on could not be started.
    #[error("could not start the dev runtime's server thread: {source}")]
    ServerThread {
        /// The underlying I/O error.
        source: std::io::Error,
    },

    /// Ambient Harvest configuration could not be read (issue #1291).
    ///
    /// Checked before the safety gate, since the gate needs to know which
    /// storage topology to gate in the first place.
    #[error("could not read ambient Harvest configuration: {0}")]
    HarvestConfig(#[from] ConfigError),

    /// Ambient Harvest configuration selects `split`/`external` storage
    /// (issue #1291).
    ///
    /// [`safety::classify_database_url`] only ever gates the **application**
    /// database. Under `split`/`external`, Harvest storage is a second,
    /// independently resolved database. That gate never sees it. An ambient
    /// `harvest.mode` could point a worker at an unclassified, possibly
    /// remote database. The dev runtime owns exactly one ephemeral cluster
    /// and has no second database to offer. It refuses here instead.
    #[error(
        "refusing to start: {mode_source} sets harvest.mode = {mode:?}. The dev runtime supports \
         embedded storage only — it owns one ephemeral Postgres cluster and has no second \
         database for split or external Harvest storage. Unset it, or set it to \"embedded\", \
         to run `cargo dev`."
    )]
    UnsupportedHarvestMode {
        /// The mode ambient configuration selected.
        mode: HarvestMode,
        /// Where that value came from.
        ///
        /// Named `mode_source`, not `source`: `thiserror` treats a field
        /// literally named `source` as this error's cause, which
        /// [`HarvestModeSource`] is not.
        mode_source: HarvestModeSource,
    },

    /// The server thread panicked while building or running the app.
    ///
    /// [`ServerThread`] catches the panic so the caller learns the real
    /// cause. Without it, only `ServerNotReady` is visible once the
    /// readiness poll gives up.
    ///
    /// One known source: `register_plugin_migrations`'s own backstop
    /// assertion (issue #1291). Ambient Harvest configuration can change to
    /// `split` or `external` in the narrow window after
    /// [`refuse_unsupported_harvest_mode`] last checked it, but before the
    /// plugin finishes building.
    #[error("the dev runtime's server thread panicked: {message}")]
    ServerPanicked {
        /// The panic payload, downcast to text where possible.
        message: String,
    },
}

/// How the dev runtime should come up.
#[derive(Debug, Clone)]
pub struct DevRuntimeConfig {
    /// Use this database instead of provisioning one. Still goes through the
    /// safety gate.
    pub database_url: Option<String>,
    /// Accept a loopback database whose *name* looks production-shaped.
    ///
    /// There is deliberately no equivalent for a remote host. A local database
    /// called `myapp_production` is ordinary. A dev runtime pointed at
    /// `db.prod.internal` never is.
    pub allow_suspicious_database_name: bool,
    /// HTTP port. `0` asks the kernel for a free one.
    pub http_port: u16,
    /// HTTP bind address. Loopback, and there is no reason to change it.
    pub http_host: String,
    /// Where session directories are created. Defaults to the system temp dir.
    pub session_root: Option<PathBuf>,
    /// Where the management API and UI are mounted.
    pub api_path: String,
}

impl Default for DevRuntimeConfig {
    fn default() -> Self {
        Self {
            database_url: None,
            allow_suspicious_database_name: false,
            http_port: 3000,
            http_host: "127.0.0.1".to_owned(),
            session_root: None,
            api_path: "/api/harvest".to_owned(),
        }
    }
}

impl DevRuntimeConfig {
    /// Layer the `HARVEST_DEV_*` environment variables over these settings.
    #[must_use]
    pub fn with_env_overrides(mut self) -> Self {
        if let Ok(url) = std::env::var(BYO_DATABASE_URL_ENV)
            && !url.trim().is_empty()
        {
            self.database_url = Some(url);
        }
        if let Ok(raw) = std::env::var("HARVEST_DEV_PORT") {
            let raw = raw.trim();
            if !raw.is_empty() {
                match raw.parse() {
                    Ok(port) => self.http_port = port,
                    // Silently falling back to 3000 makes `HARVEST_DEV_PORT=abc`
                    // look like it worked and then collide with whatever is on
                    // 3000. `--port abc` already errors; match it.
                    Err(_) => eprintln!(
                        "harvest-dev: ignoring HARVEST_DEV_PORT={raw:?} — not a port number"
                    ),
                }
            }
        }
        self
    }
}

/// A running dev runtime.
///
/// Owns the ephemeral cluster and the HTTP server; [`shutdown`](Self::shutdown)
/// stops both and reclaims the storage.
pub struct DevRuntime {
    api_url: String,
    ui_url: String,
    banner: String,
    /// `None` once teardown has taken it, so a double shutdown is a no-op. The
    /// two teardown paths, this one and Autumn's `on_shutdown` hook, can race
    /// harmlessly. Exactly one of them wins.
    postgres: Arc<Mutex<Option<EphemeralPostgres>>>,
    server: ServerThread,
}

impl DevRuntime {
    /// Bring the whole runtime up: storage, migrations, worker, API and UI.
    ///
    /// # Errors
    ///
    /// [`DevError`] for a refused database, unavailable Postgres binaries, a
    /// cluster that will not start, or an HTTP server that never becomes ready.
    pub async fn start(config: DevRuntimeConfig) -> Result<Self, DevError> {
        // Before anything else: ambient Harvest configuration
        // (`AUTUMN_HARVEST__MODE`, `autumn.toml`) can select a dedicated
        // Harvest database that `classify_database_url` never sees (issue
        // #1291). The dev runtime cannot honour that topology, so check for
        // it before touching a port, a file, or a database.
        refuse_unsupported_harvest_mode(&OsEnv)?;

        // Before anything binds: `http_host` is a public field documented as
        // loopback-only, so enforce it here.
        require_loopback_http_host(&config.http_host)?;

        // The port is settled FIRST, before any cluster exists. On a bind
        // failure autumn-web calls `process::exit(1)`. That skips every
        // destructor and both teardown paths. So a busy port would leak a
        // postmaster and its data directory outright. A failure here costs
        // nothing.
        let http_port = reserve_http_port(&config.http_host, config.http_port)?;

        let (database_url, storage, postgres) = provision_storage(&config).await?;
        let postgres = Arc::new(Mutex::new(postgres));

        // The mode check above could not be PROVEN to still hold across
        // provisioning. `autumn.toml` is a file this dev runtime does not
        // own, and provisioning is the long step (issue #1291). Re-check
        // now, while this code can still run teardown. The window narrows
        // from the whole provisioning duration down to the microseconds
        // before the server starts. This mirrors the port reservation below,
        // re-proven rather than trusted from before provisioning.
        if let Err(error) = refuse_unsupported_harvest_mode(&OsEnv) {
            return Err(abandon_cluster(&postgres, error).await);
        }

        // The reservation above could not be *held* across provisioning,
        // because autumn-web binds this same port itself. Provisioning is the
        // long step. Two `cargo dev` runs that both found 3000 free both arrive
        // here. The loser reaches autumn-web's bind-failure `process::exit(1)`.
        // That skips every destructor and strands the cluster it just built.
        // Re-prove the port now, while this code can still run teardown. The
        // window narrows from seconds of provisioning to the microseconds
        // before the server binds.
        let http_port = match reconfirm_http_port(&config.http_host, config.http_port, http_port) {
            Ok(port) => port,
            Err(error) => return Err(abandon_cluster(&postgres, error).await),
        };

        let base = format!("http://{}", http_authority(&config.http_host, http_port));
        let api_url = format!("{base}{}", config.api_path);
        let ui_url = format!("{api_url}/ui");

        let server = match spawn_server(&config, &database_url, http_port, Arc::clone(&postgres)) {
            Ok(server) => server,
            Err(error) => return Err(abandon_cluster(&postgres, error).await),
        };

        let banner = render_banner(&BannerInputs {
            ui_url: ui_url.clone(),
            api_url: api_url.clone(),
            sample_workflow: SAMPLE_WORKFLOW.to_owned(),
            storage,
        });

        let runtime = Self {
            api_url,
            ui_url,
            banner,
            postgres,
            server,
        };
        if let Err(error) = runtime.wait_until_ready().await {
            // Same rule: a runtime that never became usable must still take its
            // cluster with it. If that fails, report it too, not only the
            // readiness failure.
            if let Err(teardown) = runtime.shutdown().await {
                report_leaked_teardown(&teardown);
            }
            return Err(error);
        }
        Ok(runtime)
    }

    /// Base URL of the management API.
    #[must_use]
    pub fn api_url(&self) -> &str {
        &self.api_url
    }

    /// URL of the Vantage dashboard.
    #[must_use]
    pub fn ui_url(&self) -> &str {
        &self.ui_url
    }

    /// The start banner, already rendered.
    #[must_use]
    pub fn banner(&self) -> &str {
        &self.banner
    }

    /// Block until the process is asked to stop.
    ///
    /// `SIGTERM` as well as `Ctrl-C`: an IDE's stop button, `timeout`, and every
    /// process supervisor send the former. Waiting only on `Ctrl-C` left the
    /// binary blocked forever after autumn-web's own handler had already torn
    /// the server down.
    pub async fn wait_for_shutdown_signal() {
        #[cfg(unix)]
        {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
            if let Some(term) = term.as_mut() {
                tokio::select! {
                    () = async { let _ = tokio::signal::ctrl_c().await; } => {}
                    _ = term.recv() => {}
                }
            } else {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
    }

    /// Stop the server and reclaim every byte of ephemeral state.
    ///
    /// # Errors
    ///
    /// [`DevError`] if the cluster could not be stopped or its directory could
    /// not be removed. Those two failures leave state behind, so they are
    /// reported, not swallowed.
    pub async fn shutdown(mut self) -> Result<(), DevError> {
        self.server.stop().await;
        let taken = self.postgres.lock().await.take();
        match taken {
            Some(postgres) => postgres.shutdown().await,
            None => Ok(()),
        }
    }

    /// Poll the health endpoint until the app answers.
    async fn wait_until_ready(&self) -> Result<(), DevError> {
        const READY_TIMEOUT_SECS: u64 = 180;
        let url = format!("{}/health", self.api_url);
        let client = health_probe_client();
        let deadline =
            std::time::Instant::now() + std::time::Duration::from_secs(READY_TIMEOUT_SECS);
        while std::time::Instant::now() < deadline {
            // A server that has already exited will never answer, and waiting
            // out the full budget for it only buries the real failure.
            if self.server.has_exited() {
                break;
            }
            if let Ok(response) = client.get(&url).send().await
                && response.status().is_success()
            {
                return Ok(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        // A panic is the real cause of the exit above. Report it instead of
        // the generic timeout, which names no cause at all.
        if let Some(message) = self.server.panic_message() {
            return Err(DevError::ServerPanicked { message });
        }
        Err(DevError::ServerNotReady {
            url,
            seconds: READY_TIMEOUT_SECS,
        })
    }
}

impl std::fmt::Debug for DevRuntime {
    /// Deliberately hand-written: a derived `Debug` would print the
    /// `EphemeralPostgres` behind the mutex, and its `database_url` carries the
    /// generated superuser password.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DevRuntime")
            .field("api_url", &self.api_url)
            .field("ui_url", &self.ui_url)
            .finish_non_exhaustive()
    }
}

impl Drop for DevRuntime {
    /// Backstop for a `DevRuntime` dropped without `shutdown()` — a panicking
    /// test, an early `?`.
    ///
    /// Without this, a drop detaches the server thread. The last `Arc` to the
    /// cluster lives inside that thread's task. So `EphemeralPostgres`'s own
    /// `Drop` may never run before the process exits. Every failing run of the
    /// end-to-end test leaked a postmaster.
    fn drop(&mut self) {
        if let Some(stop) = self.server.stop.take() {
            let _ = stop.send(());
        }
        // `try_lock`: nothing else can hold this during the drop, and a block
        // here would be worse than a skipped teardown.
        if let Ok(mut guard) = self.postgres.try_lock()
            && let Some(postgres) = guard.take()
        {
            // Dropping it runs `EphemeralPostgres`'s own synchronous teardown.
            drop(postgres);
        }
        if let Some(handle) = self.server.handle.take() {
            let _ = handle.join();
        }
    }
}

/// The OS thread the Autumn app runs on, plus the channel that stops it.
///
/// A dedicated thread with its own Tokio runtime, not a `tokio::spawn`.
/// `AppBuilder::run`'s future is not provably `Send`. rustc cannot infer the
/// higher-ranked lifetime through one of autumn-web's internal closures, so it
/// rejects the spawn outright. `Runtime::block_on` carries no such bound. The
/// thread also isolates the dev server's runtime from the caller's. So a test
/// can start and stop one from inside its own `#[tokio::test]` runtime.
struct ServerThread {
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    handle: Option<std::thread::JoinHandle<()>>,
    exited: Arc<std::sync::atomic::AtomicBool>,
    /// The panic payload, if the thread's app body panicked. Read by
    /// [`DevRuntime::wait_until_ready`] once `exited` is observed, so a
    /// caller learns the real cause instead of only a readiness timeout.
    panic_message: Arc<std::sync::Mutex<Option<String>>>,
}

impl ServerThread {
    fn has_exited(&self) -> bool {
        self.exited.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The stored panic message, if the app body panicked.
    fn panic_message(&self) -> Option<String> {
        self.panic_message
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Ask the server to stop, then wait for its thread.
    ///
    /// Best-effort by design. A server thread that never returns must not
    /// block the reclaim of the database, which is the part that actually
    /// leaks.
    async fn stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let Some(handle) = self.handle.take() else {
            return;
        };
        if let Err(error) = tokio::task::spawn_blocking(move || handle.join()).await {
            tracing::warn!(%error, "dev runtime: the server thread did not join");
        }
    }
}

/// Resolve storage: either the developer's database (gated) or a fresh
/// ephemeral cluster.
async fn provision_storage(
    config: &DevRuntimeConfig,
) -> Result<(String, StorageDescription, Option<EphemeralPostgres>), DevError> {
    if let Some(url) = config.database_url.as_deref() {
        match classify_database_url(url) {
            DatabaseSafety::Allowed => {}
            DatabaseSafety::Suspicious(reason) => {
                if !config.allow_suspicious_database_name {
                    return Err(DevError::SuspiciousDatabase { reason });
                }
                // `eprintln!` as well as `tracing`: at this point in boot no
                // subscriber is installed. autumn-web installs its own later,
                // on the server thread. So a tracing-only warning is silently
                // dropped, and AC4 calls for a loud, unmissable one.
                eprintln!(
                    "harvest-dev: WARNING — proceeding against a production-shaped database \
                     name: {reason}"
                );
                tracing::warn!(
                    %reason,
                    "dev runtime: proceeding against a production-shaped local database name"
                );
            }
            DatabaseSafety::Refused(reason) => {
                return Err(DevError::RefusedDatabase { reason });
            }
        }
        return Ok((
            url.to_owned(),
            StorageDescription::BringYourOwn {
                redacted_dsn: redact_dsn(url),
            },
            None,
        ));
    }

    // Before the reaper, not after. A stale session record names a `bin_dir`,
    // and `stop_orphan` executes its `pg_ctl`. As `root`, this process would
    // read one out of a `harvest-dev-0` that an unprivileged local user
    // pre-created. Provisioning as `root` cannot work anyway. So refuse it
    // here, before this process has done anything.
    refuse_to_run_as_root()?;

    // Reclaim anything a killed predecessor left behind before adding to it.
    let root = reaper::session_root(
        &config
            .session_root
            .clone()
            .unwrap_or_else(std::env::temp_dir),
    )?;
    match reap_stale_sessions(&root) {
        Ok(0) => {}
        Ok(reclaimed) => tracing::info!(reclaimed, "dev runtime: reclaimed abandoned sessions"),
        Err(error) => tracing::warn!(%error, "dev runtime: could not scan for abandoned sessions"),
    }

    let binaries = resolve_binaries().await?;
    let postgres = EphemeralPostgres::start(&binaries, config).await?;
    let url = postgres.database_url().to_owned();
    let storage = StorageDescription::Provisioned {
        version: postgres.version().to_owned(),
        data_dir: postgres.session_dir().join("data"),
    };
    Ok((url, storage, Some(postgres)))
}

/// An installed Postgres if there is one, otherwise the managed tier.
// Only the `dev-runtime-managed` arm awaits; the signature stays uniform so the
// call site does not need its own `cfg`.
#[cfg_attr(not(feature = "dev-runtime-managed"), allow(clippy::unused_async))]
async fn resolve_binaries() -> Result<PostgresBinaries, DevError> {
    match PostgresBinaries::discover() {
        Ok(binaries) => {
            tracing::debug!(
                bin_dir = %binaries.bin_dir().display(),
                "dev runtime: using an installed PostgreSQL"
            );
            Ok(binaries)
        }
        #[cfg(feature = "dev-runtime-managed")]
        Err(_) => acquire::acquire_postgres_binaries().await,
        #[cfg(not(feature = "dev-runtime-managed"))]
        Err(error) => Err(error),
    }
}

/// Give up on a start that has already provisioned a cluster, taking the
/// cluster with it.
///
/// The cluster is up, so never leak it behind a later failure. `take()` into a
/// local first. A guard held across the awaited shutdown is the classic
/// deadlock shape, and the `on_shutdown` hook contends for this very lock. The
/// error passes through, so callers read as `return Err(...)`.
///
/// The start error stays the one returned — it is the cause. But a teardown
/// failure on top of it must not be silent (issue #1299). The caller sees
/// only `error`, so a lost cluster with no report of it would be invisible.
async fn abandon_cluster(
    postgres: &Arc<Mutex<Option<EphemeralPostgres>>>,
    error: DevError,
) -> DevError {
    let taken = postgres.lock().await.take();
    if let Some(postgres) = taken
        && let Err(teardown) = postgres.shutdown().await
    {
        report_leaked_teardown(&teardown);
    }
    error
}

/// Report a teardown failure so a leaked cluster is never silent.
///
/// Shared by every path that gives up on an already-started cluster:
/// [`abandon_cluster`], and the readiness-failure path in
/// [`DevRuntime::start`]. The two cannot drift apart again (issue #1299).
fn report_leaked_teardown(error: &DevError) {
    tracing::error!(%error, "dev runtime: storage was left behind");
    eprintln!("{}", leaked_teardown_message(error));
}

/// The stderr line [`report_leaked_teardown`] prints.
///
/// Split out so its wording is a plain, testable function rather than
/// something only observable by capturing process output.
fn leaked_teardown_message(error: &DevError) -> String {
    format!("harvest-dev: storage was left behind: {error}")
}

/// Refuse to start if ambient Harvest configuration selects `split`/`external`
/// storage (issue #1291).
///
/// Pure over an injected [`Env`] so the decision is unit-testable without
/// process environment variables — [`DevRuntime::start`] calls this with
/// [`OsEnv`], the real process environment.
fn refuse_unsupported_harvest_mode(env: &dyn Env) -> Result<(), DevError> {
    let (mode, mode_source) = resolve_harvest_mode_source(env)?;
    match mode {
        HarvestMode::Embedded => Ok(()),
        HarvestMode::Split | HarvestMode::External => {
            Err(DevError::UnsupportedHarvestMode { mode, mode_source })
        }
    }
}

/// Refuse to serve anywhere but loopback.
///
/// `DevRuntimeConfig::http_host` is public and documented as loopback-only.
/// But a doc comment is not an enforcement. A library caller could set
/// `0.0.0.0`, `::` or a LAN interface. That matters more here than in most
/// servers. `run_app` mounts the management router with `.api(...)`, **not**
/// `api_with_auth`. The dev runtime is unauthenticated precisely because it is
/// unreachable, so the two facts must stay true together.
///
/// Every address the host resolves to must be loopback. A host that cannot be
/// resolved is refused, not assumed. Proof of loopback is the point, and an
/// unprovable host is not a proof.
fn require_loopback_http_host(host: &str) -> Result<(), DevError> {
    use std::net::ToSocketAddrs as _;

    let refuse = || DevError::NonLoopbackHttpHost {
        host: host.to_owned(),
    };
    // Port 0 only to satisfy the resolver; nothing is bound here.
    let mut resolved = (host, 0u16)
        .to_socket_addrs()
        .map_err(|_| refuse())?
        .peekable();
    if resolved.peek().is_none() {
        return Err(refuse());
    }
    if resolved.any(|address| !address.ip().is_loopback()) {
        return Err(refuse());
    }
    Ok(())
}

/// The `host:port` authority for a URL, bracketing an IPv6 literal.
///
/// `::1` is a perfectly valid loopback host. `format!("http://{host}:{port}")`
/// turns it into `http://::1:3000`, which no URL parser accepts. The readiness
/// poll then never succeeds. The runtime reports `ServerNotReady` after its
/// full budget, and the message omits the real cause.
#[must_use]
pub fn http_authority(host: &str, port: u16) -> String {
    // A name or an IPv4 literal needs no brackets; only an IPv6 literal does,
    // and it is identified by parsing, not by counting colons.
    if host.starts_with('[') || host.parse::<std::net::Ipv6Addr>().is_err() {
        return format!("{host}:{port}");
    }
    format!("[{host}]:{port}")
}

/// Settle the HTTP port, proving it is bindable.
///
/// `0` asks the kernel to choose. A concrete port is bound and released. So
/// "something else is already on 3000" becomes a legible error here. Otherwise
/// it is a `process::exit(1)` deep inside autumn-web's boot. That skips every
/// destructor and strands the cluster that the caller is about to create.
fn reserve_http_port(host: &str, requested: u16) -> Result<u16, DevError> {
    // Bind the host that the server uses, not a hard-coded `127.0.0.1`.
    // Otherwise `--http-host ::1` proves a port free on the wrong interface.
    let listener = std::net::TcpListener::bind((host, requested)).map_err(|source| {
        DevError::HttpPortUnavailable {
            port: requested,
            source,
        }
    })?;
    let port = listener
        .local_addr()
        .map_err(|source| DevError::ReservePort { source })?
        .port();
    drop(listener);
    Ok(port)
}

/// Prove the settled port again after provisioning.
///
/// A port that the caller named stays a refusal when another process took it.
/// With `0` the caller accepts any port. So a lost port is replaced by a new
/// one, and the run does not fail for a choice that the kernel made.
fn reconfirm_http_port(host: &str, requested: u16, settled: u16) -> Result<u16, DevError> {
    match reserve_http_port(host, settled) {
        Err(DevError::HttpPortUnavailable { .. }) if requested == 0 => reserve_http_port(host, 0),
        outcome => outcome,
    }
}

/// Build and run the Autumn app carrying `HarvestPlugin` and the sample.
///
/// Configuration goes in through Autumn's own [`ConfigLoader`] seam, not through
/// the process environment. `std::env::set_var` is `unsafe` and unsound once
/// other threads exist. This runs inside a Tokio runtime that already has them.
///
/// [`ConfigLoader`]: autumn_web::config::ConfigLoader
fn spawn_server(
    config: &DevRuntimeConfig,
    database_url: &str,
    http_port: u16,
    postgres: Arc<Mutex<Option<EphemeralPostgres>>>,
) -> Result<ServerThread, DevError> {
    let loader = DevConfigLoader {
        database_url: database_url.to_owned(),
        host: config.http_host.clone(),
        port: http_port,
    };
    let api_path = config.api_path.clone();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let exited = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let exited_in_thread = Arc::clone(&exited);
    let panic_message = Arc::new(std::sync::Mutex::new(None::<String>));
    let panic_message_in_thread = Arc::clone(&panic_message);

    let handle = std::thread::Builder::new()
        .name("harvest-dev-server".to_owned())
        .spawn(move || {
            // A guard, not a trailing store: a panicking server thread must
            // still mark itself finished. Otherwise `wait_until_ready` burns its
            // whole 180-second budget on a thread that is already dead.
            let _exit_guard = ExitedOnDrop(exited_in_thread);
            let runtime = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(error) => {
                    tracing::error!(%error, "dev runtime: could not build the server runtime");
                    return;
                }
            };
            // Caught, not left to unwind. A panic here (issue #1291's own
            // backstop assertion, among others) would otherwise stay
            // invisible. The readiness poll would only report a generic
            // `ServerNotReady`, once it gives up on a thread that already
            // died.
            run_catching_panic(
                || {
                    runtime.block_on(async move {
                        tokio::select! {
                            () = run_app(loader, api_path, postgres) => {}
                            _ = stop_rx => {}
                        }
                    });
                },
                &panic_message_in_thread,
            );
            // Bounded, but generously: `pg_ctl stop --wait` is allowed 90
            // seconds, so a 5-second budget here could abandon a teardown
            // half-done and then report success.
            runtime.shutdown_timeout(std::time::Duration::from_secs(120));
        })
        .map_err(|source| DevError::ServerThread { source })?;

    Ok(ServerThread {
        stop: Some(stop_tx),
        handle: Some(handle),
        exited,
        panic_message,
    })
}

/// Run `body`, catching a panic and recording it rather than propagating it.
///
/// Split out of `spawn_server` so this mechanism is unit-testable on its own,
/// without a real Tokio runtime or `autumn-web` app behind it.
fn run_catching_panic(body: impl FnOnce(), panic_message: &std::sync::Mutex<Option<String>>) {
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(body)) {
        let message = panic_payload_message(&*payload);
        tracing::error!(%message, "dev runtime: the server thread panicked");
        *panic_message
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(message);
    }
}

/// Render a panic payload as text.
///
/// `panic!`/`assert!` always carry `&str` or `String`. Anything else is a
/// deliberate panic with a custom payload type, which this names rather than
/// guesses at.
fn panic_payload_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        return (*message).to_owned();
    }
    if let Some(message) = payload.downcast_ref::<String>() {
        return message.clone();
    }
    "non-string panic payload".to_owned()
}

/// The app's own boot-and-serve body.
async fn run_app(
    loader: DevConfigLoader,
    api_path: String,
    postgres: Arc<Mutex<Option<EphemeralPostgres>>>,
) {
    let dashboard_path = sample::DevDashboardPath(format!("{api_path}/ui"));
    // The `run` future is large since autumn-web 0.8, so it is boxed.
    // That keeps it off the stack and satisfies `clippy::large_futures`.
    Box::pin(
        autumn_web::app()
            .with_config_loader(loader)
            // `AppBuilder::run` asserts at least one route is registered, and the
            // plugin's management API mounts through `nest`, which does not count.
            // This is a landing redirect to the dashboard AND the thing that makes
            // the app boot at all.
            .routes(sample::routes())
            .with_extension(dashboard_path)
            .plugin(
                crate::HarvestPlugin::new()
                    .workflows(sample::workflows())
                    .activities(sample::activities())
                    .worker(autumn_harvest::WorkerConfig::default())
                    .api(api_path)
                    // Issue #1291: a backstop against ambient Harvest config
                    // changing between the checks in `DevRuntime::start` and
                    // this plugin actually building and starting.
                    .require_embedded_harvest_mode(),
            )
            .run(),
    )
    .await;
    // Deliberately NO `on_shutdown` teardown hook. It looks like belt and
    // braces, but it is a race. On Ctrl-C, this thread's hook and
    // `DevRuntime::shutdown` both reach for the same `Option`. The loser
    // reports success for work that the winner may have truncated. The server
    // thread is cancelled and its runtime gets a 5 s budget, but
    // `pg_ctl stop --wait` is allowed 90. Teardown has exactly one owner:
    // `DevRuntime::shutdown`, plus `Drop` as the panic-path backstop.
    let _ = postgres;
}

/// Marks the server thread finished on the way out, panic or not.
struct ExitedOnDrop(Arc<std::sync::atomic::AtomicBool>);

impl Drop for ExitedOnDrop {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Feeds the dev runtime's resolved settings to Autumn.
#[derive(Debug, Clone)]
struct DevConfigLoader {
    database_url: String,
    host: String,
    port: u16,
}

impl autumn_web::config::ConfigLoader for DevConfigLoader {
    // Not an `async fn`: the body never awaits, so it is a ready value dressed
    // up as a future. `unused_async_trait_impl` (clippy 1.98) says so.
    fn load(
        &self,
    ) -> impl std::future::Future<
        Output = Result<autumn_web::config::AutumnConfig, autumn_web::config::ConfigError>,
    > + Send {
        let mut config = autumn_web::config::AutumnConfig {
            // `dev` makes Autumn *apply* pending migrations, not only report
            // them. The Docker quickstart sets the same switch by hand. It is
            // the reason no `diesel migration run` is needed.
            profile: Some("dev".to_owned()),
            ..autumn_web::config::AutumnConfig::default()
        };
        config.server.host.clone_from(&self.host);
        config.server.port = self.port;
        config.database.url = Some(self.database_url.clone());
        config.database.auto_migrate = Some(true);
        std::future::ready(Ok(config))
    }
}

#[cfg(test)]
mod harvest_mode_gate_tests {
    //! Issue #1291: the dev runtime owns one ephemeral cluster and cannot
    //! honour a dedicated Harvest database. Ambient `split`/`external`
    //! configuration must refuse startup rather than run unclassified.

    use autumn_web::config::MockEnv;

    use super::{HarvestModeSource, refuse_unsupported_harvest_mode};
    use crate::config::HarvestMode;
    use crate::dev::DevError;

    #[test]
    fn embedded_mode_is_allowed() {
        let env = MockEnv::new();
        refuse_unsupported_harvest_mode(&env).expect("the default mode must be allowed");
    }

    #[test]
    fn split_mode_from_the_environment_is_refused_and_named() {
        let env = MockEnv::new().with("AUTUMN_HARVEST__MODE", "split");

        let error = refuse_unsupported_harvest_mode(&env).expect_err("split mode must be refused");
        let message = error.to_string();

        match error {
            DevError::UnsupportedHarvestMode { mode, mode_source } => {
                assert_eq!(mode, HarvestMode::Split);
                assert_eq!(mode_source, HarvestModeSource::Env);
            }
            other => panic!("expected UnsupportedHarvestMode, got {other}"),
        }
        assert!(
            message.contains("AUTUMN_HARVEST__MODE"),
            "the refusal must name the responsible variable: {message}"
        );
    }

    #[test]
    fn external_mode_from_a_config_file_is_refused_and_named() {
        let dir = std::env::temp_dir().join(format!(
            "autumn-harvest-plugin-mode-gate-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).expect("temp dir should be created");
        let config_path = dir.join("autumn.toml");
        std::fs::write(
            &config_path,
            "[harvest]\nmode = \"external\"\n\n[harvest.database]\nurl = \"postgres://h:h@localhost/h\"\n",
        )
        .expect("config file should be written");
        let env = MockEnv::new().with("AUTUMN_MANIFEST_DIR", dir.to_string_lossy().as_ref());

        let error =
            refuse_unsupported_harvest_mode(&env).expect_err("external mode must be refused");
        let message = error.to_string();

        match error {
            DevError::UnsupportedHarvestMode { mode, mode_source } => {
                assert_eq!(mode, HarvestMode::External);
                assert_eq!(
                    mode_source,
                    HarvestModeSource::ConfigFile(config_path.clone())
                );
            }
            other => panic!("expected UnsupportedHarvestMode, got {other}"),
        }
        assert!(
            message.contains(&config_path.display().to_string()),
            "the refusal must name the responsible file: {message}"
        );
    }
}

#[cfg(test)]
mod server_panic_tests {
    //! A panicking server thread must surface its cause, not just
    //! `ServerNotReady` (issue #1291).
    //!
    //! `register_plugin_migrations`'s backstop assertion panics on this
    //! thread. This happens if ambient Harvest configuration changes in the
    //! narrow window that the other checks cannot close.

    use super::{panic_payload_message, run_catching_panic};

    #[test]
    fn a_string_literal_panic_is_captured_verbatim() {
        let panic_message = std::sync::Mutex::new(None);

        run_catching_panic(|| panic!("boom"), &panic_message);

        assert_eq!(panic_message.into_inner().unwrap().as_deref(), Some("boom"));
    }

    #[test]
    fn a_formatted_panic_is_captured_verbatim() {
        let panic_message = std::sync::Mutex::new(None);

        run_catching_panic(|| panic!("mode was {:?}", "split"), &panic_message);

        assert_eq!(
            panic_message.into_inner().unwrap().as_deref(),
            Some("mode was \"split\"")
        );
    }

    #[test]
    fn a_body_that_does_not_panic_leaves_no_message() {
        let panic_message = std::sync::Mutex::new(None);

        run_catching_panic(|| (), &panic_message);

        assert_eq!(panic_message.into_inner().unwrap(), None);
    }

    #[test]
    fn a_non_string_payload_gets_a_named_fallback() {
        let payload: Box<dyn std::any::Any + Send> = Box::new(42_i32);

        assert_eq!(panic_payload_message(&*payload), "non-string panic payload");
    }

    #[test]
    fn a_str_payload_downcasts_to_its_text() {
        let payload: Box<dyn std::any::Any + Send> = Box::new("boom");

        assert_eq!(panic_payload_message(&*payload), "boom");
    }
}

/// Limit on one readiness probe, connect phase included (issue #1832).
const HEALTH_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);
/// Limit on the connect phase of one readiness probe (issue #1832).
const HEALTH_PROBE_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);

/// The client for the readiness probe in `wait_until_ready`.
///
/// Each probe ends within [`HEALTH_PROBE_TIMEOUT`]. Without it, a server
/// that accepts but never answers holds the loop past its deadline.
#[expect(
    clippy::expect_used,
    reason = "only a TLS backend that cannot start fails here, and `Client::new` panics on that too"
)]
fn health_probe_client() -> reqwest::Client {
    crate::http::client_builder()
        .timeout(HEALTH_PROBE_TIMEOUT)
        .connect_timeout(HEALTH_PROBE_CONNECT_TIMEOUT)
        .build()
        .expect("a reqwest client with two timeouts must build")
}

#[cfg(test)]
mod health_probe_client_tests {
    //! Issue #1832. A probe with no timeout can hang on a server that accepts
    //! but never answers. The readiness deadline then never fires.

    use super::health_probe_client;
    use std::time::{Duration, Instant};

    #[tokio::test]
    async fn a_probe_to_a_black_hole_fails_within_the_probe_timeout() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        // Keep each accepted socket open, and never answer.
        let black_hole = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let _open = socket;
                    std::future::pending::<()>().await;
                });
            }
        });

        let started = Instant::now();
        let outcome = tokio::time::timeout(
            Duration::from_secs(10),
            health_probe_client()
                .get(format!("http://{addr}/health"))
                .send(),
        )
        .await
        .expect("the probe must give up on its own, not hang");
        black_hole.abort();

        assert!(
            outcome.as_ref().is_err_and(reqwest::Error::is_timeout),
            "expected a timeout, got {outcome:?}"
        );
        assert!(started.elapsed() < Duration::from_secs(5));
    }
}

#[cfg(test)]
mod leaked_teardown_tests {
    //! Issue #1299. `abandon_cluster` used to discard a teardown failure with
    //! `.ok()`, unlike the readiness-failure path in `DevRuntime::start`. Both
    //! now share `report_leaked_teardown`; this pins the message it prints.

    use super::{DevError, leaked_teardown_message};

    #[test]
    fn the_message_names_the_teardown_failure() {
        let error = DevError::StopUnconfirmed { pid: 4243 };

        let message = leaked_teardown_message(&error);

        assert!(
            message.starts_with("harvest-dev: storage was left behind: "),
            "{message}"
        );
        assert!(message.contains("4243"), "{message}");
    }
}

#[cfg(test)]
mod reconfirm_http_port_tests {
    //! Another process can take the HTTP port while Postgres is provisioned.
    //! The outcome depends on who chose that port.

    use super::{DevError, reconfirm_http_port};

    #[test]
    fn a_lost_kernel_chosen_port_is_replaced() {
        let held = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("bind");
        let lost = held.local_addr().expect("addr").port();

        let port = reconfirm_http_port("127.0.0.1", 0, lost).expect("a new port");

        assert_ne!(port, lost);
        assert_ne!(port, 0);
    }

    #[test]
    fn a_lost_named_port_is_refused() {
        let held = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("bind");
        let lost = held.local_addr().expect("addr").port();

        let error = reconfirm_http_port("127.0.0.1", lost, lost).expect_err("a taken port");

        assert!(
            matches!(error, DevError::HttpPortUnavailable { port, .. } if port == lost),
            "{error}"
        );
    }
}
