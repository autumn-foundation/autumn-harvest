//! Migration registration and the startup migration checks.

use autumn_web::app::AppBuilder;
use autumn_web::config::AutumnConfig;
use autumn_web::error::AutumnError;
use autumn_web::migrate::{EmbeddedMigrations, embed_migrations};

use crate::config::{HarvestMode, HarvestRuntimeConfig};

const HARVEST_MIGRATIONS: EmbeddedMigrations = autumn_harvest::MIGRATIONS;
/// Plugin migrations that belong to the **application** database — the
/// transactional-outbox table an embedder writes to in their own business
/// transaction.
const OUTBOX_MIGRATIONS: EmbeddedMigrations = embed_migrations!("migrations/app");

/// Plugin migrations that belong to the **harvest** database.
///
/// Split from [`OUTBOX_MIGRATIONS`] because the two are different databases
/// under `HarvestMode::Split`/`External`. `PostgresDeadLetterSink` writes the
/// connector dead-letter table (issue #944) through the *harvest* pool. When
/// the table went only to the app database, every dead-letter write failed.
/// `settle` then downgraded the poison message to a retry, and it was
/// redelivered forever. That is the partition wedge the feature prevents.
const PLUGIN_HARVEST_MIGRATIONS: EmbeddedMigrations = embed_migrations!("migrations/harvest");

/// Hand Harvest's embedded migration sets to Autumn, which owns applying them
/// (autumn-web 0.7's [`AppBuilder::plugin_migrations`]).
///
/// Autumn applies every registered set inside `setup_database`, i.e. *before*
/// any `on_startup` hook runs, so `start_harvest_runtime` always observes an
/// already-migrated database. The dev/prod policy stays the same. The `dev`
/// profile auto-applies, and other profiles only warn. Run the
/// app binary once with `AUTUMN_MIGRATE=1` before you roll prod replicas. The
/// `autumn migrate` command cannot see these sets. The one-shot run cannot
/// reach the dedicated Harvest database under `Split`/`External`, so run
/// `harvest migrate run` for it (see [`ensure_runtime_migrations_blocking`]).
///
/// Registering here rather than migrating ourselves is what lets Autumn resolve
/// **version collisions across plugins**. Diesel's `__diesel_schema_migrations`
/// is keyed by version alone, so two independently authored migrations picking
/// the same timestamp would otherwise silently skip one of them forever. Autumn
/// sees every registered set at once and tracks the loser under a substitute
/// version so both still apply.
///
/// # Why the harvest sets are conditional
///
/// `plugin_migrations` can only target the application's primary database.
/// Under [`HarvestMode::Embedded`] (the default) that *is* the Harvest
/// database, so Autumn can own all three sets. Under [`HarvestMode::Split`] /
/// [`HarvestMode::External`], Harvest storage is a **separate** database.
/// Autumn has no handle on it. So those two sets stay on the plugin's own
/// apply path in [`ensure_runtime_migrations`], which connects to
/// `harvest.database.url` directly.
///
/// On a Postgres app, the outbox set goes to the application database in every
/// mode. An embedder writes to its table in their own business transaction. A
/// SQLite build registers no outbox set (see [`app_outbox_set_applies`]).
///
/// If the Harvest config cannot be loaded here, registration fails at once.
/// It does not guess. For an unknown mode, the app database could get Harvest
/// tables in the wrong place. Registering only the outbox would let
/// migration-only commands report false success.
/// `require_embedded` is set only by the dev runtime (issue #1291): when
/// true, a resolved mode other than `Embedded` panics rather than silently
/// registering split/external migrations. The dev runtime's own startup gate
/// already refuses this earlier; this is a backstop for ambient
/// configuration changing in the narrow window since that check.
pub(super) fn register_plugin_migrations(app: AppBuilder, require_embedded: bool) -> AppBuilder {
    let app = if app_outbox_set_applies() {
        app.plugin_migrations("autumn-harvest-plugin (outbox)", OUTBOX_MIGRATIONS)
    } else {
        app
    };

    let mode = migration_registration_mode(HarvestRuntimeConfig::load());
    assert!(
        !embedded_harvest_mode_violated(require_embedded, mode),
        "harvest dev runtime requires embedded Harvest storage, but ambient configuration now \
         resolves harvest.mode to {mode:?}. This should be unreachable: the dev runtime's own \
         startup gate (issue #1291) already refuses this case, so ambient configuration must \
         have changed since that check"
    );
    match mode {
        HarvestMode::Embedded => app
            .plugin_migrations("autumn-harvest", HARVEST_MIGRATIONS)
            .plugin_migrations("autumn-harvest-plugin", PLUGIN_HARVEST_MIGRATIONS),
        HarvestMode::Split | HarvestMode::External => app,
    }
}

/// Whether the outbox set goes to the app database.
///
/// The set is Postgres SQL. Under `sqlite` the app database is SQLite, so
/// the set never goes there (issue #2472). The SQLite path creates its own
/// table at boot (issue #2470).
pub(super) const fn app_outbox_set_applies() -> bool {
    !cfg!(feature = "sqlite")
}

/// Whether the dev runtime's embedded-only backstop (issue #1291) should
/// refuse. True only when the caller requires embedded storage and the
/// resolved mode is not `Embedded`. [`register_plugin_migrations`] and
/// `start_harvest_runtime` share this one unit-testable decision.
pub(super) const fn embedded_harvest_mode_violated(
    require_embedded: bool,
    mode: HarvestMode,
) -> bool {
    require_embedded && !matches!(mode, HarvestMode::Embedded)
}

/// Resolve the topology before migration registration, and fail fast.
/// An `AUTUMN_MIGRATE=1` run builds plugins but does not execute their
/// startup hooks.
/// A deferred configuration error would let that command report success after
/// it registers only the application outbox migrations.
pub(super) fn migration_registration_mode(
    config: Result<HarvestRuntimeConfig, autumn_web::config::ConfigError>,
) -> HarvestMode {
    config
        .unwrap_or_else(|error| panic!("cannot register Harvest migrations: {error}"))
        .mode
}

/// Runs pending-migration checks for the outbox, Harvest storage, and plugin
/// Harvest storage databases, awaiting the result off the calling task's own
/// async executor thread.
///
/// `autumn_web::migrate::run_pending` and `pending_migrations` are synchronous.
/// They block the calling thread. Since autumn-web 0.7, both route through
/// `with_migration_connection!`. That macro runs the connect *and* the
/// migration body on a new `std::thread::scope` thread and `join()`s it.
/// `spawn_blocking` keeps that join off an async worker thread, where it would
/// otherwise stall the worker for the full duration of the migration.
///
/// Historical note (issue #1232): under autumn-web 0.6 this wrapper was also
/// required for *correctness*, not just for scheduling hygiene. A
/// TLS-requiring `sslmode` (`require`/`verify-ca`/`verify-full`) used to reuse
/// the *current* Tokio runtime handle and call `Handle::block_on` on it.
/// Tokio forbids that, and panics, on a thread that already drives that
/// runtime's tasks. An `on_startup` hook is exactly such a thread. autumn-web
/// 0.7 fixed that upstream. It moved the whole operation onto a thread that has
/// never entered a runtime. So the TLS path is now safe from any caller.
/// `migration_body_is_safe_to_call_directly_from_an_async_context` pins that
/// upstream guarantee. A regression in it then fails here, not as a production
/// startup panic.
pub(super) async fn ensure_runtime_migrations(
    profile: &str,
    app_config: &AutumnConfig,
    harvest_config: &HarvestRuntimeConfig,
) -> autumn_web::AutumnResult<()> {
    let profile = profile.to_owned();
    let app_config = app_config.clone();
    let harvest_config = harvest_config.clone();

    match tokio::task::spawn_blocking(move || {
        ensure_runtime_migrations_blocking(&profile, &app_config, &harvest_config)
    })
    .await
    {
        Ok(result) => result,
        Err(join_error) => Err(AutumnError::service_unavailable_msg(format!(
            "harvest runtime migrations task failed to join: {join_error}"
        ))),
    }
}

/// The synchronous migration-check body. **Never call it from a thread that
/// drives a Tokio runtime's async tasks.** Against a TLS-requiring database
/// URL, it panics there (see [`ensure_runtime_migrations`]).
/// Sync contexts (the CLI) and `spawn_blocking` tasks are both fine; call
/// [`ensure_runtime_migrations`] from an async context instead.
pub(super) fn ensure_runtime_migrations_blocking(
    profile: &str,
    app_config: &AutumnConfig,
    harvest_config: &HarvestRuntimeConfig,
) -> autumn_web::AutumnResult<()> {
    // Autumn owns every set that lives in the APPLICATION database. That is
    // always the outbox. Under `Embedded`, the application database *is* the
    // Harvest database, so it also covers the two Harvest sets. They register
    // in `register_plugin_migrations` and apply during `setup_database`,
    // before this startup hook runs. So under `Embedded`, the plugin has
    // nothing left to migrate.
    let harvest_database_url = match harvest_config.mode {
        HarvestMode::Embedded => {
            // Still validate the invariant that Autumn cannot check. With no
            // `database.url`, no Harvest storage exists. Failing here is far
            // clearer than a missing-table error later.
            if app_config.database.url.is_none() {
                return Err(AutumnError::service_unavailable_msg(
                    "autumn-harvest requires database.url when harvest.mode is embedded",
                ));
            }
            return Ok(());
        }
        // Autumn has no handle on a dedicated Harvest database.
        // `plugin_migrations` targets only the application's primary database.
        // So these two sets apply here, against `harvest.database.url`.
        HarvestMode::Split | HarvestMode::External => {
            harvest_config.database.url.as_deref().ok_or_else(|| {
                AutumnError::service_unavailable_msg(
                    "harvest.database.url is required for dedicated Harvest storage",
                )
            })?
        }
    };

    apply_migrations_for_profile(
        profile,
        harvest_database_url,
        HARVEST_MIGRATIONS,
        "Harvest storage",
        HARVEST_MIGRATE_REMEDY,
    )?;

    // Plugin-owned tables in the harvest database, such as the connector
    // dead-letter table (issue #944). They go to the same dedicated URL as the
    // core migrations. So `Split`/`External` deployments get them where their
    // writer connects.
    apply_migrations_for_profile(
        profile,
        harvest_database_url,
        PLUGIN_HARVEST_MIGRATIONS,
        "Harvest plugin storage",
        PLUGIN_HARVEST_MIGRATE_REMEDY,
    )
}

/// The command that applies [`HARVEST_MIGRATIONS`] to a dedicated Harvest
/// database.
///
/// `autumn migrate` is deliberately NOT named. This path runs only for a
/// dedicated Harvest database, because `ensure_runtime_migrations_blocking`
/// returns early under `Embedded`. That command cannot reach it. It applies
/// the application database's sets and exits 0 with no change (issue #1240).
const HARVEST_MIGRATE_REMEDY: &str = concat!(
    "Set HARVEST_DATABASE_URL=<harvest.database.url> and run `harvest migrate run` ",
    // The DSN usually carries a password. Every process on the host can read
    // a command line (`ps`, /proc) while the migration runs. `--database-url`
    // still works and is right for a passwordless DSN.
    "to apply them. Prefer the environment variable over `--database-url`: a ",
    "command line is visible host-wide, and this DSN usually carries a password."
);

/// The command that applies [`PLUGIN_HARVEST_MIGRATIONS`].
///
/// **Not the same command.** The `harvest` binary embeds Harvest's own
/// migrations, not the plugin's, so this set only applies when its directory is
/// named explicitly. An operator who got [`HARVEST_MIGRATE_REMEDY`] for *this*
/// warning would see a successful exit. They would then roll replicas while
/// `harvest_connector_dead_letters` is still absent. The first poison message
/// then fails its dead-letter write and redelivers forever. Issue #944 added
/// the table to prevent exactly that wedge.
const PLUGIN_HARVEST_MIGRATE_REMEDY: &str = concat!(
    "Set HARVEST_DATABASE_URL=<harvest.database.url> and run `harvest migrate run ",
    "--include-dir <autumn-harvest-plugin>/migrations/harvest` to apply them. ",
    "Prefer the environment variable over `--database-url`: a command line is ",
    "visible host-wide, and this DSN usually carries a password. ",
    // The process that logs this is usually a container with installed
    // binaries and no checkout. Unlike Harvest's own set, this one is NOT
    // embedded in the `harvest` binary. A workspace-relative path would send
    // an operator to a directory that does not exist there.
    "That directory ships in the autumn-harvest-plugin crate source, not in the ",
    "`harvest` binary, so make it available wherever you run the command."
);

fn apply_migrations_for_profile(
    profile: &str,
    database_url: &str,
    migrations: EmbeddedMigrations,
    label: &str,
    remedy: &str,
) -> autumn_web::AutumnResult<()> {
    if profile == "dev" {
        let result = autumn_web::migrate::run_pending(database_url, migrations)
            .map_err(|error| AutumnError::service_unavailable_msg(error.to_string()))?;
        if result.applied.is_empty() {
            tracing::info!(target = label, "No pending migrations");
        } else {
            for migration in result.applied {
                tracing::info!(target = label, migration = %migration, "Applied migration");
            }
        }
        return Ok(());
    }

    match autumn_web::migrate::pending_migrations(database_url, migrations) {
        Ok(pending) if pending.is_empty() => {
            tracing::info!(target = label, "Database migrations are up to date");
        }
        Ok(pending) => {
            tracing::warn!(
                target = label,
                count = pending.len(),
                remedy,
                "Pending migrations detected."
            );
            for migration in pending {
                tracing::warn!(target = label, migration = %migration, "Pending migration");
            }
        }
        Err(error) => {
            tracing::warn!(target = label, error = %error, "Could not check migration status");
        }
    }

    Ok(())
}

#[cfg(test)]
mod migration_remedy_tests {
    use super::{HARVEST_MIGRATE_REMEDY, PLUGIN_HARVEST_MIGRATE_REMEDY};

    #[test]
    fn both_remedies_name_the_command_that_can_reach_a_dedicated_harvest_database() {
        // `autumn migrate` reaches the application database only; naming it in
        // either warning sends the operator to a command that exits 0 having
        // changed nothing (issue #1240).
        for remedy in [HARVEST_MIGRATE_REMEDY, PLUGIN_HARVEST_MIGRATE_REMEDY] {
            assert!(
                remedy.contains("harvest migrate run"),
                "remedy must name the dedicated-database command: {remedy}"
            );
            assert!(
                !remedy.contains("autumn migrate"),
                "remedy must not name a command that cannot apply these: {remedy}"
            );
        }
    }

    #[test]
    fn neither_remedy_puts_the_dsn_in_a_command_line() {
        // An operator copies these strings verbatim mid-incident, and the DSN
        // they substitute usually carries a password. Every process on the
        // host can read a command line (`ps`, /proc) while the migration
        // runs. So the remedy must show the environment form.
        for remedy in [HARVEST_MIGRATE_REMEDY, PLUGIN_HARVEST_MIGRATE_REMEDY] {
            assert!(
                remedy.contains("HARVEST_DATABASE_URL="),
                "remedy must show the environment form: {remedy}"
            );
            assert!(
                !remedy.contains("--database-url <"),
                "remedy must not demonstrate passing the DSN as an argument: {remedy}"
            );
        }
    }

    #[test]
    fn only_the_plugin_remedy_names_the_plugin_migration_directory() {
        // The `harvest` binary embeds Harvest's own migrations, not the
        // plugin's. Without `--include-dir`, the plugin set silently does not
        // apply. The operator then rolls replicas with
        // `harvest_connector_dead_letters` absent.
        assert!(
            PLUGIN_HARVEST_MIGRATE_REMEDY.contains("--include-dir"),
            "the plugin-storage warning must name its own migration directory: \
             {PLUGIN_HARVEST_MIGRATE_REMEDY}"
        );
        assert!(
            PLUGIN_HARVEST_MIGRATE_REMEDY.contains("migrations/harvest"),
            "{PLUGIN_HARVEST_MIGRATE_REMEDY}"
        );
        // The process that logs this is usually a container with no checkout.
        // So the warning must say where that directory comes from. It must not
        // imply a path relative to the working directory.
        assert!(
            PLUGIN_HARVEST_MIGRATE_REMEDY.contains("crate source"),
            "the warning must say where the directory comes from: \
             {PLUGIN_HARVEST_MIGRATE_REMEDY}"
        );
        assert!(
            !HARVEST_MIGRATE_REMEDY.contains("--include-dir"),
            "the core-storage warning needs no extra directory -- the binary \
             embeds that set: {HARVEST_MIGRATE_REMEDY}"
        );
    }
}
