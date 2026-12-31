//! The `migrate` command and its connection handling (issue #1240).

use super::args::MigrateFormat;
use super::error::CliError;
use super::version_check::{CLI_VERSION, StaleCli, stale_for_app_in};
use autumn_harvest::backup_verify::redact_dsn;
use autumn_harvest::migrate::MigrationPlan;
use autumn_harvest::migrate::MigrationReport;
use autumn_harvest::migrate::MigrationScript;
use autumn_harvest::migrate::UnserializedReason;
use diesel_async::AsyncPgConnection;
use serde_json::json;
use std::fmt::Write as _;
use std::path::PathBuf;

// ── harvest migrate: dedicated Harvest-database migrations (issue #1240) ────

/// Assemble the migration set to apply: Harvest's own, embedded in this binary,
/// plus every `--include-dir` set in the order given.
///
/// The combined set is validated for duplicate versions here, not per
/// directory. A collision arises here: two independently authored sets pick
/// the same version. The Diesel ledger is keyed by version alone. Without
/// this check, one of them would be recorded and never run.
///
/// # Errors
///
/// [`CliError::InvalidInput`] when a directory cannot be read, when a migration
/// in it has no readable `up.sql`, or when two migrations share a version.
pub fn migration_set(include_dir: &[PathBuf]) -> Result<Vec<MigrationScript>, CliError> {
    let mut scripts = autumn_harvest::migrate::embedded();
    for dir in include_dir {
        let extra = autumn_harvest::migrate::from_directory(dir).map_err(|error| {
            CliError::InvalidInput(format!("--include-dir `{}`: {error}", dir.display()))
        })?;
        scripts.extend(extra);
    }
    autumn_harvest::migrate::validate_versions(&scripts)
        .map_err(|error| CliError::InvalidInput(error.to_string()))?;
    Ok(scripts)
}

/// Establish the connection `harvest migrate` works over.
///
/// Deliberately not [`autumn_harvest::migrate::connect`]. That is
/// `AsyncPgConnection::establish`, which is `NoTls`. It cannot reach a
/// database whose `sslmode` demands TLS. That is the common shape of a managed
/// Harvest database, and the production case of this command (issue #1240).
/// This builds the rustls-backed connector of the autumn-web migration path,
/// so the two agree about which databases are reachable.
///
/// **TLS is always verified**: certificate chain *and* hostname, against the
/// platform's trust store. That is stricter than libpq, whose `require` and
/// `prefer` encrypt without authenticating. A certificate this cannot verify is
/// refused here, where libpq would connect.
///
/// What that means per mode, precisely:
///
/// * `disable` — plaintext, no trust store consulted.
/// * `prefer` (the default) — TLS is attempted. tokio-postgres falls back to
///   plaintext only when the **server declines** TLS, not when the handshake
///   fails. So an untrusted or hostname-mismatched certificate is an error
///   here, not a silent downgrade to an unauthenticated connection. This is
///   deliberate. This command carries a database password and applies schema
///   changes. Sending the credential in clear after a bad certificate is not a
///   useful fallback. Use `sslmode=disable` to say plaintext out loud, or put
///   the CA in the trust store.
/// * `require` / `verify-ca` / `verify-full` — TLS, verified. An empty trust
///   store is a named error rather than a downgrade.
///
/// # Errors
///
/// [`CliError::Migrate`] when the DSN cannot be parsed, when the platform has
/// no usable trust store, or when the connection cannot be established.
async fn connect_for_migration(
    database_url: &str,
    redacted: &str,
) -> Result<AsyncPgConnection, CliError> {
    let dsn = normalize_sslmode(database_url);
    let config: tokio_postgres::Config = dsn
        .parse()
        .map_err(|error: tokio_postgres::Error| migrate_error(database_url, redacted, &error))?;

    // `sslmode=disable` never touches the TLS configuration, so it must not be
    // gated on one. A minimal container with no CA bundle is a good place to
    // migrate a plaintext database. Failing there would contradict what this
    // command promises.
    if config.get_ssl_mode() == tokio_postgres::config::SslMode::Disable {
        return autumn_harvest::migrate::connect(database_url)
            .await
            .map_err(|error| migrate_error(database_url, redacted, &error));
    }

    let mut roots = rustls::RootCertStore::empty();
    let native = rustls_native_certs::load_native_certs();
    for cert in native.certs {
        // A malformed certificate in the system store is not a reason to fail:
        // rustls rejects it, the rest still anchor the chain.
        let _ = roots.add(cert);
    }
    if roots.is_empty() {
        // With no anchors, every TLS handshake would fail verification. The
        // outcome depends on whether the operator asked for TLS. Under
        // `require` it is a hard error. `prefer` is libpq's "TLS if it works,
        // plaintext otherwise", so plaintext is the documented degradation.
        // A `require` DSN is never quietly downgraded.
        if config.get_ssl_mode() == tokio_postgres::config::SslMode::Prefer {
            eprintln!(
                "warning: {redacted}: no usable certificates in the platform trust \
                 store, so no TLS connection could be verified; sslmode=prefer \
                 therefore connects in PLAINTEXT. Install your distribution's \
                 ca-certificates package, or pass sslmode=require to fail instead. \
                 (With a trust store present, a certificate that fails to verify \
                 is an error, not a downgrade.)"
            );
            return autumn_harvest::migrate::connect(database_url)
                .await
                .map_err(|error| migrate_error(database_url, redacted, &error));
        }
        return Err(CliError::Migrate {
            database: redacted.to_string(),
            reason: format!(
                "no usable certificates in the platform trust store, so a TLS \
                 connection cannot be verified (install your distribution's \
                 ca-certificates package). Loader errors: {:?}",
                native.errors
            ),
        });
    }

    // An explicit provider rather than the process-wide default:
    // `ClientConfig::builder()` panics when there is none. It offers a hybrid
    // post-quantum key exchange first (issue #2865).
    let provider = autumn_harvest::pq_tls::shared_crypto_provider();
    let tls_config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|error| migrate_error(database_url, redacted, &error))?
        .with_root_certificates(roots)
        .with_no_client_auth();

    let (client, connection) = config
        .connect(tokio_postgres_rustls::MakeRustlsConnect::new(tls_config))
        .await
        .map_err(|error| migrate_error(database_url, redacted, &error))?;

    // `try_from_client_and_connection` drives the connection task itself and
    // surfaces its errors on the connection, so a dropped socket mid-migration
    // is reported rather than hanging.
    AsyncPgConnection::try_from_client_and_connection(client, connection)
        .await
        .map_err(|error| migrate_error(database_url, redacted, &error))
}

/// Rewrite `sslmode=verify-ca` / `verify-full` to `require`.
///
/// tokio-postgres 0.7 accepts only `disable`, `prefer` and `require`, and
/// **fails to parse** the DSN otherwise. A `verify-full` DSN that libpq and
/// the `diesel` CLI accept would be rejected before a connection attempt.
///
/// Substituting `require` is not a downgrade. The rustls connector does the
/// verification here, and it always checks the chain and the hostname. The
/// two verify modes therefore describe what [`connect_for_migration`] already
/// does unconditionally.
///
/// Handles both DSN spellings: a URL (`postgres://…?sslmode=verify-full`) and
/// libpq keyword form (`host=… sslmode=verify-full`). Leaves anything else
/// byte-identical.
#[must_use]
pub fn normalize_sslmode(dsn: &str) -> String {
    const VERIFY_MODES: [&str; 2] = ["verify-ca", "verify-full"];

    if let Ok(mut url) = url::Url::parse(dsn) {
        let needs_rewrite = url
            .query_pairs()
            .any(|(k, v)| k == "sslmode" && VERIFY_MODES.contains(&v.as_ref()));
        if !needs_rewrite {
            return dsn.to_string();
        }
        let rewritten: Vec<(String, String)> = url
            .query_pairs()
            .map(|(k, v)| {
                if k == "sslmode" && VERIFY_MODES.contains(&v.as_ref()) {
                    (k.into_owned(), "require".to_string())
                } else {
                    (k.into_owned(), v.into_owned())
                }
            })
            .collect();
        url.query_pairs_mut()
            .clear()
            .extend_pairs(rewritten)
            .finish();
        return url.to_string();
    }

    rewrite_keyword_dsn(dsn, &VERIFY_MODES)
}

/// Rewrite the top-level `sslmode` option of a libpq **keyword/value** DSN
/// (`host=… sslmode=verify-full`), leaving every other byte alone.
///
/// Scans the DSN the way libpq reads it, not by a whitespace split. Options
/// are separated by whitespace, with optional whitespace around `=`. Values
/// are optionally single-quoted with `\` escapes. A whitespace split cannot
/// see quoting. In `password='abc sslmode=verify-full def'` it would rewrite
/// the text *inside the password*, so authentication would fail. It also
/// could not see `sslmode = verify-full`, which libpq accepts and this now
/// rewrites.
///
/// A DSN this cannot scan (an unterminated quote, a missing `=`) is returned
/// **unchanged**. tokio-postgres then reports its own parse error, and this
/// does not mangle the input first.
fn rewrite_keyword_dsn(dsn: &str, verify_modes: &[&str]) -> String {
    scan_keyword_dsn(dsn, |key, value| {
        (key == "sslmode" && verify_modes.contains(&value)).then(|| "require".to_string())
    })
    .unwrap_or_else(|| dsn.to_string())
}

/// Redact the secrets in a libpq **keyword/value** DSN, leaving the rest legible.
///
/// [`redact_dsn`] parses URLs, and answers `<unparseable dsn>` for the keyword
/// form. That is safe but useless as a *label*. With three keyword-form shards
/// in `--database-url`, every line of the report reads the same. A partial
/// report exists to answer "which databases are already migrated?".
///
/// Returns `None` when the DSN cannot be scanned, so a caller can fall back
/// rather than print something it has not actually inspected.
fn redact_keyword_dsn(dsn: &str) -> Option<String> {
    // Any key whose name carries `password` — `password`, and a future
    // `sslpassword` — loses its value. Everything else (host, dbname, user,
    // port) is what makes one target tellable from another.
    scan_keyword_dsn(dsn, |key, _| {
        key.to_ascii_lowercase()
            .contains("password")
            .then(|| "***".to_string())
    })
}

/// The char starting at byte offset `i`, or `None` past the end of `dsn`.
fn peek_char(dsn: &str, i: usize) -> Option<char> {
    dsn[i..].chars().next()
}

/// Advance `*i` past a run of Unicode whitespace, if any starts there.
fn skip_whitespace(dsn: &str, i: &mut usize) {
    while let Some(c) = peek_char(dsn, *i) {
        if !c.is_whitespace() {
            break;
        }
        *i += c.len_utf8();
    }
}

/// Scan a libpq keyword/value DSN, replacing the values `replace` returns
/// `Some` for and copying every other byte verbatim.
///
/// Reads the DSN the way libpq does. Options are separated by whitespace,
/// with optional whitespace around `=`. Values are optionally single-quoted.
/// A backslash escapes the next character in either form. A whitespace split
/// cannot see quoting. It would rewrite the text *inside the password* of
/// `password='abc sslmode=verify-full def'`.
///
/// "Whitespace" is Unicode `White_Space` (`char::is_whitespace`), matching
/// `tokio_postgres::config`'s own `skip_ws`. It is not ASCII only.
///
/// The client treats a no-break space or a vertical tab as an option
/// separator. This scan must too. Otherwise it reads two options as one
/// and a `password` key past the separator goes unseen (issue #1321).
///
/// Returns `None` for a DSN this cannot scan: an unterminated quote, a missing
/// `=`, a value that never arrives. The caller then passes the original
/// through. tokio-postgres reports its own parse error, and this does not
/// mangle the input first.
fn scan_keyword_dsn(
    dsn: &str,
    mut replace: impl FnMut(&str, &str) -> Option<String>,
) -> Option<String> {
    let bytes = dsn.as_bytes();
    let mut out = String::with_capacity(dsn.len());
    let mut i = 0;

    while i < bytes.len() {
        // Whitespace between options, copied verbatim. See the Unicode
        // whitespace note on this function's doc comment.
        let start = i;
        skip_whitespace(dsn, &mut i);
        out.push_str(&dsn[start..i]);
        if i >= bytes.len() {
            break;
        }

        // Keyword, then `=` with optional whitespace on either side.
        let key_start = i;
        while let Some(c) = peek_char(dsn, i) {
            if c == '=' || c.is_whitespace() {
                break;
            }
            i += c.len_utf8();
        }
        let key = &dsn[key_start..i];
        // The key must be a keyword libpq actually recognizes, not merely
        // keyword-SHAPED. A character-set check is not enough. Take a mistyped
        // URL that keeps a credential but loses the `://`
        // (`postgres=//alice:hunter2@db/harvest`). It scans as the "keyword"
        // `postgres` and has no `password=` to redact. It comes back whole,
        // password included, as if it had been examined. Rejecting here yields
        // the `<unparseable dsn>` label of the caller. That is the right label
        // for an input that tokio-postgres also rejects.
        if !is_connection_keyword(key) {
            return None;
        }
        let spacing_start = i;
        skip_whitespace(dsn, &mut i);
        if i >= bytes.len() || bytes[i] != b'=' {
            return None;
        }
        i += 1;
        skip_whitespace(dsn, &mut i);
        // A DSN that ends after `=` (`host=db password=`) has no value to read;
        // indexing here would panic before tokio-postgres could say so.
        if i >= bytes.len() {
            return None;
        }
        out.push_str(key);
        out.push_str(&dsn[spacing_start..i]);

        // Value: single-quoted or bare, `\` escaping the next character in both.
        let value_start = i;
        let mut value = String::new();
        if bytes[i] == b'\'' {
            i += 1;
            loop {
                if i >= bytes.len() {
                    // Unterminated quote: not ours to interpret.
                    return None;
                }
                match bytes[i] {
                    b'\\' if i + 1 < bytes.len() => {
                        // Advance past the WHOLE escaped character. `\é` is
                        // three bytes, and `i += 2` would leave `i` inside it.
                        // The next `dsn[i..]` slice would then panic on a
                        // non-char boundary.
                        let escaped = dsn[i + 1..].chars().next().unwrap_or_default();
                        value.push(escaped);
                        i += 1 + escaped.len_utf8();
                    }
                    b'\'' => {
                        i += 1;
                        break;
                    }
                    _ => {
                        let c = dsn[i..].chars().next().unwrap_or_default();
                        value.push(c);
                        i += c.len_utf8();
                    }
                }
            }
        } else {
            while peek_char(dsn, i).is_some_and(|c| !c.is_whitespace()) {
                if bytes[i] == b'\\' && i + 1 < bytes.len() {
                    let escaped = dsn[i + 1..].chars().next().unwrap_or_default();
                    value.push(escaped);
                    i += 1 + escaped.len_utf8();
                } else {
                    let c = dsn[i..].chars().next().unwrap_or_default();
                    value.push(c);
                    i += c.len_utf8();
                }
            }
        }

        match replace(key, &value) {
            Some(replacement) => out.push_str(&replacement),
            // Verbatim, quotes and escapes included: only the options the
            // caller asked about are ever touched.
            None => out.push_str(&dsn[value_start..i]),
        }
    }

    Some(out)
}

/// The label of a migration target: its DSN with the credential removed.
///
/// A DSN that cannot be redacted at all gets an ordinal, so repeated targets
/// stay distinct.
///
/// `ordinal` is the target's 1-based position on the command line.
#[must_use]
pub fn migrate_target_label(dsn: &str, ordinal: usize) -> String {
    const UNPARSEABLE: &str = "<unparseable dsn>";
    /// `redact_dsn`'s other whole-DSN withholding: a URL carrying its password
    /// in the query string cannot be rewritten safely, so it returns this
    /// instead. Like the unparseable case it is the same for every target.
    const WITHHELD: &str = "<redacted dsn>";

    // Decide the FORM first, then redact with the reader for that form. The
    // other order leaks. `redact_dsn` parses with a general URL parser.
    // `alice:hunter2@db.internal/harvest` is a valid URL with scheme `alice`.
    // Its password is nowhere the parser looks, so it went into the log
    // unredacted. libpq's own rule is the scheme prefix, so use exactly that.
    let trimmed = dsn.trim_start();
    let is_url_form = ["postgres://", "postgresql://"].iter().any(|scheme| {
        trimmed
            .get(..scheme.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(scheme))
    });

    if is_url_form {
        let redacted = redact_dsn(dsn);
        // A URL is a URL, malformed or not. If the URL reader cannot read it,
        // the keyword scanner must not try. The reader can withhold the WHOLE
        // DSN: it is unparseable, or has a password in the query string that
        // it cannot rewrite. The label then carries no identity, so every
        // target would report the same. Keep the reason and add the ordinal.
        return if redacted == UNPARSEABLE || redacted == WITHHELD {
            format!("{redacted} #{ordinal}")
        } else {
            redacted
        };
    }

    redact_keyword_dsn(dsn).unwrap_or_else(|| format!("{UNPARSEABLE} #{ordinal}"))
}

/// Whether `key` is a libpq connection keyword.
///
/// Deliberately a superset of what tokio-postgres itself accepts. Erring wide
/// only risks a redacted label for a DSN that the driver rejects anyway.
/// Erring narrow would downgrade a legitimate DSN's label to
/// `<unparseable dsn>`. The operator would then lose the identity of the
/// failing shard. The list must not admit a token that is keyword-shaped but
/// not a keyword. A mistyped URL uses such a token to smuggle a password past
/// redaction.
///
/// `autumn-harvest-plugin`'s dev runtime solves the same problem for DSN
/// redaction. See `is_connection_keyword` in
/// `crates/autumn-harvest-plugin/src/dev/dsn.rs` (issue #2521). Keep this list in
/// step with that one.
fn is_connection_keyword(key: &str) -> bool {
    const KEYWORDS: &[&str] = &[
        "application_name",
        "channel_binding",
        "client_encoding",
        "connect_timeout",
        "dbname",
        "fallback_application_name",
        "gssdelegation",
        "gssencmode",
        "gsslib",
        "host",
        "hostaddr",
        "keepalives",
        "keepalives_count",
        "keepalives_idle",
        "keepalives_interval",
        "krbsrvname",
        "load_balance_hosts",
        "options",
        "passfile",
        "password",
        "port",
        "replication",
        "require_auth",
        "requirepeer",
        "requiressl",
        "scram_client_key",
        "scram_server_key",
        "service",
        "ssl_max_protocol_version",
        "ssl_min_protocol_version",
        "sslcert",
        "sslcertmode",
        "sslcompression",
        "sslcrl",
        "sslcrldir",
        "sslkey",
        "sslmode",
        "sslnegotiation",
        "sslpassword",
        "sslrootcert",
        "sslsni",
        "target_session_attrs",
        "tcp_user_timeout",
        "user",
    ];
    // libpq keywords are lowercase; compare case-insensitively so a DSN
    // written `Host=db` keeps its label rather than being called unparseable.
    KEYWORDS
        .iter()
        .any(|keyword| key.eq_ignore_ascii_case(keyword))
}

/// Render a migration failure without leaking the DSN.
///
/// A migration command runs from deploy pipelines. Their logs are read more
/// widely than the credential in `harvest.database.url`. A driver is free to
/// quote the connection string it was handed. Substituting the redacted form
/// costs nothing and removes the whole class.
pub fn migrate_error(
    database_url: &str,
    redacted: &str,
    error: &impl std::fmt::Display,
) -> CliError {
    CliError::Migrate {
        database: redacted.to_string(),
        reason: error.to_string().replace(database_url, redacted),
    }
}

/// Human-readable `migrate status` report: one block per database.
///
/// `heading` distinguishes a plain status report from `run --dry-run`, which
/// renders the same plan under a different promise.
#[must_use]
pub fn format_migrate_plan_text(heading: &str, targets: &[(String, MigrationPlan)]) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "{heading}");
    for (database, plan) in targets {
        let _ = writeln!(out, "  {database}");
        if !plan.ledger_exists {
            let _ = writeln!(
                out,
                "    ledger:  absent — this database has never been migrated"
            );
        }
        let _ = writeln!(out, "    applied: {}", plan.already_applied.len());
        let _ = writeln!(out, "    pending: {}", plan.pending.len());
        for script in &plan.pending {
            let _ = writeln!(out, "      {}", script.name);
        }
        // Reported, never removed. The usual cause is a newer build that
        // already migrated this database. It also catches a DSN pointed at the
        // wrong one.
        if !plan.unrecognized.is_empty() {
            let _ = writeln!(
                out,
                "    unrecognized: {} ledger row(s) this binary does not know \
                 (is it older than the deployed schema?)",
                plan.unrecognized.len()
            );
            for version in &plan.unrecognized {
                let _ = writeln!(out, "      {version}");
            }
        }
    }
    let pending: usize = targets.iter().map(|(_, plan)| plan.pending.len()).sum();
    let _ = write!(
        out,
        "{pending} pending migration(s) across {} database(s)",
        targets.len()
    );
    out
}

/// A report for a target the run could not even inspect.
const fn empty_migration_report() -> MigrationReport {
    MigrationReport {
        applied: Vec::new(),
        already_applied: Vec::new(),
        applied_concurrently: Vec::new(),
        unrecognized: Vec::new(),
        // Nothing ran, so nothing ran unserialized.
        ledger_lock_available: true,
        applied_unserialized: Vec::new(),
        failed: None,
    }
}

/// One database's outcome in a `migrate run` report.
#[derive(Debug)]
pub struct MigrateRunTarget {
    /// Redacted DSN, or an ordinal label when it could not be redacted.
    pub database: String,
    /// What the run did here.
    pub report: MigrationReport,
    /// The run never reached a migration on this target: connecting, creating
    /// the ledger, or reading it failed.
    ///
    /// Otherwise an empty report looks like "finished, nothing to do". A JSON
    /// consumer would read `applied: []`, `failed: null` on a database the run
    /// could not even inspect, and call it done.
    pub setup_failed: bool,
}

/// Human-readable `migrate run` report: one block per database.
#[must_use]
pub fn format_migrate_run_text(targets: &[MigrateRunTarget]) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "harvest migrate run");
    for MigrateRunTarget {
        database,
        report,
        setup_failed,
    } in targets
    {
        let _ = writeln!(out, "  {database}");
        let _ = writeln!(out, "    applied: {}", report.applied.len());
        for name in &report.applied {
            let _ = writeln!(out, "      {name}");
        }
        let _ = writeln!(out, "    already applied: {}", report.already_applied.len());
        // Another migrator committed these between the plan and the apply. Said
        // out loud because "applied: 0" on the database an operator is watching
        // otherwise looks like the command did nothing.
        if !report.applied_concurrently.is_empty() {
            let _ = writeln!(
                out,
                "    applied by a concurrent migrator: {}",
                report.applied_concurrently.len()
            );
            for name in &report.applied_concurrently {
                let _ = writeln!(out, "      {name}");
            }
        }
        if !report.unrecognized.is_empty() {
            let _ = writeln!(
                out,
                "    unrecognized: {} ledger row(s) this binary does not know \
                 (is it older than the deployed schema?)",
                report.unrecognized.len()
            );
        }
        // The `harvest` binary installs no tracing subscriber, so the engine's
        // own warning about this goes nowhere. An operator only learns that
        // concurrent runs are unsafe here if the report says so.
        if !report.applied_unserialized.is_empty() {
            let _ = writeln!(
                out,
                "    WARNING: {} migration(s) applied WITHOUT the ledger lock, so a \
                 concurrent migrator was not serialized against them:",
                report.applied_unserialized.len()
            );
            // Per migration, not per run: a run can contain both reasons, and
            // they take different remedies. Naming one cause for the whole
            // list would send an operator to change a grant that cannot help
            // the non-transactional entries.
            for entry in &report.applied_unserialized {
                let cause = match entry.reason {
                    UnserializedReason::LedgerLockUnavailable => {
                        "this role lacks UPDATE/DELETE/TRUNCATE on __diesel_schema_migrations"
                    }
                    UnserializedReason::NoTransaction => {
                        "declares run_in_transaction = false, so there is no transaction \
                         to hold the lock in -- no grant changes this"
                    }
                };
                let _ = writeln!(out, "      {} -- {cause}", entry.name);
            }
            let _ = writeln!(
                out,
                "      Run migrators one at a time against this database."
            );
        }
        if *setup_failed {
            let _ = writeln!(
                out,
                "    FAILED: before any migration ran -- this database could not \
                 be prepared (see the error below); nothing was applied here"
            );
        }
        if let Some(failed) = &report.failed {
            let _ = writeln!(out, "    FAILED: {}", failed.name);
            let _ = writeln!(
                out,
                "      {}",
                if failed.rolled_back {
                    "rolled back -- this database is as it was before that migration"
                } else {
                    "NOT rolled back (run_in_transaction = false) -- any statement \
                     of it that already succeeded still stands. Inspect what it \
                     left behind and repair it before deciding whether a re-run \
                     is safe: nothing here can know the body is idempotent"
                }
            );
        }
    }
    let applied: usize = targets.iter().map(|t| t.report.applied.len()).sum();
    let _ = write!(
        out,
        "{applied} migration(s) applied across {} database(s)",
        targets.len()
    );
    out
}

/// Machine-readable `migrate status` / `run --dry-run` report.
///
/// # Errors
///
/// [`CliError::SerializeResponse`] if the report cannot be serialized.
pub fn migrate_plan_json(
    command: &str,
    targets: &[(String, MigrationPlan)],
) -> Result<String, CliError> {
    let body = json!({
        "command": command,
        "targets": targets
            .iter()
            .map(|(database, plan)| json!({
                "database": database,
                "ledger_exists": plan.ledger_exists,
                "already_applied": plan.already_applied,
                "pending": plan.pending.iter().map(|s| &s.name).collect::<Vec<_>>(),
                "unrecognized": plan.unrecognized,
            }))
            .collect::<Vec<_>>(),
        "pending_total": targets.iter().map(|(_, plan)| plan.pending.len()).sum::<usize>(),
    });
    serde_json::to_string_pretty(&body).map_err(CliError::SerializeResponse)
}

/// Machine-readable `migrate run` report.
///
/// # Errors
///
/// [`CliError::SerializeResponse`] if the report cannot be serialized.
pub fn migrate_run_json(targets: &[MigrateRunTarget]) -> Result<String, CliError> {
    let body = json!({
        "command": "migrate run",
        "targets": targets
            .iter()
            .map(|target| json!({
                "database": target.database,
                "applied": target.report.applied,
                "already_applied": target.report.already_applied,
                "applied_concurrently": target.report.applied_concurrently,
                "unrecognized": target.report.unrecognized,
                "ledger_lock_available": target.report.ledger_lock_available,
                "applied_unserialized": target.report.applied_unserialized,
                // The run could not prepare this database at all. Without it an
                // empty report reads as "finished with nothing to do".
                "setup_failed": target.setup_failed,
                // `null` on a target that finished. On one that did not, the
                // migration it stopped on and whether that rolled back. That
                // separates "nothing changed" from "something changed and the
                // run cannot say what".
                "failed": target.report.failed.as_ref().map(|failed| json!({
                    "name": failed.name,
                    "rolled_back": failed.rolled_back,
                })),
            }))
            .collect::<Vec<_>>(),
        "applied_total": targets.iter().map(|t| t.report.applied.len()).sum::<usize>(),
    });
    serde_json::to_string_pretty(&body).map_err(CliError::SerializeResponse)
}

/// The `--check` deploy gate: pending migrations anywhere fail the command.
#[must_use]
pub fn migrate_pending_gate(targets: &[(String, MigrationPlan)]) -> Option<CliError> {
    let pending: usize = targets.iter().map(|(_, plan)| plan.pending.len()).sum();
    if pending == 0 {
        return None;
    }
    Some(CliError::MigrationsPending {
        pending,
        databases: targets
            .iter()
            .filter(|(_, plan)| plan.has_pending())
            .count(),
    })
}

/// The `--check` verdict: pending migrations first, then an outdated CLI.
///
/// A pending migration is certain, whatever the CLI version is. With none
/// pending, an outdated CLI cannot tell, so the gate must not pass.
pub fn migrate_check_gate(
    targets: &[(String, MigrationPlan)],
    stale: Option<&StaleCli>,
) -> Option<CliError> {
    migrate_pending_gate(targets)
        .or_else(|| stale.map(|stale| CliError::MigrateCliOutdated(stale.to_string())))
}

/// Compares this CLI with the app of the current directory, and warns on
/// stderr when the CLI is older. Stdout keeps the report alone.
fn warn_if_stale() -> Option<StaleCli> {
    let stale = stale_for_app_in(&std::env::current_dir().ok()?, CLI_VERSION)?;
    eprintln!("warning: {stale}");
    Some(stale)
}

/// Read every target's migration plan, leaving all of them untouched.
async fn migrate_plans(
    database_url: &[String],
    scripts: &[MigrationScript],
) -> Result<Vec<(String, MigrationPlan)>, CliError> {
    let mut targets = Vec::with_capacity(database_url.len());
    for (ordinal, url) in database_url.iter().enumerate() {
        let redacted = migrate_target_label(url, ordinal + 1);
        let mut conn = connect_for_migration(url, &redacted).await?;
        let plan = autumn_harvest::migrate::plan_on_connection(&mut conn, scripts)
            .await
            .map_err(|error| migrate_error(url, &redacted, &error))?;
        targets.push((redacted, plan));
    }
    Ok(targets)
}

/// Print the targets a `run` finished before it failed, then return the
/// failure.
///
/// A multi-shard run stops at the first failing target, so what came before it
/// is already migrated and what comes after is untouched. Reporting that split
/// is the difference between "re-run the command" and "work out by hand which
/// databases moved".
fn report_and_fail(
    targets: &[MigrateRunTarget],
    format: MigrateFormat,
    failure: CliError,
) -> Result<(), CliError> {
    if !targets.is_empty() {
        match format {
            MigrateFormat::Text => println!("{}", format_migrate_run_text(targets)),
            MigrateFormat::Json => println!("{}", migrate_run_json(targets)?),
        }
    }
    Err(failure)
}

/// Run `harvest migrate status` end to end.
///
/// # Errors
///
/// - [`CliError::InvalidInput`] on an unreadable `--include-dir` or a
///   duplicate migration version.
/// - [`CliError::Migrate`] when a database cannot be reached.
/// - [`CliError::MigrationsPending`] when `--check` is set and any target
///   still has a pending migration. The report is printed before the gate
///   fires.
/// - [`CliError::MigrateCliOutdated`] when `--check` is set, nothing is
///   pending, and the nearest `Cargo.lock` names a newer `autumn-harvest`.
pub async fn run_migrate_status(
    database_url: &[String],
    include_dir: &[PathBuf],
    format: MigrateFormat,
    check: bool,
) -> Result<(), CliError> {
    let stale = warn_if_stale();
    let scripts = migration_set(include_dir)?;
    let targets = migrate_plans(database_url, &scripts).await?;

    match format {
        MigrateFormat::Text => println!(
            "{}",
            format_migrate_plan_text("harvest migrate status", &targets)
        ),
        MigrateFormat::Json => println!("{}", migrate_plan_json("migrate status", &targets)?),
    }

    if let Some(error) = check
        .then(|| migrate_check_gate(&targets, stale.as_ref()))
        .flatten()
    {
        return Err(error);
    }
    Ok(())
}

/// Run `harvest migrate run` end to end.
///
/// Databases are migrated in the order given, and a failure stops the run.
/// The remaining targets are left untouched, not migrated behind a database
/// that already failed. Whatever completed first is still reported, so an
/// operator can see exactly how far the deploy step got.
///
/// # Errors
///
/// [`CliError::InvalidInput`] on an unreadable `--include-dir` or a duplicate
/// migration version; [`CliError::Migrate`] when a database cannot be reached
/// or a migration fails.
pub async fn run_migrate_run(
    database_url: &[String],
    include_dir: &[PathBuf],
    format: MigrateFormat,
    dry_run: bool,
) -> Result<(), CliError> {
    warn_if_stale();
    let scripts = migration_set(include_dir)?;

    if dry_run {
        let targets = migrate_plans(database_url, &scripts).await?;
        match format {
            MigrateFormat::Text => println!(
                "{}",
                format_migrate_plan_text("harvest migrate run --dry-run", &targets)
            ),
            MigrateFormat::Json => {
                println!("{}", migrate_plan_json("migrate run --dry-run", &targets)?);
            }
        }
        return Ok(());
    }

    let mut targets = Vec::with_capacity(database_url.len());
    for (ordinal, url) in database_url.iter().enumerate() {
        let redacted = migrate_target_label(url, ordinal + 1);
        // Every failure past the first target goes through `report_and_fail`,
        // for the connection and the migration alike. On a multi-shard run, the
        // operator must know which databases are already migrated before the
        // next step. An unreachable third shard says nothing about the two
        // behind it.
        let mut conn = match connect_for_migration(url, &redacted).await {
            Ok(conn) => conn,
            Err(failure) => {
                // Named as a target that never started, rather than omitted:
                // "absent" would be indistinguishable from the targets after it
                // that the run simply never reached.
                targets.push(MigrateRunTarget {
                    database: redacted,
                    report: empty_migration_report(),
                    setup_failed: true,
                });
                return report_and_fail(&targets, format, failure);
            }
        };
        match autumn_harvest::migrate::apply_to_connection(&mut conn, &scripts).await {
            Ok(report) => targets.push(MigrateRunTarget {
                database: redacted,
                report,
                setup_failed: false,
            }),
            Err(partial) => {
                let failure = migrate_error(url, &redacted, &partial.error);
                // The failing target always joins the report, even with nothing
                // applied. A `run_in_transaction = false` migration that failed
                // part-way leaves changes it cannot list. To the tooling that
                // reads this, "no report at all" and "nothing happened" must
                // differ.
                //
                // `failed: None` means no migration failed, so the run never
                // got that far -- the ledger could not be created or read.
                // Flagged, or an empty report would read as a clean finish.
                let setup_failed = partial.report.failed.is_none();
                targets.push(MigrateRunTarget {
                    database: redacted,
                    report: partial.report,
                    setup_failed,
                });
                return report_and_fail(&targets, format, failure);
            }
        }
    }

    match format {
        MigrateFormat::Text => println!("{}", format_migrate_run_text(&targets)),
        MigrateFormat::Json => println!("{}", migrate_run_json(&targets)?),
    }
    Ok(())
}
