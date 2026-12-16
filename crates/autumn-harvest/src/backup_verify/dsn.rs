//! DSN identity for the live-database guard, and DSN redaction for output.

// ── Production-DSN guard ────────────────────────────────────────────────────

/// True when `candidate` and `live` address the same Postgres database.
///
/// Compares host/`hostaddr`, port and database name only. It deliberately
/// ignores user, password and query parameters. A "read-only replica user"
/// pointed at the production database is exactly the mistake this guard
/// catches. Ports are normalised so `:5432` and an omitted port compare equal.
///
/// Host and port matching use **overlap**, not set equality, so a multi-host
/// failover DSN that merely lists production among its candidates still trips
/// the guard.
///
/// An unparseable DSN on either side compares **equal**: a guard that cannot
/// read the DSN must fail closed, never wave the drill through.
#[must_use]
#[cfg(feature = "db")]
pub fn dsn_targets_same_database(candidate: &str, live: &str) -> bool {
    let (Some(a), Some(b)) = (parse_dsn_identity(candidate), parse_dsn_identity(live)) else {
        return true;
    };
    if a.database != b.database || !overlaps(&a.ports, &b.ports) {
        return false;
    }
    // `hostaddr` is the TCP destination when present, so a shared address is a
    // match no matter what hostname alias each DSN spells. Only when neither
    // side pins an address do we fall back to comparing hostnames.
    overlaps(&a.hostaddrs, &b.hostaddrs) || overlaps(&a.hosts, &b.hosts)
}

/// True when two sorted, deduped sets share at least one element.
///
/// Overlap rather than equality. A multi-host failover DSN that lists
/// production among its candidates reaches production. So one shared endpoint
/// trips the guard. Erring toward *more* matches is the safe direction. A
/// false match costs the operator an explicit acknowledgement. A false miss
/// costs them their production database.
#[cfg(feature = "db")]
fn overlaps<T: PartialEq>(a: &[T], b: &[T]) -> bool {
    a.iter().any(|x| b.contains(x))
}

/// Host, address, port and database identity of a Postgres DSN.
#[cfg(feature = "db")]
#[derive(Debug, PartialEq, Eq)]
struct DsnIdentity {
    /// Lowercased hostnames (and Unix socket paths).
    hosts: Vec<String>,
    /// Literal `hostaddr` values, which override `hosts` at connect time.
    hostaddrs: Vec<String>,
    /// Ports, normalised so an omitted port compares as 5432.
    ports: Vec<u16>,
    database: String,
}

/// `(hosts, ports, database)` identity of a Postgres DSN, or `None` when it
/// cannot be parsed.
///
/// Parsed with **`tokio_postgres::Config`** — the exact parser
/// `diesel_async` hands the DSN to when it opens the connection. Any other
/// parser (`url::Url`, say) is a guard bypass waiting to happen. The two
/// disagree on percent-decoding (`/%68arvest` is database `harvest`). They
/// disagree on libpq query parameters: `?dbname=`, `?host=`, `?port=` and
/// `?hostaddr=` all override the URL form. They also disagree on
/// comma-separated multi-host failover. Each of those parses cleanly under
/// `url` but resolves somewhere else at connect time. So a guard built on
/// `url` waves through a DSN that lands on production. Sharing the
/// connector's parser makes that class of disagreement impossible by
/// construction.
///
/// `hostaddr` stays **separate** from `hosts`, not folded into one set.
/// tokio-postgres prefers it for the TCP connection. So two DSNs sharing an
/// address are the same database however they spell the hostname. Folding
/// them together makes identity require matching hostname *text* as well.
/// Then `host=scratch-alias&hostaddr=<prod-ip>` slips past a live
/// `host=prod-alias&hostaddr=<prod-ip>`.
///
/// A NUMERIC `host` is folded into the address set: it IS an address, so it
/// compares against the other side's `hostaddr` with no DNS involved.
///
/// Known limit: when one side pins only `hostaddr` and the other only a
/// `host` NAME, no comparison is possible without resolving DNS. This guard
/// deliberately does not resolve DNS: a name can resolve differently between
/// the check and the connect. Spell both DSNs the same way, or pass the
/// acknowledgement.
#[cfg(feature = "db")]
fn parse_dsn_identity(dsn: &str) -> Option<DsnIdentity> {
    use std::str::FromStr as _;

    let config = tokio_postgres::Config::from_str(dsn.trim()).ok()?;

    let mut hostaddrs: Vec<String> = config
        .get_hostaddrs()
        .iter()
        .map(ToString::to_string)
        .collect();
    // A NUMERIC `host` is already an address -- comparing it needs no DNS, so
    // it belongs in the address set, not the hostname set. Kept in `hosts`,
    // the same TCP destination spelled `host=10.0.0.5` and
    // `host=prod-alias&hostaddr=10.0.0.5` overlapped in neither set. The guard
    // then waved a production target through. Parsing also normalises IPv6
    // spellings (`[0:0:...:1]` and `::1`) on both sides. `get_hostaddrs`
    // yields `IpAddr`, and this code renders it the same way.
    let mut hosts: Vec<String> = Vec::new();
    for h in config.get_hosts() {
        match h {
            tokio_postgres::config::Host::Tcp(name) => {
                if let Ok(addr) = std::net::IpAddr::from_str(name) {
                    hostaddrs.push(addr.to_string());
                } else {
                    hosts.push(name.to_ascii_lowercase());
                }
            }
            #[cfg(unix)]
            tokio_postgres::config::Host::Unix(path) => {
                hosts.push(path.to_string_lossy().to_lowercase());
            }
        }
    }
    if hosts.is_empty() && hostaddrs.is_empty() {
        return None;
    }
    hosts.sort_unstable();
    hosts.dedup();
    hostaddrs.sort_unstable();
    hostaddrs.dedup();

    // tokio-postgres emits either one port for all hosts or one per host.
    let mut ports: Vec<u16> = config.get_ports().to_vec();
    if ports.is_empty() {
        ports.push(5432);
    }
    ports.sort_unstable();
    ports.dedup();

    // An omitted `dbname` is NOT an empty database name. tokio-postgres simply
    // leaves `database` out of the startup packet, and the server then applies
    // the libpq default: the CONNECTION USER. A `""` compared against the other
    // side's real name made two DSNs to the same database look different. The
    // guard then waved a production target through.
    //
    // With neither `dbname` nor `user`, the default is the OS username of
    // whoever connects. It is not knowable here, and it differs between the
    // operator's machine and the deployed config. So fail closed and produce
    // no identity at all (`None` makes the guard return `true`).
    let database = config
        .get_dbname()
        .or_else(|| config.get_user())?
        .to_string();
    Some(DsnIdentity {
        hosts,
        hostaddrs,
        ports,
        database,
    })
}

/// Returns the DSN with every password-bearing element replaced by `***`, for
/// safe logging.
///
/// A DSN that cannot be parsed is redacted **wholesale** rather than echoed, so
/// a malformed-but-secret-bearing string can never reach a report or a log
/// line. The same applies to any DSN carrying a `password` connection
/// parameter. `tokio_postgres::Config` accepts `?password=` in the query string
/// and in the libpq `key=value` form. Neither survives a naive URL userinfo
/// rewrite. So a string that cannot be proven clean is withheld. The report
/// needs the DSN only to name the shard, and the shard id already does that.
#[must_use]
pub fn redact_dsn(dsn: &str) -> String {
    let trimmed = dsn.trim();
    let Ok(mut url) = url::Url::parse(trimmed) else {
        return "<unparseable dsn>".to_string();
    };
    // A DSN missing `/` after the scheme still parses `Ok`, with no host.
    // Example: `postgres:/user:hunter2@host/db`. `password()` and
    // `set_password()` skip a hostless URL, so the credential in the tail
    // reaches `url.to_string()` unchanged.
    //
    // Withhold every hostless URL, not only the credential-bearing ones.
    // Postgres allows a hostless DSN for the default Unix-domain socket
    // (`postgresql:///harvest`). A scan for `@` in the path cannot tell the
    // two cases apart: percent-encoding (`%40`) hides the `@` while the
    // credential stays intact. See the tests below for both cases.
    if url.host().is_none() {
        return "<unparseable dsn>".to_string();
    }
    // A password can hide in the query string as well as in the userinfo. We
    // cannot rewrite what we cannot enumerate, so withhold the whole thing.
    //
    // Any key whose name *carries* `password`, not just the exact word:
    // libpq's `sslpassword` is one, and matching exactly let
    // `?sslpassword=hunter2` through whole. This is the same rule the keyword
    // form uses (`redact_keyword_dsn`), so the two DSN spellings cannot
    // disagree about what counts as a secret.
    if url
        .query_pairs()
        .any(|(k, _)| k.to_ascii_lowercase().contains("password"))
    {
        return "<redacted dsn>".to_string();
    }
    if url.password().is_some() {
        let _ = url.set_password(Some("***"));
    }
    url.to_string()
}
