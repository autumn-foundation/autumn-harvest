//! Token requests and the bootstrap token SQL.

use super::args::ApiMethod;
use super::args::ApiRequest;
use super::commands::TokenCommand;
use super::error::CliError;
use super::paths::path_segment;

pub fn token_request(command: &TokenCommand) -> ApiRequest {
    match command {
        TokenCommand::List => ApiRequest::get("/admin/tokens"),
        TokenCommand::Revoke { id } => ApiRequest {
            method: ApiMethod::Delete,
            path: format!("/admin/tokens/{}", path_segment(id)),
            body: None,
        },
        TokenCommand::Create {
            name,
            scope,
            expires_at,
            tenant,
        } => {
            let mut body = serde_json::json!({
                "name": name,
                "scope": scope,
            });
            if let Some(exp) = expires_at {
                body["expires_at"] = serde_json::json!(exp);
            }
            if let Some(tenant) = tenant {
                body["tenant"] = serde_json::json!(tenant);
            }
            ApiRequest::post("/admin/tokens", Some(body))
        }
        // Rotation has no dedicated server route: the CLI mints a replacement via
        // the create route. The old token is revoked as a documented second step.
        TokenCommand::Rotate {
            old_id,
            scope,
            expires_at,
            tenant,
        } => {
            let mut body = serde_json::json!({
                "name": format!("rotation-of-{old_id}"),
                "scope": scope,
            });
            if let Some(exp) = expires_at {
                body["expires_at"] = serde_json::json!(exp);
            }
            if let Some(tenant) = tenant {
                body["tenant"] = serde_json::json!(tenant);
            }
            ApiRequest::post("/admin/tokens", Some(body))
        }
        // Bootstrap is an OFFLINE seed: it issues no HTTP request and is handled
        // entirely in-process in `run_cli` (mirrors DetCheck/Tui/Events).
        TokenCommand::Bootstrap { .. } => {
            unreachable!("token bootstrap is handled locally in run_cli")
        }
    }
}

/// The offline seed-token output produced by `harvest token bootstrap`.
///
/// Carries the one-time plaintext `secret`, its stored `hash`, and the exact
/// `INSERT INTO harvest_api_tokens ...` statement to run out-of-band. The SQL
/// contains ONLY the hash — never the secret (issue #942).
pub struct BootstrapToken {
    /// The plaintext `hvst_...` secret — shown once, never stored.
    pub secret: String,
    /// `hex(SHA256(secret))` — the value embedded in the INSERT and stored.
    pub hash: String,
    /// The token scope (`read` | `mutate` | `admin`).
    pub scope: String,
    /// The token label.
    pub name: String,
    /// A ready-to-run `INSERT INTO harvest_api_tokens (...) VALUES (...);`.
    pub insert_sql: String,
}

/// Wrap `s` as a Postgres single-quoted string literal, escaping embedded
/// single quotes (`'` → `''`). With `standard_conforming_strings` (the default),
/// this fully neutralizes injection through a crafted `--name`/`--created-by`.
fn sql_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Build the offline bootstrap seed: a fresh secret, its stored hash, and the
/// exact INSERT SQL. Opens **no** database connection.
///
/// The SHARED core helpers produce the secret and hash
/// ([`autumn_harvest::api_token::mint_secret`] / [`hash_secret`]). The server
/// mint route uses the same functions. So a seeded token authenticates
/// byte-for-byte like a route-minted one (no drift).
///
/// # Errors
///
/// Returns [`CliError::InvalidInput`] if `expires_at` is not a valid RFC 3339
/// timestamp (so a broken INSERT is never emitted).
pub fn build_bootstrap_token(
    name: &str,
    scope: &str,
    expires_at: Option<&str>,
    created_by: &str,
) -> Result<BootstrapToken, CliError> {
    build_bootstrap_token_for_tenant(name, scope, expires_at, created_by, None)
}

/// Returns whether `text` has the strict RFC 3339 shape.
///
/// jiff also reads shorter forms and an RFC 9557 time zone annotation.
/// Postgres can refuse those. This check keeps the shape that `chrono` read.
/// That shape is a full date, `T`, `t` or a space, a full time, an optional
/// fraction, and `Z`, `z` or a `+HH:MM` offset. Like `chrono`, it refuses an offset hour
/// past 23 and an offset minute past 59. jiff reads an offset hour up to 25.
///
/// One difference from `chrono` is deliberate. `chrono` also read a U+2212
/// minus sign in the offset. This check refuses it, because Postgres gets
/// the raw text and does not read that sign.
fn has_rfc3339_shape(text: &str) -> bool {
    let bytes = text.as_bytes();
    let digits = |range: std::ops::Range<usize>| {
        bytes
            .get(range)
            .is_some_and(|part| part.iter().all(u8::is_ascii_digit))
    };
    let at = |index: usize, allowed: &[u8]| bytes.get(index).is_some_and(|b| allowed.contains(b));
    let head = digits(0..4)
        && at(4, b"-")
        && digits(5..7)
        && at(7, b"-")
        && digits(8..10)
        && at(10, b"Tt ")
        && digits(11..13)
        && at(13, b":")
        && digits(14..16)
        && at(16, b":")
        && digits(17..19);
    let Some(mut rest) = bytes.get(19..).filter(|_| head) else {
        return false;
    };
    if let Some(fraction) = rest.strip_prefix(b".") {
        let count = fraction.iter().take_while(|b| b.is_ascii_digit()).count();
        if count == 0 {
            return false;
        }
        rest = &fraction[count..];
    }
    match rest {
        [b'Z' | b'z'] => true,
        [b'+' | b'-', h1, h2, b':', m1, m2]
            if [h1, h2, m1, m2].iter().all(|b| b.is_ascii_digit()) =>
        {
            (h1 - b'0') * 10 + (h2 - b'0') <= 23 && (m1 - b'0') * 10 + (m2 - b'0') <= 59
        }
        _ => false,
    }
}

/// [`build_bootstrap_token`] with an optional tenant claim (issue #1977).
///
/// # Errors
///
/// As [`build_bootstrap_token`]. Also an invalid `tenant`.
pub fn build_bootstrap_token_for_tenant(
    name: &str,
    scope: &str,
    expires_at: Option<&str>,
    created_by: &str,
    tenant: Option<&str>,
) -> Result<BootstrapToken, CliError> {
    if let Some(t) = tenant {
        autumn_harvest::tenant::validate_tenant(t).map_err(|e| {
            CliError::InvalidInput(format!("token bootstrap: --tenant '{t}' is not valid: {e}"))
        })?;
    }
    // Single source of truth: the mint route hashes with these exact helpers.
    let secret = autumn_harvest::api_token::mint_secret();
    let hash = autumn_harvest::api_token::hash_secret(&secret);

    // Validate the expiry up front so we never print an INSERT that Postgres
    // rejects at run time.
    if let Some(e) = expires_at {
        let invalid = |reason: &dyn std::fmt::Display| {
            CliError::InvalidInput(format!(
                "token bootstrap: --expires-at '{e}' is not a valid RFC 3339 timestamp: {reason}"
            ))
        };
        // This parse reads what `chrono` read, such as a fraction of more than
        // 9 digits or a year 9999 instant past the jiff range. Postgres still
        // receives the raw text.
        autumn_harvest::time::parse::rfc3339(e).map_err(|source| invalid(&source))?;
        if !has_rfc3339_shape(e) {
            return Err(invalid(&"it is not in the strict RFC 3339 form"));
        }
    }

    // `id`/`created_at` use the column defaults (gen_random_uuid()/NOW()); every
    // user-supplied string is single-quote escaped so a crafted flag value
    // cannot inject SQL. The statement embeds only the hash, never the secret.
    let mut columns = String::from("id, name, token_hash, scope, created_at, created_by");
    let mut values = format!(
        "gen_random_uuid(), {}, {}, {}, NOW(), {}",
        sql_quote(name),
        sql_quote(&hash),
        sql_quote(scope),
        sql_quote(created_by),
    );
    if let Some(e) = expires_at {
        use std::fmt::Write as _;
        columns.push_str(", expires_at");
        let _ = write!(values, ", {}::timestamptz", sql_quote(e));
    }
    if let Some(t) = tenant {
        use std::fmt::Write as _;
        columns.push_str(", tenant");
        let _ = write!(values, ", {}", sql_quote(t));
    }
    let insert_sql = format!("INSERT INTO harvest_api_tokens ({columns})\nVALUES ({values});");

    Ok(BootstrapToken {
        secret,
        hash,
        scope: scope.to_string(),
        name: name.to_string(),
        insert_sql,
    })
}

/// Execute `harvest token bootstrap`: print the one-time secret and the INSERT
/// SQL. Opens no DB connection; the operator runs the SQL out-of-band.
///
/// # Errors
///
/// Propagates [`build_bootstrap_token`]'s validation error.
pub fn run_token_bootstrap(
    name: &str,
    scope: &str,
    expires_at: Option<&str>,
    created_by: &str,
    tenant: Option<&str>,
) -> Result<(), CliError> {
    let token = build_bootstrap_token_for_tenant(name, scope, expires_at, created_by, tenant)?;

    println!("Harvest API token — offline bootstrap seed");
    println!();
    println!("  Token secret (shown once — store it now, it cannot be recovered):");
    println!();
    println!("    {}", token.secret);
    println!();
    println!("  1. Save the secret above in your secret store. Only its SHA-256 hash is");
    println!("     written to the database, so the secret cannot be recovered later.");
    println!("  2. Run this SQL against your Harvest database to create the token row");
    println!("     (it embeds only the hash — never the secret):");
    println!();
    for line in token.insert_sql.lines() {
        println!("    {line}");
    }
    println!();
    println!("  3. Send the secret above as a bearer credential:");
    println!("       Authorization: Bearer <secret>");
    if token.scope == "admin" {
        println!(
            "     An `admin`-scoped token can mint every further token via POST /admin/tokens."
        );
    } else {
        println!(
            "     A `{}`-scoped token cannot mint tokens. Only an `admin` token can.",
            token.scope
        );
    }
    Ok(())
}
