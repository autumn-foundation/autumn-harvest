//! Builder-time configuration of the exporter.

use super::decisions::ExportBackoff;
use super::runtime_config::DEFAULT_EXPORT_LEASE;
use super::sink::AuditSink;
use super::wire::DEFAULT_EXPORT_BATCH_SIZE;
use super::wire::MAX_EXPORT_BATCH_SIZE;
use crate::completion_callback::CallbackSecret;

/// Everything an embedder can set through `HarvestBuilder`'s
/// `audit_export_*` methods, resolved into an [`AuditExportRuntimeConfig`](super::AuditExportRuntimeConfig) at
/// startup.
///
/// With `sink` and `webhook_url` both `None` — the default — audit export is
/// never installed and the scanner is entirely inert (AC8). The partial
/// index does not exist until export first runs; see the module-level note
/// above (issues #1272 and #1667).
#[derive(Clone)]
pub struct AuditExportBuilderConfig {
    /// Allowed sink hosts. Required (non-empty) for a `webhook_url` to
    /// validate, mirroring the completion-callback SSRF posture (#605).
    pub allowlist: crate::completion_callback::HostAllowlist,
    /// Permit `http://` sink URLs. Off by default: audit records name who did
    /// what to which tenant, and shipping them in cleartext is a finding in
    /// its own right.
    pub allow_http: bool,
    /// Permit IP-literal sink hosts.
    pub allow_ip_literals: bool,
    /// Signed-webhook endpoint for the plugin's default sink.
    pub webhook_url: Option<String>,
    /// HMAC key for `X-Harvest-Signature`.
    pub secret: Option<CallbackSecret>,
    /// Embedder-supplied sink. Takes precedence over `webhook_url`.
    pub sink: Option<std::sync::Arc<dyn AuditSink>>,
    /// Records per batch.
    pub batch_size: i64,
    /// Capped exponential backoff after a sink failure.
    pub backoff: ExportBackoff,
    /// How long a claim holds a shard's cursor, and the timeout applied to the
    /// sink call itself. Must exceed the sink's own per-request timeout — see
    /// [`DEFAULT_EXPORT_LEASE`].
    pub lease: std::time::Duration,
    /// HMAC key for the audit hash chain (issue #1838). `None` turns the chain
    /// off. See [`crate::audit_chain`].
    pub chain_key: Option<CallbackSecret>,
    /// Keys the exporter accepts on a stored chain checkpoint, but never signs
    /// with. Set them for a key rotation.
    pub chain_accept_keys: Vec<CallbackSecret>,
}

/// A webhook URL reduced to its origin, for diagnostics.
///
/// A SIEM ingest endpoint routinely carries its credential in the path or the
/// query string (`.../services/collector/<token>`, `?api_key=...`). So the full
/// URL is a secret in the same way the HMAC key is (issue #953). The `Debug`
/// impl of `AuditExportBuilderConfig` is hand-written to keep secrets out of
/// logs and panic messages. It already redacts the HMAC key and the sink, but
/// it printed the URL verbatim. That is the same leak that
/// `audit_sink::describe_without_url` prevents on the error path. The
/// origin is what makes a config dump useful ("which host is this pointed at?")
/// and is the part that is not a credential.
///
/// Falls back to a marker, not the input, when the URL cannot be parsed. An
/// unparseable string must not be echoed on the assumption that it is harmless.
///
/// Reads the origin from a full [`url::Url::parse`], not a hand-rolled
/// split (issue #1274). A manual split trusts the input's shape. It
/// missed a backslash standing in for `/`. It also read a malformed
/// `host:port` authority as valid — `s3cr3t` is not a port, so the real
/// parser rejects the whole string. Either way, the secret rode along
/// after it. Delegating to the parser closes the whole class: this
/// function can only render a host the parser itself accepted.
pub fn redact_webhook_url(url: &str) -> String {
    let Ok(parsed) = url::Url::parse(url) else {
        return "<unparseable webhook url redacted>".to_string();
    };
    let Some(host) = parsed.host_str() else {
        return "<unparseable webhook url redacted>".to_string();
    };
    // A port is part of the origin, not the credential (issue #1274). Two
    // targets at the same host on different ports are different
    // endpoints. `Url::port()` already omits the scheme's default port,
    // so this adds nothing for a bare `https://host/...` origin.
    let port = parsed.port().map_or_else(String::new, |p| format!(":{p}"));
    format!("{}://{host}{port}/<redacted>", parsed.scheme())
}

impl std::fmt::Debug for AuditExportBuilderConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuditExportBuilderConfig")
            .field("allowlist", &self.allowlist)
            .field("allow_http", &self.allow_http)
            .field("allow_ip_literals", &self.allow_ip_literals)
            .field(
                "webhook_url",
                &self.webhook_url.as_deref().map(redact_webhook_url),
            )
            .field("secret", &self.secret)
            .field("sink", &self.sink.as_ref().map(|_| "<AuditSink>"))
            .field("batch_size", &self.batch_size)
            .field("backoff", &self.backoff)
            .field("lease", &self.lease)
            .field("chain_key", &self.chain_key)
            .field("chain_accept_keys", &self.chain_accept_keys)
            .finish()
    }
}

impl Default for AuditExportBuilderConfig {
    fn default() -> Self {
        Self {
            allowlist: crate::completion_callback::HostAllowlist::new(),
            allow_http: false,
            allow_ip_literals: false,
            webhook_url: None,
            secret: None,
            sink: None,
            batch_size: DEFAULT_EXPORT_BATCH_SIZE,
            backoff: ExportBackoff::default(),
            lease: DEFAULT_EXPORT_LEASE,
            chain_key: None,
            chain_accept_keys: Vec::new(),
        }
    }
}

impl AuditExportBuilderConfig {
    /// `true` when audit export should be installed at all.
    #[must_use]
    pub const fn is_enabled(&self) -> bool {
        self.sink.is_some() || self.webhook_url.is_some()
    }

    /// The [`crate::completion_callback::SsrfPolicy`] implied by this config.
    #[must_use]
    pub fn ssrf_policy(&self) -> crate::completion_callback::SsrfPolicy {
        crate::completion_callback::SsrfPolicy {
            allowlist: self.allowlist.clone(),
            allow_http: self.allow_http,
            allow_ip_literals: self.allow_ip_literals,
        }
    }

    /// `true` when a signed webhook is configured but no HMAC key is.
    ///
    /// Fails the build rather than warning (issue #953). The signature *is*
    /// the tamper-evidence control this feature promises. HMAC-SHA256 accepts
    /// a zero-length key. So an unconfigured secret does not produce a missing
    /// header. It produces a well-formed `X-Harvest-Signature` that anyone can
    /// recompute. A receiver would then see a valid signature on a batch any
    /// third party could have forged. That is worse than no signature at all.
    /// A startup `tracing::warn!` on a fleet is not a control.
    ///
    /// Only the *webhook* path is gated. An embedder-supplied [`AuditSink`]
    /// may authenticate however it likes (IAM, mTLS, a local file). So an
    /// absent HMAC key there is legitimate and only warns.
    #[must_use]
    pub fn webhook_is_missing_a_secret(&self) -> bool {
        if self.sink.is_some() || self.webhook_url.is_none() {
            return false;
        }
        // An *explicitly empty* secret is missing, not configured (issue #953).
        // `audit_export_secret(env::var("...")
        // .unwrap_or_default())` with the variable unset yields
        // `Some(CallbackSecret(b""))`, which an `is_none()` check waves through
        // — and produces exactly the publicly-reproducible signature this
        // check exists to reject. Failing closed has to mean the bytes, not
        // the `Option`.
        self.secret
            .as_ref()
            .is_none_or(|secret| secret.as_bytes().is_empty())
    }

    /// Validate the configured webhook URL against this config's own SSRF
    /// policy. Called at `HarvestBuilder::try_build()` time so a bad sink URL
    /// fails startup rather than silently never delivering.
    ///
    /// An embedder-supplied [`AuditSink`] is not validated here — it is not a
    /// URL, and where it ships is the embedder's decision.
    ///
    /// Skipped entirely when an embedder-supplied `sink` is set. This matches
    /// [`Self::webhook_is_missing_a_secret`] and the documented precedence.
    /// The sink wins, no `ReqwestAuditSink` is ever constructed, and no
    /// request can reach the URL. Failing startup on a stale or
    /// non-allowlisted URL that nothing calls is a false positive (issue
    /// #953). The two webhook checks must agree about when a webhook is live.
    /// Otherwise a config that skips one still trips the other.
    ///
    /// # Errors
    /// Returns the `(url, rejection)` pair when the webhook URL fails
    /// validation.
    pub fn validate_webhook_url(
        &self,
    ) -> Result<(), (String, crate::completion_callback::SsrfRejection)> {
        if self.sink.is_some() {
            return Ok(());
        }
        let Some(url) = &self.webhook_url else {
            return Ok(());
        };
        let policy = self.ssrf_policy();
        crate::completion_callback::validate_target_url(url, &policy)
            .map(|_| ())
            // The REDACTED origin, never the full URL (issue #953). This pair
            // becomes `HarvestBuilderError::AuditSinkRejected`. A startup
            // failure writes its `Display` straight to the logs. A SIEM ingest
            // URL carries its credential in the path or query. Redacting here
            // rather than at the construction site means the full URL cannot
            // escape through this result at all.
            //
            // Nothing diagnostic is lost. Every `SsrfRejection` variant
            // discriminates on an ORIGIN property: scheme, host, port, IP
            // literal or userinfo. So the origin explains the rejection, and
            // the dropped part is exactly the secret part.
            .map_err(|rejection| (redact_webhook_url(url), rejection))
    }

    /// The claim lease, floored at one second.
    ///
    /// A zero lease makes every claim immediately reclaimable and gives the
    /// sink call a zero timeout. Every batch would then fail before it was
    /// sent.
    #[must_use]
    pub fn effective_lease(&self) -> std::time::Duration {
        self.lease.max(std::time::Duration::from_secs(1))
    }

    /// Batch size clamped into the supported range.
    #[must_use]
    pub const fn effective_batch_size(&self) -> i64 {
        if self.batch_size < 1 {
            1
        } else if self.batch_size > MAX_EXPORT_BATCH_SIZE {
            MAX_EXPORT_BATCH_SIZE
        } else {
            self.batch_size
        }
    }
}
