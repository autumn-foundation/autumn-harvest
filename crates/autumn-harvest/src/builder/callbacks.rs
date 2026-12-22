//! Completion callback and audit export settings of the builder.

use std::sync::Arc;

use super::HarvestBuilder;

impl HarvestBuilder {
    /// Register a builder-wide default completion-callback target (issue #605).
    ///
    /// The URL receives a signed POST of the terminal result for every
    /// workflow whose effective target set includes it. Per-execution targets
    /// from a start option are unioned with these defaults.
    ///
    /// The target is validated against the configured SSRF host allowlist
    /// at [`try_build`](Self::try_build) time. If the target's host is not
    /// allowlisted yet, call
    /// [`completion_callback_allowlist`](Self::completion_callback_allowlist)
    /// first. Otherwise `try_build` returns
    /// [`HarvestBuilderError::CallbackTargetRejected`].
    #[must_use]
    pub fn completion_callback_default(
        mut self,
        url: impl Into<String>,
        filter: crate::completion_callback::EventFilter,
    ) -> Self {
        self.completion_callback_config
            .default_targets
            .push(crate::completion_callback::CallbackTarget::new(url, filter));
        self
    }

    /// Configure the SSRF host allowlist for completion-callback targets
    /// (issue #605). Every registered target (builder default or
    /// per-execution) must match an entry here (exact host or `*.suffix`)
    /// or it is rejected at registration time.
    #[must_use]
    pub fn completion_callback_allowlist(
        mut self,
        allowlist: crate::completion_callback::HostAllowlist,
    ) -> Self {
        self.completion_callback_config.allowlist = allowlist;
        self
    }

    /// Permit `http://` completion-callback targets (default: `https://` only).
    #[must_use]
    pub const fn completion_callback_allow_http(mut self, allow: bool) -> Self {
        self.completion_callback_config.allow_http = allow;
        self
    }

    /// Permit IP-literal completion-callback target hosts, subject to the
    /// private/loopback/link-local rejection rules (default: rejected).
    #[must_use]
    pub const fn completion_callback_allow_ip_literals(mut self, allow: bool) -> Self {
        self.completion_callback_config.allow_ip_literals = allow;
        self
    }

    /// Set the HMAC secret used to sign every completion-callback delivery's
    /// `X-Harvest-Signature` header (issue #605), so receivers can verify
    /// authenticity and reject replays. If never called, deliveries are
    /// still signed but with an empty key — operators enabling completion
    /// callbacks should always set a real secret.
    #[must_use]
    pub fn completion_callback_secret(mut self, secret: impl Into<Vec<u8>>) -> Self {
        self.completion_callback_config.secret =
            Some(crate::completion_callback::CallbackSecret::new(secret));
        self
    }

    /// Override the default delivery retry policy (issue #605). Defaults to
    /// [`crate::completion_callback::default_delivery_retry_policy`] (~1 hour window).
    #[must_use]
    pub fn completion_callback_retry_policy(mut self, policy: crate::policy::RetryPolicy) -> Self {
        self.completion_callback_config.retry_policy = policy;
        self
    }

    /// Override the outbound HTTP transport for completion-callback delivery
    /// (issue #605). When not called, the plugin substitutes its default
    /// `reqwest`-based implementation at startup — core ships no HTTP client.
    #[must_use]
    pub fn completion_callback_deliverer(
        mut self,
        deliverer: impl crate::completion_callback::CompletionCallbackDeliverer,
    ) -> Self {
        self.completion_callback_config.deliverer = Some(Arc::new(deliverer));
        self
    }

    /// Replace the whole completion-callback config.
    ///
    /// A host that builds the config in one place, such as the plugin,
    /// passes it here. The fields keep the meaning of the setters above.
    #[must_use]
    pub fn completion_callback_settings(
        mut self,
        config: crate::completion_callback::CompletionCallbackBuilderConfig,
    ) -> Self {
        self.completion_callback_config = config;
        self
    }

    /// The completion-callback config collected so far.
    ///
    /// A backend that starts from the builder resolves its runtime config
    /// from it with
    /// [`resolve_callback_runtime_config`](crate::completion_callback::resolve_callback_runtime_config).
    #[must_use]
    pub const fn completion_callback_config(
        &self,
    ) -> &crate::completion_callback::CompletionCallbackBuilderConfig {
        &self.completion_callback_config
    }

    // ── Audit export to an external sink (issue #953) ────────────────────

    /// Ship every management-API audit record to an operator-run
    /// signed-webhook endpoint (issue #953).
    ///
    /// Enables the exporter. Batches are `POSTed` as JSON lines, HMAC-signed
    /// with the same `X-Harvest-Signature` scheme as completion callbacks;
    /// see `docs/audit-export.md` for the receiver contract and the
    /// OTLP-logs mapping.
    ///
    /// The URL is SSRF-validated at [`try_build`](Self::try_build) time
    /// against the audit-export allowlist — call
    /// [`audit_export_allowlist`](Self::audit_export_allowlist) first, or
    /// `try_build` returns [`HarvestBuilderError::AuditSinkRejected`].
    ///
    /// The `reqwest` transport lives in `autumn-harvest-plugin`; a direct
    /// core embedder must supply
    /// [`audit_export_sink`](Self::audit_export_sink) instead.
    #[must_use]
    pub fn audit_export_webhook(mut self, url: impl Into<String>) -> Self {
        self.audit_export_config.webhook_url = Some(url.into());
        self
    }

    /// Turn on the opt-in write ledger of agent writes (issue #3073).
    ///
    /// The ledger is off by default. With it on, each write-path activity
    /// stages one entry per resolved step. The engine stores the entries in
    /// the transaction that completes the attempt. An entry holds codes and
    /// keyed digests only, never a payload. A digest is an HMAC under a
    /// random key of the run, sealed under the root of `config`.
    ///
    /// The `SQLite` plugin passes the same config to its runtime.
    #[must_use]
    pub fn write_ledger(mut self, config: crate::write_ledger::WriteLedgerConfig) -> Self {
        self.write_ledger = Some(Arc::new(config));
        self
    }

    /// Supply a custom [`crate::audit_export::AuditSink`] — a Kinesis writer,
    /// an OTLP-logs bridge, a file appender — instead of the plugin's default
    /// signed webhook. Takes precedence over
    /// [`audit_export_webhook`](Self::audit_export_webhook).
    #[must_use]
    pub fn audit_export_sink(mut self, sink: impl crate::audit_export::AuditSink) -> Self {
        self.audit_export_config.sink = Some(Arc::new(sink));
        self
    }

    /// Allowlist of hosts an audit-export webhook URL may point at.
    #[must_use]
    pub fn audit_export_allowlist(
        mut self,
        allowlist: crate::completion_callback::HostAllowlist,
    ) -> Self {
        self.audit_export_config.allowlist = allowlist;
        self
    }

    /// Permit `http://` audit-export sink URLs (default: HTTPS only).
    ///
    /// Audit records name who acted on which tenant; shipping them in
    /// cleartext is itself a finding, so this is opt-in.
    #[must_use]
    pub const fn audit_export_allow_http(mut self, allow: bool) -> Self {
        self.audit_export_config.allow_http = allow;
        self
    }

    /// Permit IP-literal audit-export sink hosts (default: rejected).
    #[must_use]
    pub const fn audit_export_allow_ip_literals(mut self, allow: bool) -> Self {
        self.audit_export_config.allow_ip_literals = allow;
        self
    }

    /// HMAC key for the `X-Harvest-Signature` header on exported batches.
    #[must_use]
    pub fn audit_export_secret(mut self, secret: impl Into<Vec<u8>>) -> Self {
        self.audit_export_config.secret =
            Some(crate::completion_callback::CallbackSecret::new(secret));
        self
    }

    /// Turn on the keyed audit hash chain (issue #1838).
    ///
    /// The exporter stamps each row it sequences with an HMAC-SHA256 link to
    /// the row before it. Keep the key outside the database. A key shorter than
    /// [`crate::audit_chain::MIN_CHAIN_KEY_BYTES`] fails
    /// [`try_build`](Self::try_build). See `docs/audit-export.md`.
    #[must_use]
    pub fn audit_export_chain_key(mut self, key: impl Into<Vec<u8>>) -> Self {
        self.audit_export_config.chain_key =
            Some(crate::completion_callback::CallbackSecret::new(key));
        self
    }

    /// Accept `key` on a stored audit chain checkpoint (issue #1838).
    ///
    /// The exporter extends only a checkpoint that a known key signed. Add the
    /// old key here during a key rotation. The exporter never signs with it.
    /// A short key fails [`try_build`](Self::try_build). See
    /// `docs/audit-export.md`.
    #[must_use]
    pub fn audit_export_chain_accept_key(mut self, key: impl Into<Vec<u8>>) -> Self {
        self.audit_export_config
            .chain_accept_keys
            .push(crate::completion_callback::CallbackSecret::new(key));
        self
    }

    /// Records per exported batch. Clamped to
    /// `[1, crate::audit_export::MAX_EXPORT_BATCH_SIZE]`; defaults to
    /// [`crate::audit_export::DEFAULT_EXPORT_BATCH_SIZE`].
    #[must_use]
    pub const fn audit_export_batch_size(mut self, size: i64) -> Self {
        self.audit_export_config.batch_size = size;
        self
    }

    /// Capped exponential backoff applied after a sink failure.
    ///
    /// There is deliberately no attempt ceiling: an audit record is a
    /// compliance artifact and is retried until the sink accepts it.
    #[must_use]
    pub const fn audit_export_backoff(
        mut self,
        backoff: crate::audit_export::ExportBackoff,
    ) -> Self {
        self.audit_export_config.backoff = backoff;
        self
    }

    /// How long one exporter holds a shard's cursor while a batch is in
    /// flight — and the timeout applied to the sink call itself. Defaults to
    /// [`crate::audit_export::DEFAULT_EXPORT_LEASE`] (60s); floored at 1s.
    ///
    /// **Set this above the per-request timeout of your sink.** If a sink can
    /// outlive its lease, the claim of the next tick supersedes every attempt.
    /// The cursor then never advances, and the sink gets the same batch
    /// forever. The bundled `ReqwestAuditSink` defaults to a 30s request
    /// timeout against this 60s lease.
    #[must_use]
    pub const fn audit_export_lease(mut self, lease: std::time::Duration) -> Self {
        self.audit_export_config.lease = lease;
        self
    }

    /// Replace every `audit_export_*` option with `config` (issue #953).
    ///
    /// `HarvestPlugin::audit_export` calls it, so a plugin app sets the
    /// export on either backend. [`try_build`](Self::try_build) checks the
    /// result as it checks each single option.
    #[must_use]
    pub fn audit_export(mut self, config: crate::audit_export::AuditExportBuilderConfig) -> Self {
        self.audit_export_config = config;
        self
    }
}
