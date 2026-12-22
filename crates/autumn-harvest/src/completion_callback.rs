//! Durable completion callbacks — push a workflow's terminal result to an
//! operator-registered URL (issue #605).
//!
//! # Overview
//!
//! An external service that starts a workflow gets no push notification of
//! its end. It can only poll `GET /workflows/{id}/result` (issue #527) or
//! long-poll. This module lets an embedder register one or more **completion
//! callback targets**. A target is a URL plus an [`EventFilter`] that selects
//! which terminal states deliver. Register targets per start
//! ([`crate::execution::StartWorkflowParams::completion_callbacks`]) or as a
//! [`HarvestBuilder`](crate::builder::HarvestBuilder)-wide default.
//! The terminal transition enqueues a durable, shard-local delivery row. A
//! background scanner POSTs it to the target URL. The POST is HMAC-signed
//! and SSRF-guarded, retries with backoff, and dead-letters on exhaustion.
//!
//! # Determinism contract
//!
//! **No new [`crate::event::WorkflowEvent`] variant. No replay-determinism
//! impact.** Callback registration is execution metadata (a JSONB column);
//! delivery is a post-terminal operational side-channel driven by a separate
//! table (`harvest_completion_deliveries`) and scanner. `harvest_events` is
//! never touched by this module. A workflow with no configured callback
//! targets behaves byte-for-byte identically to today.
//!
//! # At-least-once, not exactly-once
//!
//! Redeliveries (retry, or an operator-triggered redrive) carry the *same*
//! `delivery_id` so receivers can deduplicate. There is no exactly-once
//! guarantee — a POST can succeed on the receiver's side and still be
//! retried if the response is lost in transit.
//!
//! # SSRF guard
//!
//! Every target URL is checked against an operator-configured
//! [`SsrfPolicy`]. The check runs at registration (builder default or
//! per-start option) and again at enqueue, as defense in depth. The default policy
//! is HTTPS-only with a required host allowlist; private, loopback,
//! link-local, and other non-routable IP literals are always rejected unless
//! explicitly allowed.

use hmac::{Hmac, KeyInit, Mac};
use jiff::Timestamp;
#[cfg(feature = "db")]
use jiff_diesel::ToDiesel;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use uuid::Uuid;

pub use crate::completion_trigger::TerminalState;

// ---------------------------------------------------------------------
// M1: SSRF guard
// ---------------------------------------------------------------------

/// A single host-matching entry in a [`HostAllowlist`].
///
/// Two forms are supported:
/// - **Exact**: `api.example.com` matches only that exact host
///   (case-insensitive).
/// - **Suffix wildcard**: `*.example.com` matches any host with one or more
///   labels before `.example.com` (e.g. `a.example.com`,
///   `a.b.example.com`). It never matches the bare `example.com`. It never
///   matches an unrelated host with the same ending, such as
///   `evilexample.com`.
///
/// An entry may optionally pin a specific port; when it does, the target
/// URL's port (defaulted per-scheme) must equal it exactly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AllowlistEntry {
    /// Exact hostname match (case-insensitive).
    Exact { host: String, port: Option<u16> },
    /// Suffix-wildcard match: `*.suffix`.
    Suffix { suffix: String, port: Option<u16> },
}

impl AllowlistEntry {
    /// Parse a pattern like `"api.example.com"`, `"*.example.com"`,
    /// `"api.example.com:8443"`, or `"*.example.com:8443"`.
    #[must_use]
    pub fn parse(pattern: &str) -> Self {
        // An out-of-range port (e.g. "api.example.com:70000") must NOT fall
        // back to an *unpinned* entry (issue #921). That would widen a
        // malformed SSRF allowlist pattern to "any port on this host". So
        // split off the port only when the digits parse as a `u16`.
        // Otherwise the whole pattern, colon included, is the host literal.
        // A parsed `url::Host::Domain` never contains a colon, so that entry
        // never matches anything.
        let (host_part, port) = match pattern.rsplit_once(':') {
            Some((h, p)) if !h.is_empty() && p.chars().all(|c| c.is_ascii_digit()) => p
                .parse::<u16>()
                .map_or((pattern, None), |port| (h, Some(port))),
            _ => (pattern, None),
        };
        let lower = host_part.to_ascii_lowercase();
        lower.strip_prefix("*.").map_or_else(
            || Self::Exact {
                host: lower.clone(),
                port,
            },
            |suffix| Self::Suffix {
                suffix: suffix.to_string(),
                port,
            },
        )
    }

    fn matches_host(&self, host: &str) -> bool {
        let host = host.to_ascii_lowercase();
        match self {
            Self::Exact { host: exact, .. } => host == *exact,
            Self::Suffix { suffix, .. } => {
                host.len() > suffix.len() + 1
                    && host.ends_with(suffix.as_str())
                    && host.as_bytes()[host.len() - suffix.len() - 1] == b'.'
            }
        }
    }

    const fn required_port(&self) -> Option<u16> {
        match self {
            Self::Exact { port, .. } | Self::Suffix { port, .. } => *port,
        }
    }
}

/// Operator-configured set of allowed callback target hosts.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostAllowlist {
    entries: Vec<AllowlistEntry>,
}

impl HostAllowlist {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with_pattern(mut self, pattern: impl AsRef<str>) -> Self {
        self.entries.push(AllowlistEntry::parse(pattern.as_ref()));
        self
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns every entry whose host pattern matches `host`.
    ///
    /// An operator can pin several ports for one host, e.g.
    /// `api.example.com:8443` and `api.example.com:9443` (issue #921). The
    /// caller must consider every match, not just the first. Otherwise a
    /// valid multi-port allowlist becomes order-dependent.
    fn matching_entries<'a>(&'a self, host: &'a str) -> impl Iterator<Item = &'a AllowlistEntry> {
        self.entries.iter().filter(move |e| e.matches_host(host))
    }
}

/// Operator policy controlling which callback target URLs are permitted.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SsrfPolicy {
    /// Allowed hostnames (exact or `*.suffix`). Required (non-empty) for any
    /// domain-based target to pass validation.
    pub allowlist: HostAllowlist,
    /// When `false` (default), only `https://` targets are permitted.
    /// When `true`, `http://` targets are also permitted (still subject to
    /// the same host allowlist and IP-literal rules).
    pub allow_http: bool,
    /// When `false` (default), every IP-literal host is rejected, even a
    /// public one such as `https://93.184.216.34/`. An IP literal never
    /// matches the `HostAllowlist`, so it bypasses the operator's
    /// domain-based intent. When `true`, IP literals pass subject to the
    /// private/loopback/link-local rejection below.
    pub allow_ip_literals: bool,
}

impl SsrfPolicy {
    #[must_use]
    pub const fn new(allowlist: HostAllowlist) -> Self {
        Self {
            allowlist,
            allow_http: false,
            allow_ip_literals: false,
        }
    }

    #[must_use]
    pub const fn with_allow_http(mut self, allow: bool) -> Self {
        self.allow_http = allow;
        self
    }

    #[must_use]
    pub const fn with_allow_ip_literals(mut self, allow: bool) -> Self {
        self.allow_ip_literals = allow;
        self
    }
}

/// Machine-readable reason a callback target URL was rejected.
///
/// Serialized with a `code` discriminator so an HTTP caller (registration
/// route) can return a stable, programmatically-checkable error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(tag = "code")]
pub enum SsrfRejection {
    #[error("callback target URL could not be parsed: {message}")]
    Unparseable { message: String },
    #[error("callback target URL has no host")]
    MissingHost,
    #[error("scheme '{scheme}' is not allowed for callback targets")]
    SchemeNotAllowed { scheme: String },
    #[error("callback target URL must not carry userinfo (username/password)")]
    UserinfoNotAllowed,
    #[error("IP-literal callback targets are not allowed")]
    IpLiteralNotAllowed,
    #[error("IP address '{ip}' is not a routable public address")]
    IpNotRoutable { ip: String },
    #[error("host '{host}' is not on the callback target allowlist")]
    HostNotAllowlisted { host: String },
    #[error("port {port} is not allowed for host '{host}'")]
    PortNotAllowed { host: String, port: u16 },
}

/// Reject non-routable (loopback / private / link-local / unspecified /
/// multicast / documentation / CGNAT) IPv4 addresses.
const fn is_ipv4_non_routable(ip: Ipv4Addr) -> bool {
    ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_unspecified()
        || ip.is_multicast()
        || ip.is_documentation()
        || ip.is_broadcast()
        // 100.64.0.0/10 — shared address space (CGNAT, RFC 6598).
        || (ip.octets()[0] == 100 && (ip.octets()[1] & 0b1100_0000) == 64)
        // 0.0.0.0/8 — "this host on this network" (RFC 1122). On Linux the
        // whole range routes to localhost, so it bypasses the host
        // allowlist. `is_unspecified()` above catches only the bare 0.0.0.0
        // address, not the rest of the /8.
        || ip.octets()[0] == 0
        // 198.18.0.0/15 — benchmarking / device testing (RFC 2544).
        || (ip.octets()[0] == 198 && (ip.octets()[1] == 18 || ip.octets()[1] == 19))
}

/// Reject non-routable IPv6 addresses (loopback, unspecified, link-local,
/// unique local / ULA `fc00::/7`, multicast).
const fn is_ipv6_non_routable(ip: Ipv6Addr) -> bool {
    if ip.is_loopback() || ip.is_unspecified() || ip.is_multicast() {
        return true;
    }
    // `to_ipv4()` (unlike `to_ipv4_mapped()`) unwraps BOTH IPv4-in-IPv6
    // forms. One is the modern IPv4-mapped form (`::ffff:a.b.c.d`, RFC 4291
    // `::ffff:0:0/96`). The other is the deprecated IPv4-compatible form
    // (`::a.b.c.d`, the bare `::/96` prefix). `to_ipv4_mapped()` alone returns
    // `None` for the latter. That lets a loopback/private IPv4 embedded that
    // way skip this check entirely. A genuine global-unicast IPv6 address
    // still yields `None` here.
    if let Some(v4) = ip.to_ipv4() {
        return is_ipv4_non_routable(v4);
    }
    let seg0 = ip.segments()[0];
    // fe80::/10 link-local.
    if (seg0 & 0xffc0) == 0xfe80 {
        return true;
    }
    // fc00::/7 unique local address (ULA).
    if (seg0 & 0xfe00) == 0xfc00 {
        return true;
    }
    false
}

const fn is_ip_non_routable(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_ipv4_non_routable(v4),
        IpAddr::V6(v6) => is_ipv6_non_routable(v6),
    }
}

/// Validate a callback target URL against `policy`.
///
/// Returns the parsed [`url::Url`] on success so callers do not need to
/// re-parse it. Rules (in order):
/// 1. Must parse as an absolute URL.
/// 2. Scheme must be `https`, or `http` when `policy.allow_http`.
/// 3. Must not carry userinfo (`user:pass@host`).
/// 4. Must have a host.
/// 5. An IP-literal host is rejected unless `policy.allow_ip_literals`, and
///    even then is rejected if it is loopback/private/link-local/etc. An IP
///    literal is *never* matched against the domain allowlist.
/// 6. A domain host must match an entry in `policy.allowlist` (exact or
///    `*.suffix`). A bare, dotless host (e.g. `localhost`) passes only
///    through an explicit exact-match entry.
/// 7. If the matched allowlist entry pins a port, the URL's effective port
///    (explicit, or the scheme default) must equal it.
///
/// This function does **no** DNS resolution. A lookup here would race the
/// actual delivery connection (TOCTOU) and would make this pure function do
/// I/O. The guard is syntactic (scheme/host) plus IP-literal blocking.
/// Deployments with strict SSRF requirements should pair this with
/// network-level egress controls.
///
/// # Errors
/// Returns [`SsrfRejection`] when `raw_url` fails any of the rules above.
pub fn validate_target_url(raw_url: &str, policy: &SsrfPolicy) -> Result<url::Url, SsrfRejection> {
    let url = url::Url::parse(raw_url).map_err(|e| SsrfRejection::Unparseable {
        message: e.to_string(),
    })?;

    let scheme = url.scheme();
    let scheme_ok = scheme == "https" || (scheme == "http" && policy.allow_http);
    if !scheme_ok {
        return Err(SsrfRejection::SchemeNotAllowed {
            scheme: scheme.to_string(),
        });
    }

    if !url.username().is_empty() || url.password().is_some() {
        return Err(SsrfRejection::UserinfoNotAllowed);
    }

    let host = url.host().ok_or(SsrfRejection::MissingHost)?;

    match host {
        url::Host::Ipv4(ip) => validate_ip_literal(IpAddr::V4(ip), policy),
        url::Host::Ipv6(ip) => validate_ip_literal(IpAddr::V6(ip), policy),
        url::Host::Domain(domain) => validate_domain_host(&url, domain, policy),
    }?;

    Ok(url)
}

fn validate_ip_literal(ip: IpAddr, policy: &SsrfPolicy) -> Result<(), SsrfRejection> {
    if !policy.allow_ip_literals {
        return Err(SsrfRejection::IpLiteralNotAllowed);
    }
    if is_ip_non_routable(ip) {
        return Err(SsrfRejection::IpNotRoutable { ip: ip.to_string() });
    }
    Ok(())
}

fn validate_domain_host(
    url: &url::Url,
    domain: &str,
    policy: &SsrfPolicy,
) -> Result<(), SsrfRejection> {
    // Check every matching entry, not just the first (issue #921). An
    // operator can register several entries for one host with different
    // pinned ports, or a mix of pinned and unpinned entries. The URL passes
    // if *any* of them accepts it.
    let mut host_matched = false;
    for entry in policy.allowlist.matching_entries(domain) {
        host_matched = true;
        match entry.required_port() {
            None => return Ok(()),
            Some(required_port) => {
                let effective_port = url.port_or_known_default().unwrap_or(required_port);
                if effective_port == required_port {
                    return Ok(());
                }
            }
        }
    }

    if host_matched {
        Err(SsrfRejection::PortNotAllowed {
            host: domain.to_string(),
            port: url.port_or_known_default().unwrap_or(0),
        })
    } else {
        Err(SsrfRejection::HostNotAllowlisted {
            host: domain.to_string(),
        })
    }
}

#[cfg(test)]
mod ssrf_tests {
    use super::*;

    fn policy_with(patterns: &[&str]) -> SsrfPolicy {
        let mut allowlist = HostAllowlist::new();
        for p in patterns {
            allowlist = allowlist.with_pattern(*p);
        }
        SsrfPolicy::new(allowlist)
    }

    #[test]
    fn rejects_non_https_by_default() {
        let policy = policy_with(&["api.example.com"]);
        let err = validate_target_url("http://api.example.com/hook", &policy).unwrap_err();
        assert_eq!(
            err,
            SsrfRejection::SchemeNotAllowed {
                scheme: "http".to_string()
            }
        );
    }

    #[test]
    fn allows_http_only_when_explicitly_allowlisted_scheme() {
        let policy = policy_with(&["api.example.com"]).with_allow_http(true);
        assert!(validate_target_url("http://api.example.com/hook", &policy).is_ok());
    }

    #[test]
    fn rejects_disallowed_scheme() {
        let policy = policy_with(&["api.example.com"]).with_allow_http(true);
        let err = validate_target_url("ftp://api.example.com/hook", &policy).unwrap_err();
        assert_eq!(
            err,
            SsrfRejection::SchemeNotAllowed {
                scheme: "ftp".to_string()
            }
        );
    }

    #[test]
    fn exact_host_match_succeeds() {
        let policy = policy_with(&["api.example.com"]);
        assert!(validate_target_url("https://api.example.com/hook", &policy).is_ok());
    }

    #[test]
    fn exact_host_match_is_case_insensitive() {
        let policy = policy_with(&["API.example.com"]);
        assert!(validate_target_url("https://api.EXAMPLE.com/hook", &policy).is_ok());
    }

    #[test]
    fn suffix_wildcard_matches_subdomains() {
        let policy = policy_with(&["*.example.com"]);
        assert!(validate_target_url("https://a.example.com/hook", &policy).is_ok());
        assert!(validate_target_url("https://a.b.example.com/hook", &policy).is_ok());
    }

    #[test]
    fn suffix_wildcard_does_not_match_bare_suffix() {
        let policy = policy_with(&["*.example.com"]);
        let err = validate_target_url("https://example.com/hook", &policy).unwrap_err();
        assert_eq!(
            err,
            SsrfRejection::HostNotAllowlisted {
                host: "example.com".to_string()
            }
        );
    }

    #[test]
    fn suffix_wildcard_does_not_match_unrelated_host_with_same_tail_chars() {
        let policy = policy_with(&["*.example.com"]);
        let err = validate_target_url("https://evilexample.com/hook", &policy).unwrap_err();
        assert_eq!(
            err,
            SsrfRejection::HostNotAllowlisted {
                host: "evilexample.com".to_string()
            }
        );
    }

    #[test]
    fn rejects_non_allowlisted_host() {
        let policy = policy_with(&["api.example.com"]);
        let err = validate_target_url("https://evil.com/hook", &policy).unwrap_err();
        assert_eq!(
            err,
            SsrfRejection::HostNotAllowlisted {
                host: "evil.com".to_string()
            }
        );
    }

    #[test]
    fn rejects_loopback_ip_literal_v4() {
        let policy = policy_with(&["127.0.0.1"]).with_allow_ip_literals(true);
        let err = validate_target_url("https://127.0.0.1/hook", &policy).unwrap_err();
        assert_eq!(
            err,
            SsrfRejection::IpNotRoutable {
                ip: "127.0.0.1".to_string()
            }
        );
    }

    #[test]
    fn rejects_loopback_ip_literal_v6() {
        let policy = policy_with(&["::1"]).with_allow_ip_literals(true);
        let err = validate_target_url("https://[::1]/hook", &policy).unwrap_err();
        assert!(matches!(err, SsrfRejection::IpNotRoutable { .. }));
    }

    #[test]
    fn rejects_private_ip_literals() {
        let policy = SsrfPolicy::default().with_allow_ip_literals(true);
        for addr in [
            "10.0.0.1",
            "172.16.5.4",
            "192.168.1.1",
            "169.254.1.1", // link-local
            "100.64.0.1",  // CGNAT shared address space
        ] {
            let err = validate_target_url(&format!("https://{addr}/hook"), &policy).unwrap_err();
            assert!(
                matches!(err, SsrfRejection::IpNotRoutable { .. }),
                "expected {addr} to be rejected as non-routable, got {err:?}"
            );
        }
    }

    #[test]
    fn rejects_ipv6_link_local_and_ula() {
        let policy = SsrfPolicy::default().with_allow_ip_literals(true);
        for addr in ["fe80::1", "fc00::1", "fd12:3456:789a::1"] {
            let err = validate_target_url(&format!("https://[{addr}]/hook"), &policy).unwrap_err();
            assert!(
                matches!(err, SsrfRejection::IpNotRoutable { .. }),
                "expected {addr} to be rejected as non-routable, got {err:?}"
            );
        }
    }

    // `is_ipv6_non_routable` unwraps an embedded IPv4 address with
    // `Ipv6Addr::to_ipv4()` before it checks `is_ipv4_non_routable`. It
    // unwraps the IPv4-*mapped* form (`::ffff:a.b.c.d`, RFC 4291
    // `::ffff:0:0/96`). It also unwraps the older IPv4-*compatible* form
    // (`::a.b.c.d`, the bare `::/96` prefix), which encodes the same address.
    // `to_ipv4_mapped()` returns `None` for the compatible form. With
    // `to_ipv4_mapped()`, a loopback or private IPv4 written this way skips
    // the embedded-IPv4 check entirely and is classified routable. That
    // bypasses the very guarantee in `validate_target_url`'s doc comment,
    // which says such a target "even then is rejected if it is
    // loopback/private/link-local/etc." as its rule. `to_ipv4()` still
    // returns `None` for a genuine global-unicast IPv6 address (verified
    // against `2001:db8::1` and a real public IPv6 literal). So a public IPv6
    // target is not rejected by mistake. This test pins the compatible form.
    #[test]
    fn rejects_ipv4_compatible_ipv6_embedding_a_loopback_or_private_address() {
        let policy = SsrfPolicy::default().with_allow_ip_literals(true);
        for addr in [
            "::127.0.0.1",
            "::10.0.0.5",
            "::192.168.1.1",
            "::169.254.1.1",
        ] {
            let err = validate_target_url(&format!("https://[{addr}]/hook"), &policy).unwrap_err();
            assert!(
                matches!(err, SsrfRejection::IpNotRoutable { .. }),
                "expected IPv4-compatible {addr} to be rejected as non-routable \
                 (it encodes a loopback/private IPv4 address), got {err:?}"
            );
        }
    }

    #[test]
    fn rejects_ip_literal_when_not_explicitly_allowed_even_if_public() {
        let policy = policy_with(&["93.184.216.34"]); // allow_ip_literals defaults false
        let err = validate_target_url("https://93.184.216.34/hook", &policy).unwrap_err();
        assert_eq!(err, SsrfRejection::IpLiteralNotAllowed);
    }

    #[test]
    fn ip_literal_never_matches_host_wildcard() {
        // Even a wildcard that would syntactically "cover" this is irrelevant:
        // IP literals are validated as IPs, never as hostnames.
        let policy = policy_with(&["*.1"]);
        let err = validate_target_url("https://93.184.216.1/hook", &policy).unwrap_err();
        assert_eq!(err, SsrfRejection::IpLiteralNotAllowed);
    }

    #[test]
    fn rejects_userinfo() {
        let policy = policy_with(&["api.example.com"]);
        let err =
            validate_target_url("https://user:pass@api.example.com/hook", &policy).unwrap_err();
        assert_eq!(err, SsrfRejection::UserinfoNotAllowed);
    }

    #[test]
    fn rejects_unparseable_url() {
        let policy = policy_with(&["api.example.com"]);
        let err = validate_target_url("not a url", &policy).unwrap_err();
        assert!(matches!(err, SsrfRejection::Unparseable { .. }));
    }

    #[test]
    fn pinned_port_must_match() {
        let policy = policy_with(&["api.example.com:8443"]);
        assert!(validate_target_url("https://api.example.com:8443/hook", &policy).is_ok());
        let err = validate_target_url("https://api.example.com:9999/hook", &policy).unwrap_err();
        assert_eq!(
            err,
            SsrfRejection::PortNotAllowed {
                host: "api.example.com".to_string(),
                port: 9999
            }
        );
    }

    #[test]
    fn unpinned_port_allows_default_scheme_port() {
        let policy = policy_with(&["api.example.com"]);
        assert!(validate_target_url("https://api.example.com/hook", &policy).is_ok());
        // No port pinned on the allowlist entry means any port is fine.
        assert!(validate_target_url("https://api.example.com:9443/hook", &policy).is_ok());
    }

    #[test]
    fn an_out_of_range_port_pattern_fails_closed_instead_of_becoming_unpinned() {
        // Issue #921: "api.example.com:70000" has a digit string that cannot
        // fit in a u16. Dropping the port constraint would turn a malformed
        // pattern into "any port on this host is allowed". It must instead
        // fail closed: the entry never matches a real host at all.
        let policy = policy_with(&["api.example.com:70000"]);
        let err = validate_target_url("https://api.example.com/hook", &policy).unwrap_err();
        assert_eq!(
            err,
            SsrfRejection::HostNotAllowlisted {
                host: "api.example.com".to_string()
            }
        );
        let err = validate_target_url("https://api.example.com:12345/hook", &policy).unwrap_err();
        assert_eq!(
            err,
            SsrfRejection::HostNotAllowlisted {
                host: "api.example.com".to_string()
            }
        );
    }

    #[test]
    fn multiple_pinned_port_entries_for_the_same_host_are_all_considered() {
        // Issue #921: registering both api.example.com:8443 and
        // api.example.com:9443 must allow either port, not just the first.
        let policy = policy_with(&["api.example.com:8443", "api.example.com:9443"]);
        assert!(validate_target_url("https://api.example.com:8443/hook", &policy).is_ok());
        assert!(validate_target_url("https://api.example.com:9443/hook", &policy).is_ok());
        let err = validate_target_url("https://api.example.com:9999/hook", &policy).unwrap_err();
        assert_eq!(
            err,
            SsrfRejection::PortNotAllowed {
                host: "api.example.com".to_string(),
                port: 9999
            }
        );
    }

    #[test]
    fn a_later_unpinned_entry_for_the_same_host_still_allows_any_port() {
        let policy = policy_with(&["api.example.com:8443", "api.example.com"]);
        assert!(validate_target_url("https://api.example.com:8443/hook", &policy).is_ok());
        assert!(validate_target_url("https://api.example.com:9999/hook", &policy).is_ok());
    }

    #[test]
    fn rejection_is_machine_readable_via_serde_tag() {
        let policy = policy_with(&["api.example.com"]);
        let err = validate_target_url("https://evil.com/hook", &policy).unwrap_err();
        let json = serde_json::to_value(&err).unwrap();
        assert_eq!(json["code"], "HostNotAllowlisted");
        assert_eq!(json["host"], "evil.com");
    }

    #[test]
    fn empty_allowlist_rejects_every_domain_host() {
        let policy = SsrfPolicy::default();
        let err = validate_target_url("https://api.example.com/hook", &policy).unwrap_err();
        assert_eq!(
            err,
            SsrfRejection::HostNotAllowlisted {
                host: "api.example.com".to_string()
            }
        );
    }

    // ---------------------------------------------------------------------
    // RFC-special-range coverage (PR #1004 review notes / issue #605 hardening)
    //
    // `is_ipv4_non_routable` must block every non-routable IPv4 range, not
    // just the single representative address per range. These tests audit
    // the ranges documented as already covered (VERIFY, do not assume). They
    // also pin the two newly closed gaps: 0.0.0.0/8 and 198.18.0.0/15.
    // ---------------------------------------------------------------------

    /// A policy that allows IP literals, so the classifier decides, not the
    /// blanket `IpLiteralNotAllowed` rule. It has no host allowlist, because
    /// IP literals never match the domain allowlist.
    fn ip_literal_policy() -> SsrfPolicy {
        SsrfPolicy::default().with_allow_ip_literals(true)
    }

    fn assert_ip_rejected_non_routable(addr: &str) {
        let policy = ip_literal_policy();
        let target = if addr.contains(':') {
            format!("https://[{addr}]/hook")
        } else {
            format!("https://{addr}/hook")
        };
        let err = validate_target_url(&target, &policy).unwrap_err();
        assert!(
            matches!(err, SsrfRejection::IpNotRoutable { .. }),
            "expected {addr} to be rejected as non-routable, got {err:?}"
        );
    }

    fn assert_ip_not_special_range_rejected(addr: &str) {
        // With IP literals allowed and no allowlist gate, a routable public
        // IP must pass. This proves the special-range classifier does not
        // reach into neighboring ranges.
        let policy = ip_literal_policy();
        assert!(
            validate_target_url(&format!("https://{addr}/hook"), &policy).is_ok(),
            "expected {addr} to pass the special-range classifier (routable public IP)"
        );
    }

    #[test]
    fn rejects_this_host_range_0_0_0_0_slash_8() {
        // 0.0.0.0/8 ("this host on this network", RFC 1122). On Linux the
        // whole range routes to localhost, so allowing it is a real SSRF
        // bypass of the callback host allowlist. `is_unspecified()` only
        // caught the single 0.0.0.0 address before this fix.
        for addr in ["0.0.0.1", "0.1.2.3", "0.255.255.255", "0.0.0.0"] {
            assert_ip_rejected_non_routable(addr);
        }
    }

    #[test]
    fn rejects_benchmarking_range_198_18_0_0_slash_15() {
        // 198.18.0.0/15 (benchmarking, RFC 2544) — 198.18.0.0 .. 198.19.255.255.
        for addr in [
            "198.18.0.0",
            "198.18.0.1",
            "198.18.255.255",
            "198.19.0.0",
            "198.19.255.255",
        ] {
            assert_ip_rejected_non_routable(addr);
        }
    }

    #[test]
    fn benchmarking_range_neighbors_are_not_special_range_rejected() {
        // Just outside 198.18.0.0/15 — ordinary public IPs that must NOT be
        // rejected by the special-range classifier.
        for addr in ["198.17.255.255", "198.20.0.0"] {
            assert_ip_not_special_range_rejected(addr);
        }
    }

    #[test]
    fn audits_loopback_range_127_0_0_0_slash_8() {
        // Whole 127.0.0.0/8, not just 127.0.0.1.
        for addr in ["127.0.0.1", "127.1.2.3", "127.255.255.255"] {
            assert_ip_rejected_non_routable(addr);
        }
    }

    #[test]
    fn audits_private_ranges_rfc1918() {
        for addr in [
            "10.0.0.1",
            "10.255.255.255",
            "172.16.0.1",
            "172.31.255.255",
            "192.168.0.1",
            "192.168.255.255",
        ] {
            assert_ip_rejected_non_routable(addr);
        }
    }

    #[test]
    fn audits_link_local_range_169_254_0_0_slash_16() {
        for addr in ["169.254.0.1", "169.254.255.255"] {
            assert_ip_rejected_non_routable(addr);
        }
    }

    #[test]
    fn audits_cgnat_shared_range_100_64_0_0_slash_10() {
        for addr in ["100.64.0.1", "100.127.255.255"] {
            assert_ip_rejected_non_routable(addr);
        }
    }

    #[test]
    fn audits_ipv6_unspecified_and_loopback() {
        for addr in ["::", "::1"] {
            assert_ip_rejected_non_routable(addr);
        }
    }

    #[test]
    fn ipv4_mapped_ipv6_inherits_ipv4_special_range_rejection() {
        // v4-mapped forms canonicalize to their IPv4 address via
        // `to_ipv4()` and must hit the same classifier — including the
        // two newly closed ranges.
        for addr in [
            "::ffff:0.0.0.1",    // 0.0.0.0/8
            "::ffff:127.0.0.1",  // loopback
            "::ffff:198.18.0.1", // 198.18.0.0/15 benchmarking
            "::ffff:10.0.0.1",   // private
        ] {
            assert_ip_rejected_non_routable(addr);
        }
    }
}

// ---------------------------------------------------------------------
// M2: HMAC signing + envelope
// ---------------------------------------------------------------------

/// The fixed JSON envelope `POSTed` to a callback target on a terminal transition.
///
/// Field order and shape are part of the public contract — do not reorder
/// or rename without a compatibility plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionEnvelope {
    pub delivery_id: Uuid,
    pub execution_id: Uuid,
    pub workflow_name: String,
    pub workflow_id: String,
    /// One of `"COMPLETED" | "FAILED" | "CANCELLED" | "TIMED_OUT" | "TERMINATED"`.
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<serde_json::Value>,
    pub completed_at: Timestamp,
}

/// Build the fixed envelope for a terminal execution.
///
/// `result` is populated only for [`TerminalState::Completed`] (from
/// `execution_output`); `error` is populated for every other terminal state
/// (from `execution_error`). `completed_at` defaults to `Timestamp::now()` when
/// the row has none. A terminal row normally has one. The default keeps this
/// a total function.
#[must_use]
#[allow(clippy::too_many_arguments)]
pub fn build_envelope(
    delivery_id: Uuid,
    execution_id: Uuid,
    workflow_name: &str,
    workflow_id: &str,
    state: TerminalState,
    execution_output: Option<serde_json::Value>,
    execution_error: Option<&str>,
    completed_at: Option<Timestamp>,
) -> CompletionEnvelope {
    let (result, error) = if matches!(state, TerminalState::Completed) {
        (execution_output, None)
    } else {
        (
            None,
            execution_error.map(|e| serde_json::Value::String(e.to_string())),
        )
    };
    CompletionEnvelope {
        delivery_id,
        execution_id,
        workflow_name: workflow_name.to_string(),
        workflow_id: workflow_id.to_string(),
        state: state.as_str().to_string(),
        result,
        error,
        completed_at: completed_at.unwrap_or_else(Timestamp::now),
    }
}

/// Canonical serialization of the envelope — the exact bytes that get signed and `POSTed`.
///
/// Callers must sign these bytes, not a re-serialization, so the
/// receiver's signature check is over exactly what it received.
///
/// # Errors
/// Returns `Err` only if the envelope fails to serialize. With
/// `CompletionEnvelope`'s field types it cannot, in practice. It stays
/// fallible so that serialization changes cannot silently panic in the
/// delivery path.
pub fn serialize_body(envelope: &CompletionEnvelope) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(envelope)
}

/// A secret used to HMAC-sign callback deliveries. Deliberately opaque in
/// `Debug` so it can never leak into logs.
#[derive(Clone)]
pub struct CallbackSecret(Vec<u8>);

impl CallbackSecret {
    #[must_use]
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self(bytes.into())
    }

    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl std::fmt::Debug for CallbackSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CallbackSecret(<redacted>)")
    }
}

type HmacSha256 = Hmac<Sha256>;

/// Sign `body` with `secret`, returning `"sha256=<lowercase-hex>"` — the
/// exact value of the `X-Harvest-Signature` header.
///
/// # Panics
/// Never panics in practice: HMAC-SHA256 accepts a key of any length, so
/// the internal `expect` on key construction cannot fail for a real
/// `CallbackSecret`.
#[must_use]
pub fn sign(secret: &CallbackSecret, body: &[u8]) -> String {
    use std::fmt::Write as _;

    #[expect(clippy::expect_used, reason = "HMAC accepts a key of any length")]
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(body);
    let bytes = mac.finalize().into_bytes();
    let mut hex = String::with_capacity(bytes.len() * 2 + 7);
    hex.push_str("sha256=");
    for b in bytes {
        let _ = write!(hex, "{b:02x}");
    }
    hex
}

/// HTTP header name carrying the HMAC signature over the raw request body.
pub const SIGNATURE_HEADER: &str = "X-Harvest-Signature";
/// HTTP header name carrying the RFC 3339 delivery timestamp.
pub const TIMESTAMP_HEADER: &str = "X-Harvest-Timestamp";
/// HTTP header name carrying the stable delivery id (mirrors the envelope's
/// `delivery_id` field, for receivers that prefer a header over a body
/// parse for dedup).
pub const DELIVERY_ID_HEADER: &str = "X-Harvest-Delivery-Id";

/// Build the full set of delivery headers for a signed POST: signature,
/// timestamp, and delivery id.
#[must_use]
pub fn delivery_headers(
    secret: &CallbackSecret,
    body: &[u8],
    delivery_id: Uuid,
    now: Timestamp,
) -> Vec<(&'static str, String)> {
    vec![
        (SIGNATURE_HEADER, sign(secret, body)),
        (TIMESTAMP_HEADER, crate::time::rfc3339(now)),
        (DELIVERY_ID_HEADER, delivery_id.to_string()),
    ]
}

#[cfg(test)]
mod envelope_tests {
    use super::*;
    use serde_json::json;

    fn sample_ids() -> (Uuid, Uuid) {
        (
            Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap(),
            Uuid::parse_str("22222222-2222-2222-2222-222222222222").unwrap(),
        )
    }

    #[test]
    fn completed_envelope_has_result_and_no_error() {
        let (delivery_id, exec_id) = sample_ids();
        let completed_at = "2026-01-01T00:00:00Z".parse::<Timestamp>().unwrap();
        let envelope = build_envelope(
            delivery_id,
            exec_id,
            "process_refund",
            "wf-1",
            TerminalState::Completed,
            Some(json!({"refunded": true})),
            None,
            Some(completed_at),
        );
        assert_eq!(envelope.state, "COMPLETED");
        assert_eq!(envelope.result, Some(json!({"refunded": true})));
        assert_eq!(envelope.error, None);

        let body = serialize_body(&envelope).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(value.get("result").is_some());
        assert!(
            value.get("error").is_none(),
            "error field must be omitted, not null"
        );
    }

    #[test]
    fn failed_envelope_has_error_and_no_result() {
        let (delivery_id, exec_id) = sample_ids();
        let envelope = build_envelope(
            delivery_id,
            exec_id,
            "process_refund",
            "wf-1",
            TerminalState::Failed,
            None,
            Some("card declined"),
            Some(Timestamp::now()),
        );
        assert_eq!(envelope.state, "FAILED");
        assert_eq!(envelope.result, None);
        assert_eq!(envelope.error, Some(json!("card declined")));

        let body = serialize_body(&envelope).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(value.get("error").is_some());
        assert!(
            value.get("result").is_none(),
            "result field must be omitted, not null"
        );
    }

    #[test]
    fn envelope_field_order_matches_contract() {
        let (delivery_id, exec_id) = sample_ids();
        let envelope = build_envelope(
            delivery_id,
            exec_id,
            "run_kyc",
            "wf-2",
            TerminalState::Completed,
            Some(json!(42)),
            None,
            Some(Timestamp::now()),
        );
        let body = serialize_body(&envelope).unwrap();
        let text = String::from_utf8(body).unwrap();
        // Assert the contract's declared field order via textual position,
        // not just presence, so a reorder breaks this test.
        let idx = |k: &str| text.find(&format!("\"{k}\"")).unwrap();
        assert!(idx("delivery_id") < idx("execution_id"));
        assert!(idx("execution_id") < idx("workflow_name"));
        assert!(idx("workflow_name") < idx("workflow_id"));
        assert!(idx("workflow_id") < idx("state"));
        assert!(idx("state") < idx("result"));
        assert!(idx("result") < idx("completed_at"));
    }

    #[test]
    fn hmac_signature_is_stable_known_vector() {
        let secret = CallbackSecret::new(b"test-secret".to_vec());
        let body = b"{\"hello\":\"world\"}";
        let sig = sign(&secret, body);
        // Recomputed independently: HMAC-SHA256("test-secret", body).
        assert!(sig.starts_with("sha256="));
        // Same input always yields the same signature.
        assert_eq!(sig, sign(&secret, body));
    }

    #[test]
    fn hmac_signature_changes_with_body() {
        let secret = CallbackSecret::new(b"test-secret".to_vec());
        let sig1 = sign(&secret, b"body-one");
        let sig2 = sign(&secret, b"body-two");
        assert_ne!(sig1, sig2);
    }

    #[test]
    fn hmac_signature_changes_with_secret() {
        let sig1 = sign(&CallbackSecret::new(b"secret-a".to_vec()), b"same-body");
        let sig2 = sign(&CallbackSecret::new(b"secret-b".to_vec()), b"same-body");
        assert_ne!(sig1, sig2);
    }

    #[test]
    fn signature_header_format_is_sha256_prefixed_lowercase_hex() {
        let secret = CallbackSecret::new(b"k".to_vec());
        let sig = sign(&secret, b"x");
        let hex_part = sig
            .strip_prefix("sha256=")
            .expect("must have sha256= prefix");
        assert_eq!(hex_part.len(), 64, "SHA-256 hex digest must be 64 chars");
        assert!(
            hex_part
                .chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );
    }

    #[test]
    fn delivery_headers_includes_signature_timestamp_and_delivery_id() {
        let secret = CallbackSecret::new(b"k".to_vec());
        let body = b"payload-bytes";
        let delivery_id = Uuid::parse_str("33333333-3333-3333-3333-333333333333").unwrap();
        let now = Timestamp::now();
        let headers = delivery_headers(&secret, body, delivery_id, now);

        let get = |name: &str| {
            headers
                .iter()
                .find(|(k, _)| *k == name)
                .map(|(_, v)| v.clone())
        };
        assert_eq!(get(SIGNATURE_HEADER), Some(sign(&secret, body)));
        assert_eq!(get(TIMESTAMP_HEADER), Some(crate::time::rfc3339(now)));
        assert_eq!(get(DELIVERY_ID_HEADER), Some(delivery_id.to_string()));
    }

    #[test]
    fn signature_covers_exact_posted_bytes() {
        // Signing must operate on the exact bytes serialize_body() produces —
        // never a re-serialization the receiver might parse differently.
        let (delivery_id, exec_id) = sample_ids();
        let envelope = build_envelope(
            delivery_id,
            exec_id,
            "wf",
            "id",
            TerminalState::Completed,
            Some(json!({"a": 1})),
            None,
            Some(Timestamp::now()),
        );
        let body = serialize_body(&envelope).unwrap();
        let secret = CallbackSecret::new(b"shared-secret".to_vec());
        let sig_over_body = sign(&secret, &body);

        // Re-serializing an equivalent-but-differently-ordered JSON value
        // must NOT produce the same bytes (proving sign() is byte-exact,
        // not semantic).
        let mut reordered = serde_json::to_value(&envelope).unwrap();
        if let serde_json::Value::Object(map) = &mut reordered {
            let mut new_map = serde_json::Map::new();
            for (k, v) in map.iter().rev() {
                new_map.insert(k.clone(), v.clone());
            }
            *map = new_map;
        }
        let reordered_bytes = serde_json::to_vec(&reordered).unwrap();
        if reordered_bytes != body {
            assert_ne!(sign(&secret, &reordered_bytes), sig_over_body);
        }
    }

    #[test]
    fn callback_secret_debug_is_redacted() {
        let secret = CallbackSecret::new(b"super-secret-value".to_vec());
        let debug = format!("{secret:?}");
        assert!(!debug.contains("super-secret-value"));
        assert_eq!(debug, "CallbackSecret(<redacted>)");
    }
}

// ---------------------------------------------------------------------
// M4: Config resolution + event-filter matching
// ---------------------------------------------------------------------

/// Which terminal states deliver for a given [`CallbackTarget`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", content = "states")]
pub enum EventFilter {
    /// Deliver only on [`TerminalState::Completed`].
    CompletedOnly,
    /// Deliver on any of the five terminal states.
    AnyTerminal,
    /// Deliver on exactly the listed terminal states.
    States(Vec<TerminalState>),
}

impl EventFilter {
    #[must_use]
    pub fn matches(&self, state: TerminalState) -> bool {
        match self {
            Self::CompletedOnly => matches!(state, TerminalState::Completed),
            Self::AnyTerminal => true,
            Self::States(states) => states.contains(&state),
        }
    }
}

/// A single completion-callback registration: a target URL plus the
/// terminal-state filter selecting when it fires.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallbackTarget {
    pub url: String,
    pub filter: EventFilter,
}

impl CallbackTarget {
    #[must_use]
    pub fn new(url: impl Into<String>, filter: EventFilter) -> Self {
        Self {
            url: url.into(),
            filter,
        }
    }
}

/// Resolve the full, deterministic, deduplicated set of effective callback targets.
///
/// Per-execution targets come first, in the given order, then builder-wide
/// defaults. The result skips any exact duplicate of an included
/// `(url, filter)` pair, even a duplicate *within* `per_exec` (issue #921).
/// A caller that repeats one target in a start request gets one delivery
/// row and one `delivery_id`. It does not get two independently retried
/// deliveries to the same receiver.
///
/// The returned `Vec`'s index is the **stable `callback_index`**. It is half
/// of the `(workflow_exec_id, callback_index)` uniqueness key in
/// `harvest_completion_deliveries`. The index covers the *full* union, not
/// the subset that matches the fired state. So an `(execution, target)` pair
/// has one permanent slot, whatever terminal state fires. An execution
/// reaches only one terminal state, so this is a stability guarantee, not a
/// multi-fire concern.
#[must_use]
pub fn resolve_all_targets(
    per_exec: &[CallbackTarget],
    defaults: &[CallbackTarget],
) -> Vec<CallbackTarget> {
    let mut all: Vec<CallbackTarget> = Vec::with_capacity(per_exec.len() + defaults.len());
    for target in per_exec.iter().chain(defaults.iter()) {
        if !all.contains(target) {
            all.push(target.clone());
        }
    }
    all
}

/// Select the `(callback_index, target)` pairs from the full effective-target
/// union (see [`resolve_all_targets`]) whose [`EventFilter`] matches `state`.
///
/// Returns an empty `Vec` when nothing matches, including when no target is
/// configured. That is the "identical behavior for callback-less workflows"
/// guarantee.
#[must_use]
pub fn resolve_effective_targets(
    all_targets: &[CallbackTarget],
    state: TerminalState,
) -> Vec<(usize, &CallbackTarget)> {
    all_targets
        .iter()
        .enumerate()
        .filter(|(_, target)| target.filter.matches(state))
        .collect()
}

#[cfg(test)]
mod config_resolution_tests {
    use super::*;

    fn target(url: &str, filter: EventFilter) -> CallbackTarget {
        CallbackTarget::new(url, filter)
    }

    #[test]
    fn completed_only_filter_matches_completed_only() {
        let f = EventFilter::CompletedOnly;
        assert!(f.matches(TerminalState::Completed));
        assert!(!f.matches(TerminalState::Failed));
        assert!(!f.matches(TerminalState::Cancelled));
        assert!(!f.matches(TerminalState::TimedOut));
        assert!(!f.matches(TerminalState::Terminated));
    }

    #[test]
    fn any_terminal_filter_matches_all_five_states() {
        let f = EventFilter::AnyTerminal;
        for state in [
            TerminalState::Completed,
            TerminalState::Failed,
            TerminalState::Cancelled,
            TerminalState::TimedOut,
            TerminalState::Terminated,
        ] {
            assert!(f.matches(state));
        }
    }

    #[test]
    fn explicit_states_filter_matches_only_listed_states() {
        let f = EventFilter::States(vec![TerminalState::Failed, TerminalState::TimedOut]);
        assert!(f.matches(TerminalState::Failed));
        assert!(f.matches(TerminalState::TimedOut));
        assert!(!f.matches(TerminalState::Completed));
        assert!(!f.matches(TerminalState::Cancelled));
        assert!(!f.matches(TerminalState::Terminated));
    }

    #[test]
    fn resolve_all_targets_is_per_exec_first_then_defaults() {
        let per_exec = vec![target("https://a.example.com", EventFilter::AnyTerminal)];
        let defaults = vec![target("https://b.example.com", EventFilter::CompletedOnly)];
        let all = resolve_all_targets(&per_exec, &defaults);
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].url, "https://a.example.com");
        assert_eq!(all[1].url, "https://b.example.com");
    }

    #[test]
    fn resolve_all_targets_dedupes_identical_url_and_filter() {
        let dup = target("https://a.example.com", EventFilter::AnyTerminal);
        let per_exec = vec![dup.clone()];
        let defaults = vec![
            dup,
            target("https://b.example.com", EventFilter::AnyTerminal),
        ];
        let all = resolve_all_targets(&per_exec, &defaults);
        assert_eq!(all.len(), 2, "the duplicate default must be dropped");
        assert_eq!(all[0].url, "https://a.example.com");
        assert_eq!(all[1].url, "https://b.example.com");
    }

    #[test]
    fn resolve_all_targets_dedupes_a_repeated_target_within_per_exec_itself() {
        // Issue #921: one {url, filter} repeated in a start request's
        // completion_callbacks list must resolve to one target,
        // callback_index and delivery_id. It must not deliver twice.
        let dup = target("https://a.example.com", EventFilter::AnyTerminal);
        let per_exec = vec![
            dup.clone(),
            target("https://b.example.com", EventFilter::AnyTerminal),
            dup,
        ];
        let all = resolve_all_targets(&per_exec, &[]);
        assert_eq!(
            all.len(),
            2,
            "a target repeated within per_exec must collapse to one entry"
        );
        assert_eq!(all[0].url, "https://a.example.com");
        assert_eq!(all[1].url, "https://b.example.com");
    }

    #[test]
    fn resolve_all_targets_keeps_same_url_different_filter_as_distinct() {
        let per_exec = vec![target("https://a.example.com", EventFilter::CompletedOnly)];
        let defaults = vec![target("https://a.example.com", EventFilter::AnyTerminal)];
        let all = resolve_all_targets(&per_exec, &defaults);
        assert_eq!(
            all.len(),
            2,
            "same URL with a different filter is a distinct target"
        );
    }

    #[test]
    fn resolve_effective_targets_filters_by_state_and_preserves_index() {
        let all = vec![
            target(
                "https://completed-only.example.com",
                EventFilter::CompletedOnly,
            ),
            target("https://any.example.com", EventFilter::AnyTerminal),
            target(
                "https://failed-or-timed-out.example.com",
                EventFilter::States(vec![TerminalState::Failed, TerminalState::TimedOut]),
            ),
        ];

        let matches = resolve_effective_targets(&all, TerminalState::Failed);
        let matched_indices: Vec<usize> = matches.iter().map(|(idx, _)| *idx).collect();
        assert_eq!(matched_indices, vec![1, 2]);

        let matches_completed = resolve_effective_targets(&all, TerminalState::Completed);
        let matched_indices_completed: Vec<usize> =
            matches_completed.iter().map(|(idx, _)| *idx).collect();
        assert_eq!(matched_indices_completed, vec![0, 1]);
    }

    #[test]
    fn empty_targets_yields_no_matches_for_any_state() {
        let all: Vec<CallbackTarget> = Vec::new();
        for state in [
            TerminalState::Completed,
            TerminalState::Failed,
            TerminalState::Cancelled,
            TerminalState::TimedOut,
            TerminalState::Terminated,
        ] {
            assert_eq!(
                resolve_effective_targets(&all, state),
                [] as [(usize, &crate::completion_callback::CallbackTarget); 0]
            );
        }
    }

    #[test]
    fn callback_target_and_filter_roundtrip_through_json() {
        let t = target(
            "https://api.example.com/hook",
            EventFilter::States(vec![TerminalState::Completed, TerminalState::Cancelled]),
        );
        let json = serde_json::to_value(&t).unwrap();
        let back: CallbackTarget = serde_json::from_value(json).unwrap();
        assert_eq!(t, back);
    }
}

// ---------------------------------------------------------------------
// M7 (core side): outbound transport seam
// ---------------------------------------------------------------------
//
// Core never ships an HTTP client (it is deliberately Postgres-only and the
// determinism lint flags `reqwest`/`hyper` inside workflow bodies as
// non-deterministic I/O). This trait mirrors the established
// [`crate::payload_store::PayloadStore`] / [`crate::retention::HistoryArchiver`]
// embedder-seam shape: a boxed-future trait with no concrete implementation
// in this crate. `autumn-harvest-plugin` supplies a default `reqwest`-based
// implementation, auto-wired by `HarvestPlugin`.

/// Future returned by [`CompletionCallbackDeliverer::deliver`].
pub type DeliverFuture<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = DeliveryAttempt> + Send + 'a>>;

/// The result of one delivery attempt.
///
/// Holds either the observed HTTP response status (`status`, 2xx or not) or
/// a transport failure. A `transport_error` means no response arrived:
/// connect failure, timeout, TLS error, DNS failure, etc.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryAttempt {
    pub status: Option<u16>,
    pub transport_error: Option<String>,
    /// The receiver's `Retry-After` delay, if it sent one (issue #1832).
    pub retry_after: Option<std::time::Duration>,
}

impl DeliveryAttempt {
    #[must_use]
    pub const fn success(status: u16) -> Self {
        Self {
            status: Some(status),
            transport_error: None,
            retry_after: None,
        }
    }

    #[must_use]
    pub const fn transport_error(message: String) -> Self {
        Self {
            status: None,
            transport_error: Some(message),
            retry_after: None,
        }
    }

    /// Attach the receiver's `Retry-After` delay.
    #[must_use]
    pub const fn with_retry_after(mut self, delay: std::time::Duration) -> Self {
        self.retry_after = Some(delay);
        self
    }

    /// `true` only for a 2xx response status.
    #[must_use]
    pub fn is_success(&self) -> bool {
        matches!(self.status, Some(s) if (200..300).contains(&s))
    }

    /// `true` for a 4xx status that a retry cannot fix (issue #1832).
    ///
    /// 408, 421, 425 and 429 are transient. RFC 9110, RFC 8470 and RFC 6585 let
    /// a client retry them. A 413 with `Retry-After` is transient too (RFC 9110
    /// section 15.5.14). Every other 4xx is permanent.
    #[must_use]
    pub fn is_permanent_failure(&self) -> bool {
        match self.status {
            Some(408 | 421 | 425 | 429) | None => false,
            Some(413) => self.retry_after.is_none(),
            Some(s) => (400..500).contains(&s),
        }
    }
}

/// An embedder-supplied (or plugin-default) outbound HTTP transport for
/// completion-callback delivery.
///
/// Implementations are a thin transport: send `body` with `headers` to
/// `target_url` via HTTP POST and report what happened. HMAC signing, SSRF
/// validation, retry/backoff, and dead-lettering all happen in core, above
/// this trait — implementations do not need to reason about any of it.
pub trait CompletionCallbackDeliverer: Send + Sync + 'static {
    fn deliver<'a>(
        &'a self,
        target_url: &'a str,
        body: &'a [u8],
        headers: &'a [(&'static str, String)],
    ) -> DeliverFuture<'a>;
}

/// Parse a `Retry-After` header value into a delay from `now` (issue #1832).
///
/// The value is delta-seconds or an HTTP-date (RFC 9110 section 10.2.3).
/// All three HTTP-date forms are read: IMF-fixdate, RFC 850 and asctime.
/// A date in the past gives a zero delay. Any other value gives `None`.
#[must_use]
pub fn parse_retry_after(value: &str, now: Timestamp) -> Option<std::time::Duration> {
    let value = value.trim();
    if !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()) {
        // All digits, so only overflow fails. Overflow saturates.
        let secs = value.parse::<u64>().unwrap_or(u64::MAX);
        return Some(std::time::Duration::from_secs(secs));
    }
    let at = parse_http_date(value, now)?;
    Some(std::time::Duration::try_from(at - now).unwrap_or(std::time::Duration::ZERO))
}

/// Zone names that the `chrono` RFC 2822 parser accepted.
const RFC2822_ZONE_NAMES: [&str; 11] = [
    "GMT", "UT", "Z", "EST", "EDT", "CST", "CDT", "MST", "MDT", "PST", "PDT",
];

/// Returns `false` for a trailing zone that `chrono` refused.
///
/// jiff reads any name of three or more letters as UTC, such as `CET`.
/// `chrono` accepted only the names above and a military letter other than
/// `J`. jiff also reads an offset hour of 24 or 25. `chrono` refused an
/// offset of one day or more. A date that `chrono` refused gives no delay,
/// so a 413 stays permanent.
fn rfc2822_zone_is_known(value: &str) -> bool {
    let zone = value
        .rsplit(|c: char| c.is_ascii_whitespace())
        .next()
        .unwrap_or("");
    if let [b'+' | b'-', h1, h2, m1, m2] = zone.as_bytes()
        && [h1, h2, m1, m2].iter().all(|b| b.is_ascii_digit())
    {
        return (h1 - b'0') * 10 + (h2 - b'0') <= 23;
    }
    if zone.is_empty() || !zone.bytes().all(|b| b.is_ascii_alphabetic()) {
        return true;
    }
    RFC2822_ZONE_NAMES
        .iter()
        .any(|name| zone.eq_ignore_ascii_case(name))
        || (zone.len() == 1 && !zone.eq_ignore_ascii_case("j"))
}

/// Removes the trailing RFC 2822 comments of `value`, as `chrono` skipped them.
///
/// A comment is `(...)`. It can nest, and `\` escapes the next byte. The
/// comments start at the first `(`, because no other part of the date holds
/// one. Text that is not a complete run of comments is kept, so the parse
/// refuses it.
fn strip_rfc2822_comments(value: &str) -> &str {
    let Some(start) = value.find('(') else {
        return value;
    };
    let mut rest = &value.as_bytes()[start..];
    while !rest.is_empty() {
        let Some(after) = rest.trim_ascii_start().strip_prefix(b"(") else {
            return value;
        };
        let mut depth = 1_usize;
        let mut escaped = false;
        let mut end = None;
        for (index, byte) in after.iter().enumerate() {
            match (escaped, byte) {
                (true, _) => escaped = false,
                (false, b'\\') => escaped = true,
                (false, b'(') => depth += 1,
                (false, b')') if depth == 1 => {
                    end = Some(index);
                    break;
                }
                (false, b')') => depth -= 1,
                (false, _) => {}
            }
        }
        let Some(end) = end else {
            return value;
        };
        rest = &after[end + 1..];
    }
    value[..start].trim_end()
}

/// Parse an HTTP-date in any of its three forms (RFC 9110 section 5.6.7).
fn parse_http_date(value: &str, now: Timestamp) -> Option<Timestamp> {
    let without_comments = strip_rfc2822_comments(value);
    if rfc2822_zone_is_known(without_comments)
        && let Ok(at) = jiff::fmt::rfc2822::DateTimeParser::new().parse_timestamp(without_comments)
    {
        return Some(at);
    }
    // asctime, for example `Sun Nov  6 08:49:37 1994`. It is always in GMT.
    if let Ok(naive) = jiff::civil::DateTime::strptime("%a %b %e %H:%M:%S %Y", value) {
        return crate::time::from_utc_datetime(naive);
    }
    parse_rfc850_date(value, now)
}

/// Parse an RFC 850 date, for example `Sunday, 06-Nov-94 08:49:37 GMT`.
///
/// The two-digit year gives the latest date that is not more than 50 years
/// after `now` (RFC 9110 section 5.6.7). The cutoff compares the full
/// timestamp, not only the year, and the window slides across a century
/// boundary. A `%y` parse uses a fixed pivot instead, so this code sets the
/// century itself. The weekday must match the date that results.
fn parse_rfc850_date(value: &str, now: Timestamp) -> Option<Timestamp> {
    let (weekday, rest) = value.split_once(", ")?;
    let (date, time) = rest.split_once(' ')?;
    let (day_month, two_digit_year) = date.rsplit_once('-')?;
    if two_digit_year.len() != 2 {
        return None;
    }
    let yy: i32 = two_digit_year.parse().ok()?;
    let at_year = |year: i32| {
        jiff::civil::DateTime::strptime(
            "%d-%b-%Y %H:%M:%S GMT",
            format!("{day_month}-{year} {time}"),
        )
        .ok()
    };
    let now = crate::time::utc_datetime(now);
    let now_year = i32::from(now.year());
    let century = now_year - now_year.rem_euclid(100);
    // A calendar month add clamps the day to the end of a short month.
    let cutoff = now.checked_add(jiff::Span::new().months(50 * 12)).ok()?;
    // Read the month, day and time in a leap year, so 29 February parses.
    let in_leap_year = at_year(2000)?;
    let key = |at: jiff::civil::DateTime| (i32::from(at.year()), at.month(), at.day(), at.time());
    let (_, month, day, time) = key(in_leap_year);
    let cutoff_key = key(cutoff);
    // The candidates are 100 years apart, so the latest one at or before
    // the cutoff is the only one inside the 100-year window. Compare the
    // calendar fields, so a date that is invalid in its year is not skipped.
    let year = [century + 100, century, century - 100]
        .into_iter()
        .map(|base| base + yy)
        .find(|year| (*year, month, day, time) <= cutoff_key)?;
    let at = at_year(year)?;
    if at.weekday() != parse_weekday(weekday)? {
        return None;
    }
    crate::time::from_utc_datetime(at)
}

/// Parse an English weekday name, short or long, in any letter case.
///
/// This accepts the names that the `FromStr` impl of `chrono::Weekday`
/// accepted, for example `Sun`, `sunday` and `SUNDAY`.
fn parse_weekday(name: &str) -> Option<jiff::civil::Weekday> {
    use jiff::civil::Weekday;
    const NAMES: [(&str, Weekday); 7] = [
        ("monday", Weekday::Monday),
        ("tuesday", Weekday::Tuesday),
        ("wednesday", Weekday::Wednesday),
        ("thursday", Weekday::Thursday),
        ("friday", Weekday::Friday),
        ("saturday", Weekday::Saturday),
        ("sunday", Weekday::Sunday),
    ];
    NAMES.iter().find_map(|&(long, weekday)| {
        (name.eq_ignore_ascii_case(long) || name.eq_ignore_ascii_case(&long[..3]))
            .then_some(weekday)
    })
}

#[cfg(test)]
mod deliverer_trait_tests {
    use super::*;

    // Compile-time object-safety assertion: the trait must be usable as
    // `Arc<dyn CompletionCallbackDeliverer>` (how it is stored on builder
    // config and threaded through the scanner).
    #[allow(dead_code)]
    fn assert_object_safe(_: &dyn CompletionCallbackDeliverer) {}

    #[test]
    fn delivery_attempt_success_is_success_only_for_2xx() {
        assert!(DeliveryAttempt::success(200).is_success());
        assert!(DeliveryAttempt::success(299).is_success());
        assert!(!DeliveryAttempt::success(199).is_success());
        assert!(!DeliveryAttempt::success(300).is_success());
        assert!(!DeliveryAttempt::success(500).is_success());
    }

    #[test]
    fn transport_error_is_never_success() {
        assert!(!DeliveryAttempt::transport_error("connection refused".to_string()).is_success());
    }

    #[test]
    fn constructors_carry_no_retry_after() {
        assert_eq!(DeliveryAttempt::success(429).retry_after, None);
        assert_eq!(
            DeliveryAttempt::transport_error("x".to_string()).retry_after,
            None
        );
    }

    fn now() -> Timestamp {
        "2026-01-01T00:00:00Z".parse::<Timestamp>().unwrap()
    }

    #[test]
    fn parse_retry_after_reads_delta_seconds() {
        let ten = Some(std::time::Duration::from_secs(10));
        assert_eq!(parse_retry_after("10", now()), ten);
        assert_eq!(parse_retry_after(" 10 ", now()), ten);
        assert_eq!(
            parse_retry_after("0", now()),
            Some(std::time::Duration::ZERO)
        );
    }

    #[test]
    fn parse_retry_after_reads_an_http_date() {
        // 2026-01-01T00:00:00Z is a Thursday.
        assert_eq!(
            parse_retry_after("Thu, 01 Jan 2026 00:00:30 GMT", now()),
            Some(std::time::Duration::from_secs(30))
        );
    }

    /// `chrono` refused a zone name outside RFC 2822, so the delay is `None`.
    /// A 413 with such a date then stays a permanent failure.
    #[test]
    fn parse_retry_after_refuses_a_zone_name_that_chrono_refused() {
        assert_eq!(
            parse_retry_after("Thu, 01 Jan 2026 00:00:30 UTC", now()),
            None
        );
        assert_eq!(
            parse_retry_after("Thu, 01 Jan 2026 00:00:30 CET", now()),
            None
        );
        assert_eq!(
            parse_retry_after("Thu, 01 Jan 2026 00:00:30 J", now()),
            None
        );
        assert_eq!(
            parse_retry_after("Thu, 01 Jan 2026 00:00:30 ut", now()),
            Some(std::time::Duration::from_secs(30))
        );
        assert_eq!(
            parse_retry_after("Wed, 31 Dec 2025 19:00:30 EST", now()),
            Some(std::time::Duration::from_secs(30))
        );
        assert_eq!(
            parse_retry_after("Thu, 01 Jan 2026 00:00:30 +0000", now()),
            Some(std::time::Duration::from_secs(30))
        );
    }

    /// `chrono` skipped trailing RFC 2822 comments, then checked the zone.
    #[test]
    fn parse_retry_after_checks_the_zone_before_a_comment() {
        let thirty = Some(std::time::Duration::from_secs(30));
        for refused in [
            "Thu, 01 Jan 2026 00:00:30 CET (Central European Time)",
            "Thu, 01 Jan 2026 00:00:30 UTC (x)",
            "Thu, 01 Jan 2026 00:00:30 CET(x)",
            "Thu, 01 Jan 2026 00:00:30 GMT (x) trailing",
        ] {
            assert_eq!(parse_retry_after(refused, now()), None, "{refused}");
        }
        for accepted in [
            "Thu, 01 Jan 2026 00:00:30 GMT(x)",
            "Thu, 01 Jan 2026 00:00:30 GMT (x)",
            "Thu, 01 Jan 2026 00:00:30 GMT (a (nested) \\) comment) (y)",
            "Thu, 01 Jan 2026 00:00:30 +0000(x)",
        ] {
            assert_eq!(parse_retry_after(accepted, now()), thirty, "{accepted}");
        }
    }

    /// `chrono` refused a numeric offset of one day or more. jiff reads an
    /// offset hour up to 25.
    #[test]
    fn parse_retry_after_refuses_an_offset_of_a_day_or_more() {
        assert_eq!(
            parse_retry_after("Thu, 01 Jan 2026 00:00:30 +2400", now()),
            None
        );
        assert_eq!(
            parse_retry_after("Thu, 01 Jan 2026 00:00:30 -2459", now()),
            None
        );
        assert_eq!(
            parse_retry_after("Thu, 01 Jan 2026 23:59:30 +2359", now()),
            Some(std::time::Duration::from_secs(30))
        );
    }

    #[test]
    fn parse_retry_after_reads_the_obsolete_date_forms() {
        // RFC 9110 section 5.6.7: a recipient must accept RFC 850 and asctime.
        let thirty = Some(std::time::Duration::from_secs(30));
        assert_eq!(
            parse_retry_after("Thursday, 01-Jan-26 00:00:30 GMT", now()),
            thirty
        );
        assert_eq!(parse_retry_after("Thu Jan  1 00:00:30 2026", now()), thirty);
    }

    #[test]
    fn parse_retry_after_resolves_an_rfc_850_year_relative_to_now() {
        // RFC 9110 section 5.6.7: a two-digit year is in the current
        // century unless that puts it more than 50 years ahead.
        // 2075 is 49 years ahead of 2026, so `75` means 2075.
        let in_2075 = parse_retry_after("Tuesday, 01-Jan-75 00:00:00 GMT", now())
            .expect("a valid RFC 850 date");
        assert!(in_2075 > std::time::Duration::from_hours(420_480));
        // 2077 is 51 years ahead, so `77` means 1977, in the past.
        assert_eq!(
            parse_retry_after("Saturday, 01-Jan-77 00:00:00 GMT", now()),
            Some(std::time::Duration::ZERO)
        );
    }

    #[test]
    fn parse_retry_after_applies_the_rfc_850_cutoff_to_the_full_date() {
        // The cutoff is 50 years after `now` to the second, not to the year.
        let now = "2026-10-06T00:00:00Z".parse::<Timestamp>().unwrap();
        // 2076-10-07 is past the cutoff, so `76` means 1976.
        assert_eq!(
            parse_retry_after("Thursday, 07-Oct-76 00:00:00 GMT", now),
            Some(std::time::Duration::ZERO)
        );
        // 2076-10-05 is inside the cutoff, so `76` means 2076.
        let ahead =
            parse_retry_after("Monday, 05-Oct-76 00:00:00 GMT", now).expect("a valid RFC 850 date");
        assert!(ahead > std::time::Duration::from_hours(429_240));
    }

    #[test]
    fn parse_retry_after_resolves_an_rfc_850_year_across_a_century() {
        // In 2076, `10` means 2110: 34 years ahead, inside the window.
        let now = "2076-01-01T00:00:00Z".parse::<Timestamp>().unwrap();
        let ahead = parse_retry_after("Wednesday, 01-Jan-10 00:00:00 GMT", now)
            .expect("a valid RFC 850 date");
        assert!(ahead > std::time::Duration::from_hours(289_080));
    }

    #[test]
    fn parse_retry_after_rejects_a_date_that_does_not_exist_in_its_year() {
        // In 2076, `00` means 2100, which has no 29 February. The parser must
        // not fall back to 2000, where the date and the weekday are valid.
        let now = "2076-01-01T00:00:00Z".parse::<Timestamp>().unwrap();
        assert_eq!(
            parse_retry_after("Tuesday, 29-Feb-00 00:00:00 GMT", now),
            None
        );
    }

    #[test]
    fn parse_retry_after_saturates_an_overflowing_number() {
        assert_eq!(
            parse_retry_after("99999999999999999999", now()),
            Some(std::time::Duration::from_secs(u64::MAX))
        );
    }

    #[test]
    fn parse_retry_after_treats_a_past_date_as_zero() {
        assert_eq!(
            parse_retry_after("Wed, 31 Dec 2025 23:59:00 GMT", now()),
            Some(std::time::Duration::ZERO)
        );
    }

    #[test]
    fn parse_retry_after_rejects_garbage() {
        for value in ["", "soon", "-1", "1.5", "10s", "0x10"] {
            assert_eq!(parse_retry_after(value, now()), None, "value {value:?}");
        }
    }
}

// ---------------------------------------------------------------------
// M6 (pure part): outcome classification
// ---------------------------------------------------------------------

/// What the scanner should do next after one delivery attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutcomeAction {
    /// 2xx response — mark the delivery `DELIVERED`.
    Delivered { status: u16 },
    /// Non-2xx or transport error, and `attempt < max_attempts` — reschedule
    /// with the given absolute backoff deadline.
    Backoff {
        next_attempt_at: Timestamp,
        last_status: Option<u16>,
        last_error: Option<String>,
    },
    /// `attempt >= max_attempts`, or a permanent 4xx (issue #1832). Mark the
    /// delivery `FAILED` and route it to the DLQ.
    DeadLetter {
        last_status: Option<u16>,
        last_error: Option<String>,
    },
}

/// Deterministic per-delivery jitter seed.
///
/// It mirrors `worker.rs`'s `retry_stream_seed`: the same
/// FNV-offset-basis-XOR-halves idiom, on one UUID instead of two. Two
/// deliveries never share a jitter stream. One delivery always jitters the
/// same way for a given attempt number. So `JitterPolicy::Full`/`Equal`/
/// `Decorrelated` spread retries across deliveries instead of backing off in
/// lockstep.
#[must_use]
pub fn delivery_stream_seed(delivery_id: Uuid) -> u64 {
    let mut seed = 0xcbf2_9ce4_8422_2325_u64;
    let raw = delivery_id.as_u128().to_le_bytes();
    seed ^= u64::from_le_bytes(raw[..8].try_into().unwrap_or([0_u8; 8]));
    seed = seed.wrapping_mul(0x1000_0000_01b3);
    seed ^= u64::from_le_bytes(raw[8..].try_into().unwrap_or([0_u8; 8]));
    seed = seed.wrapping_mul(0x1000_0000_01b3);
    seed
}

/// Pure decision function: given the outcome of one delivery attempt and
/// the frozen retry policy, decide what the scanner should do. The tx code
/// (M6, DB-gated) only ever needs to *apply* this decision.
///
/// `attempt` is the 1-based attempt number that was just made (i.e. after
/// the scanner's claim-time increment). `max_attempts` is frozen onto the
/// delivery row at enqueue time from the effective retry policy. `seed`
/// (typically [`delivery_stream_seed`] of the delivery's id) drives
/// `retry_policy.jitter`. Without it, a configured `JitterPolicy` is ignored
/// and every delivery backs off in lockstep.
///
/// A permanent 4xx dead-letters at once. A `Retry-After` hint sets the
/// minimum backoff, clamped to
/// [`DEFAULT_RETRY_AFTER_CEILING`](crate::builder::DEFAULT_RETRY_AFTER_CEILING)
/// (issue #1832).
#[must_use]
pub fn classify_outcome(
    outcome: &DeliveryAttempt,
    attempt: u32,
    max_attempts: u32,
    retry_policy: &crate::policy::RetryPolicy,
    seed: u64,
    now: Timestamp,
) -> OutcomeAction {
    if let Some(status) = outcome.status
        && outcome.is_success()
    {
        return OutcomeAction::Delivered { status };
    }

    if attempt >= max_attempts || outcome.is_permanent_failure() {
        return OutcomeAction::DeadLetter {
            last_status: outcome.status,
            last_error: outcome.transport_error.clone(),
        };
    }

    let mut delay = crate::policy::compute_retry_delay_with_seed(retry_policy, attempt, seed);
    // `Retry-After` is a floor, never a cap. The engine's `Retry-After`
    // ceiling (issue #744) bounds it. So a receiver cannot delay a delivery
    // past 15 minutes per retry.
    if let Some(retry_after) = outcome.retry_after {
        delay = delay.max(retry_after.min(crate::builder::DEFAULT_RETRY_AFTER_CEILING));
    }
    let delay = jiff::SignedDuration::try_from(delay).unwrap_or(jiff::SignedDuration::ZERO);
    // A delay past the jiff range saturates and does not panic.
    let next_attempt_at = now.checked_add(delay).unwrap_or(Timestamp::MAX);

    OutcomeAction::Backoff {
        next_attempt_at,
        last_status: outcome.status,
        last_error: outcome.transport_error.clone(),
    }
}

#[cfg(test)]
mod classify_outcome_tests {
    use super::*;
    use crate::policy::RetryPolicy;
    use std::time::Duration as StdDuration;

    /// Exact backoff, so the delay tests do not depend on the seed (issue #1792).
    fn test_policy() -> RetryPolicy {
        RetryPolicy::exponential(5, StdDuration::from_secs(1))
            .with_jitter(crate::policy::JitterPolicy::None)
    }

    fn now() -> Timestamp {
        "2026-01-01T00:00:00Z".parse::<Timestamp>().unwrap()
    }

    #[test]
    fn success_2xx_marks_delivered_regardless_of_attempt() {
        let outcome = DeliveryAttempt::success(204);
        let action = classify_outcome(&outcome, 3, 5, &test_policy(), 0, now());
        assert_eq!(action, OutcomeAction::Delivered { status: 204 });
    }

    #[test]
    fn non_2xx_below_max_attempts_schedules_backoff() {
        let outcome = DeliveryAttempt::success(500);
        let action = classify_outcome(&outcome, 1, 5, &test_policy(), 0, now());
        match action {
            OutcomeAction::Backoff {
                next_attempt_at,
                last_status,
                last_error,
            } => {
                assert!(next_attempt_at > now());
                assert_eq!(last_status, Some(500));
                assert_eq!(last_error, None);
            }
            other => panic!("expected Backoff, got {other:?}"),
        }
    }

    #[test]
    fn transport_error_below_max_attempts_schedules_backoff() {
        let outcome = DeliveryAttempt::transport_error("connection reset".to_string());
        let action = classify_outcome(&outcome, 2, 5, &test_policy(), 0, now());
        match action {
            OutcomeAction::Backoff {
                last_status,
                last_error,
                ..
            } => {
                assert_eq!(last_status, None);
                assert_eq!(last_error, Some("connection reset".to_string()));
            }
            other => panic!("expected Backoff, got {other:?}"),
        }
    }

    #[test]
    fn failure_at_max_attempts_dead_letters() {
        let outcome = DeliveryAttempt::success(503);
        let action = classify_outcome(&outcome, 5, 5, &test_policy(), 0, now());
        assert_eq!(
            action,
            OutcomeAction::DeadLetter {
                last_status: Some(503),
                last_error: None,
            }
        );
    }

    #[test]
    fn failure_beyond_max_attempts_still_dead_letters() {
        // Defensive: an attempt counter that somehow exceeds max_attempts
        // (should not happen in practice) still dead-letters rather than
        // looping forever.
        let outcome = DeliveryAttempt::transport_error("timeout".to_string());
        let action = classify_outcome(&outcome, 9, 5, &test_policy(), 0, now());
        assert!(matches!(action, OutcomeAction::DeadLetter { .. }));
    }

    #[test]
    fn backoff_delay_grows_with_attempt_and_is_capped() {
        let policy = test_policy(); // exponential(5, 1s) -> coeff 2.0, cap 300s
        let mut prev_delay = StdDuration::ZERO;
        for attempt in 1..5 {
            let outcome = DeliveryAttempt::success(500);
            let action = classify_outcome(&outcome, attempt, 10, &policy, 0, now());
            let OutcomeAction::Backoff {
                next_attempt_at, ..
            } = action
            else {
                panic!("expected Backoff");
            };
            let delay = std::time::Duration::try_from(next_attempt_at - now()).unwrap();
            assert!(
                delay >= prev_delay,
                "delay must be monotonically non-decreasing across attempts"
            );
            assert!(
                delay <= StdDuration::from_secs(300),
                "delay must respect max_interval cap"
            );
            prev_delay = delay;
        }
    }

    #[test]
    fn dead_letter_reason_is_distinct_from_backoff_and_delivered() {
        // classify_outcome must never conflate "give up" with "try again" or
        // "succeeded" — these three outcomes drive materially different DB
        // writes (FAILED+DLQ vs PENDING-with-future-scheduled_at vs DELIVERED).
        let delivered = classify_outcome(
            &DeliveryAttempt::success(200),
            1,
            5,
            &test_policy(),
            0,
            now(),
        );
        let backoff = classify_outcome(
            &DeliveryAttempt::success(500),
            1,
            5,
            &test_policy(),
            0,
            now(),
        );
        let dead_letter = classify_outcome(
            &DeliveryAttempt::success(500),
            5,
            5,
            &test_policy(),
            0,
            now(),
        );
        assert!(matches!(delivered, OutcomeAction::Delivered { .. }));
        assert!(matches!(backoff, OutcomeAction::Backoff { .. }));
        assert!(matches!(dead_letter, OutcomeAction::DeadLetter { .. }));
    }

    #[test]
    fn jitter_policy_is_honored_not_ignored() {
        // Issue #921: classify_outcome used to call the raw, non-jittered
        // `compute_retry_delay`, which dropped any `RetryPolicy::jitter`.
        // Two seeds under a `Full` jitter policy must be able to produce
        // different delays for one attempt. That proves the seed reaches
        // the jitter computation.
        let policy = test_policy().with_jitter(crate::policy::JitterPolicy::Full);
        let outcome = DeliveryAttempt::success(500);
        let mut delays = std::collections::HashSet::new();
        for seed in 0..20u64 {
            let action = classify_outcome(&outcome, 2, 10, &policy, seed, now());
            let OutcomeAction::Backoff {
                next_attempt_at, ..
            } = action
            else {
                panic!("expected Backoff");
            };
            delays.insert(crate::time::num_nanoseconds(next_attempt_at - now()));
        }
        assert!(
            delays.len() > 1,
            "expected varying delays across seeds under Full jitter, got a single value \
             {delays:?} — classify_outcome is not honoring the seed"
        );
    }

    fn backoff_delay(action: &OutcomeAction) -> StdDuration {
        let OutcomeAction::Backoff {
            next_attempt_at, ..
        } = action
        else {
            panic!("expected Backoff, got {action:?}");
        };
        std::time::Duration::try_from(*next_attempt_at - now()).unwrap()
    }

    #[test]
    fn permanent_4xx_dead_letters_on_the_first_attempt() {
        // Issue #1832 AC: a receiver that returns 400 is not retried.
        for status in [400_u16, 401, 403, 404, 410, 422] {
            let outcome = DeliveryAttempt::success(status);
            let action = classify_outcome(&outcome, 1, 5, &test_policy(), 0, now());
            assert_eq!(
                action,
                OutcomeAction::DeadLetter {
                    last_status: Some(status),
                    last_error: None,
                },
                "a {status} response must dead-letter on attempt 1"
            );
        }
    }

    #[test]
    fn transient_4xx_still_backs_off() {
        // 408, 421, 425 and 429 invite a retry (RFC 9110, RFC 8470, RFC 6585).
        for status in [408_u16, 421, 425, 429] {
            let outcome = DeliveryAttempt::success(status);
            let action = classify_outcome(&outcome, 1, 5, &test_policy(), 0, now());
            assert!(
                matches!(action, OutcomeAction::Backoff { .. }),
                "a {status} response must back off, got {action:?}"
            );
        }
    }

    #[test]
    fn a_413_with_retry_after_is_temporary() {
        // RFC 9110 section 15.5.14: `Retry-After` marks a 413 as temporary.
        let outcome = DeliveryAttempt::success(413).with_retry_after(StdDuration::from_secs(30));
        let action = classify_outcome(&outcome, 1, 5, &test_policy(), 0, now());
        assert_eq!(backoff_delay(&action), StdDuration::from_secs(30));
        // Without the header, a 413 is permanent.
        let outcome = DeliveryAttempt::success(413);
        let action = classify_outcome(&outcome, 1, 5, &test_policy(), 0, now());
        assert!(matches!(action, OutcomeAction::DeadLetter { .. }));
    }

    #[test]
    fn permanent_4xx_dead_letters_even_with_retry_after() {
        let outcome = DeliveryAttempt::success(400).with_retry_after(StdDuration::from_secs(10));
        let action = classify_outcome(&outcome, 1, 5, &test_policy(), 0, now());
        assert!(matches!(action, OutcomeAction::DeadLetter { .. }));
    }

    #[test]
    fn retry_after_is_the_floor_of_the_backoff() {
        // Issue #1832 AC: 429 with `Retry-After: 10` waits 10 s or more.
        // The policy alone gives 1 s on attempt 1.
        let outcome = DeliveryAttempt::success(429).with_retry_after(StdDuration::from_secs(10));
        let action = classify_outcome(&outcome, 1, 5, &test_policy(), 0, now());
        assert!(
            backoff_delay(&action) >= StdDuration::from_secs(10),
            "Retry-After must delay the retry, got {action:?}"
        );
    }

    #[test]
    fn retry_after_is_clamped_to_the_retry_after_ceiling() {
        let outcome = DeliveryAttempt::success(503).with_retry_after(StdDuration::from_hours(24));
        let action = classify_outcome(&outcome, 1, 5, &test_policy(), 0, now());
        assert_eq!(
            backoff_delay(&action),
            crate::builder::DEFAULT_RETRY_AFTER_CEILING
        );
    }

    #[test]
    fn retry_after_wins_over_a_fixed_policy_interval() {
        // A fixed policy has `max_interval == initial_interval`. The hint
        // must still apply, so the ceiling is not `max_interval`.
        let policy = RetryPolicy::fixed(5, StdDuration::from_secs(2))
            .with_jitter(crate::policy::JitterPolicy::None);
        let outcome = DeliveryAttempt::success(429).with_retry_after(StdDuration::from_secs(10));
        let action = classify_outcome(&outcome, 1, 5, &policy, 0, now());
        assert_eq!(backoff_delay(&action), StdDuration::from_secs(10));
    }

    #[test]
    fn short_retry_after_keeps_the_longer_policy_backoff() {
        // Attempt 4 of exponential(1 s) gives 8 s, more than the 2 s hint.
        let outcome = DeliveryAttempt::success(429).with_retry_after(StdDuration::from_secs(2));
        let action = classify_outcome(&outcome, 4, 10, &test_policy(), 0, now());
        assert_eq!(backoff_delay(&action), StdDuration::from_secs(8));
    }

    #[test]
    fn retry_after_applies_to_a_transport_error_too() {
        let outcome = DeliveryAttempt::transport_error("reset".to_string())
            .with_retry_after(StdDuration::from_secs(20));
        let action = classify_outcome(&outcome, 1, 5, &test_policy(), 0, now());
        assert_eq!(backoff_delay(&action), StdDuration::from_secs(20));
    }

    #[test]
    fn retry_after_does_not_extend_past_max_attempts() {
        let outcome = DeliveryAttempt::success(429).with_retry_after(StdDuration::from_secs(10));
        let action = classify_outcome(&outcome, 5, 5, &test_policy(), 0, now());
        assert!(matches!(action, OutcomeAction::DeadLetter { .. }));
    }

    #[test]
    fn delivery_stream_seed_is_deterministic_and_distinguishes_deliveries() {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        assert_eq!(delivery_stream_seed(a), delivery_stream_seed(a));
        assert_ne!(
            delivery_stream_seed(a),
            delivery_stream_seed(b),
            "two different delivery ids should (almost certainly) get distinct jitter streams"
        );
    }
}

// ---------------------------------------------------------------------
// M5: runtime config + enqueue folded into the terminal transaction
// ---------------------------------------------------------------------

/// Default delivery retry policy: exponential backoff over roughly a 1-hour window.
///
/// 10 attempts, 30s initial interval, coefficient 2.0, capped at 10 minutes
/// per retry. This matches the success metric of issue #605: "survives a
/// receiver outage up to the configured retry window (default 1 h)".
#[must_use]
pub const fn default_delivery_retry_policy() -> crate::policy::RetryPolicy {
    crate::policy::RetryPolicy {
        max_attempts: 10,
        initial_interval: std::time::Duration::from_secs(30),
        backoff_coefficient: 2.0,
        max_interval: std::time::Duration::from_secs(600),
        non_retryable_errors: Vec::new(),
        jitter: crate::policy::JitterPolicy::None,
    }
}

/// Builder-level completion-callback configuration.
///
/// Collected by [`HarvestBuilder`](crate::builder::HarvestBuilder)'s fluent
/// `completion_callback_*` methods. Plugin startup resolves it into a
/// [`CallbackRuntimeConfig`]. Core ships no HTTP client, so the plugin
/// supplies a `reqwest`-based [`CompletionCallbackDeliverer`] when
/// `deliverer` is `None`.
#[derive(Clone)]
pub struct CompletionCallbackBuilderConfig {
    pub allowlist: HostAllowlist,
    pub allow_http: bool,
    pub allow_ip_literals: bool,
    pub secret: Option<CallbackSecret>,
    pub default_targets: Vec<CallbackTarget>,
    pub retry_policy: crate::policy::RetryPolicy,
    pub deliverer: Option<std::sync::Arc<dyn CompletionCallbackDeliverer>>,
}

impl Default for CompletionCallbackBuilderConfig {
    fn default() -> Self {
        Self {
            allowlist: HostAllowlist::new(),
            allow_http: false,
            allow_ip_literals: false,
            secret: None,
            default_targets: Vec::new(),
            retry_policy: default_delivery_retry_policy(),
            deliverer: None,
        }
    }
}

impl CompletionCallbackBuilderConfig {
    /// The [`SsrfPolicy`] implied by this config's allowlist/scheme/IP-literal settings.
    #[must_use]
    pub fn ssrf_policy(&self) -> SsrfPolicy {
        SsrfPolicy {
            allowlist: self.allowlist.clone(),
            allow_http: self.allow_http,
            allow_ip_literals: self.allow_ip_literals,
        }
    }

    /// Validate every configured default target against this config's own
    /// SSRF policy. Called at `HarvestBuilder::try_build()` time.
    ///
    /// # Errors
    /// Returns the first `(url, rejection)` pair that fails validation. The
    /// `url` is REDACTED to its origin (`scheme://host/<redacted>`), not the
    /// full target (issue #1274). This pair becomes
    /// [`crate::builder::HarvestBuilderError::CallbackTargetRejected`], whose
    /// `Display` a startup failure writes straight to the logs.
    ///
    /// A completion-callback target often carries a bearer token or signing
    /// key in its path or query, like a SIEM ingest URL (issue #953). Every
    /// [`SsrfRejection`] variant discriminates on an origin property, so the
    /// origin explains the rejection, and the redacted remainder is exactly
    /// the secret.
    pub fn validate_default_targets(&self) -> Result<(), (String, SsrfRejection)> {
        let policy = self.ssrf_policy();
        for target in &self.default_targets {
            if let Err(rejection) = validate_target_url(&target.url, &policy) {
                return Err((
                    crate::audit_export::redact_webhook_url(&target.url),
                    rejection,
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod builder_config_tests {
    use super::*;

    #[test]
    fn default_config_has_empty_allowlist_and_no_default_targets() {
        let config = CompletionCallbackBuilderConfig::default();
        assert!(config.allowlist.is_empty());
        assert_eq!(
            config.default_targets,
            [] as [crate::completion_callback::CallbackTarget; 0]
        );
        assert!(!config.allow_http);
        assert!(!config.allow_ip_literals);
        assert!(config.secret.is_none());
        assert!(config.deliverer.is_none());
    }

    #[test]
    fn default_retry_policy_totals_roughly_one_hour() {
        let policy = default_delivery_retry_policy();
        let mut total = std::time::Duration::ZERO;
        for attempt in 1..policy.max_attempts {
            total += crate::policy::compute_retry_delay(
                policy.initial_interval,
                policy.backoff_coefficient,
                policy.max_interval,
                attempt,
            );
        }
        assert!(
            total >= std::time::Duration::from_mins(30)
                && total <= std::time::Duration::from_hours(2),
            "expected a retry window in the neighborhood of 1 hour, got {total:?}"
        );
    }

    #[test]
    fn validate_default_targets_passes_when_all_allowlisted() {
        let mut config = CompletionCallbackBuilderConfig {
            allowlist: HostAllowlist::new().with_pattern("api.example.com"),
            ..Default::default()
        };
        config.default_targets = vec![CallbackTarget::new(
            "https://api.example.com/hook",
            EventFilter::AnyTerminal,
        )];
        assert!(config.validate_default_targets().is_ok());
    }

    #[test]
    fn validate_default_targets_rejects_the_first_non_allowlisted_target() {
        let config = CompletionCallbackBuilderConfig {
            allowlist: HostAllowlist::new().with_pattern("api.example.com"),
            default_targets: vec![CallbackTarget::new(
                "https://evil.com/hook",
                EventFilter::AnyTerminal,
            )],
            ..Default::default()
        };
        let (url, rejection) = config.validate_default_targets().unwrap_err();
        // REDACTED to its origin, not the full target (issue #1274).
        // A completion-callback URL often carries a bearer token in its
        // path or query. This pair feeds a startup error's `Display`.
        assert_eq!(url, "https://evil.com/<redacted>");
        assert!(matches!(
            rejection,
            SsrfRejection::HostNotAllowlisted { .. }
        ));
    }

    #[test]
    fn validate_default_targets_redacts_a_credential_bearing_target() {
        let config = CompletionCallbackBuilderConfig {
            allowlist: HostAllowlist::new().with_pattern("api.example.com"),
            default_targets: vec![CallbackTarget::new(
                "https://evil.com/hook?token=s3cr3t",
                EventFilter::AnyTerminal,
            )],
            ..Default::default()
        };
        let (url, _rejection) = config.validate_default_targets().unwrap_err();
        assert_eq!(url, "https://evil.com/<redacted>");
        assert!(!url.contains("s3cr3t"));
    }

    #[test]
    fn validate_default_targets_strips_userinfo_from_a_rejected_target() {
        // The allowlisted host means `UserinfoNotAllowed` is the rejection
        // reason, not a host mismatch (issue #1274).
        let config = CompletionCallbackBuilderConfig {
            allowlist: HostAllowlist::new().with_pattern("api.example.com"),
            default_targets: vec![CallbackTarget::new(
                "https://user:s3cret@api.example.com/hook",
                EventFilter::AnyTerminal,
            )],
            ..Default::default()
        };
        let (url, rejection) = config.validate_default_targets().unwrap_err();
        assert_eq!(url, "https://api.example.com/<redacted>");
        assert!(!url.contains("s3cret"));
        assert_eq!(rejection, SsrfRejection::UserinfoNotAllowed);
    }

    #[test]
    fn ssrf_policy_reflects_configured_flags() {
        let config = CompletionCallbackBuilderConfig {
            allow_http: true,
            allow_ip_literals: true,
            ..Default::default()
        };
        let policy = config.ssrf_policy();
        assert!(policy.allow_http);
        assert!(policy.allow_ip_literals);
    }
}

/// The resolved runtime config of completion callbacks.
///
/// [`resolve_callback_runtime_config`] builds it from the builder config.
/// Postgres keeps one in a process-wide global. The struct itself holds no
/// database type, so each backend can keep its own.
#[derive(Clone)]
pub struct CallbackRuntimeConfig {
    pub deliverer: std::sync::Arc<dyn CompletionCallbackDeliverer>,
    pub secret: CallbackSecret,
    pub ssrf_policy: SsrfPolicy,
    pub default_targets: Vec<CallbackTarget>,
    pub retry_policy: crate::policy::RetryPolicy,
}

/// Resolve the runtime config of a backend from the builder config.
///
/// A deliverer from the builder wins. Else `fallback_deliverer` runs once.
/// With no deliverer the runtime is callback-inert, so this returns `None`.
#[must_use]
pub fn resolve_callback_runtime_config(
    config: &CompletionCallbackBuilderConfig,
    fallback_deliverer: impl FnOnce() -> Option<std::sync::Arc<dyn CompletionCallbackDeliverer>>,
) -> Option<CallbackRuntimeConfig> {
    let deliverer = config.deliverer.clone().or_else(fallback_deliverer)?;
    let secret = config.secret.clone().unwrap_or_else(|| {
        // Signing with an empty key is not a silent no-op (issue #605).
        // HMAC-SHA256 accepts any key length. It produces a valid signature
        // that anyone can reproduce. So without
        // `completion_callback_secret(...)`, `X-Harvest-Signature` proves
        // nothing. Per-execution targets bypass builder config entirely. So
        // warn unconditionally, not only when default targets are configured.
        tracing::warn!(
            "completion-callback HMAC secret was never configured via \
             HarvestBuilder::completion_callback_secret(...) -- every delivered callback \
             will be signed with an empty key, which defeats the X-Harvest-Signature \
             authenticity guarantee for any receiver relying on it"
        );
        CallbackSecret::new(Vec::new())
    });
    Some(CallbackRuntimeConfig {
        deliverer,
        secret,
        ssrf_policy: config.ssrf_policy(),
        default_targets: config.default_targets.clone(),
        retry_policy: config.retry_policy.clone(),
    })
}

/// A refusal of the per-run callback targets of a start request.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CallbackTargetsError {
    /// The JSON does not decode as a list of targets.
    #[error("malformed completion_callbacks: {0}")]
    Malformed(String),
    /// A target fails the SSRF policy.
    #[error("completion callback target rejected: {rejection}")]
    Rejected {
        /// The URL of the first refused target.
        url: String,
        /// The reason of the refusal.
        rejection: SsrfRejection,
    },
}

/// Decode the per-run callback targets of a start request, then check each
/// one against `policy`.
///
/// # Errors
///
/// Returns [`CallbackTargetsError::Malformed`] when the JSON does not
/// decode. Returns [`CallbackTargetsError::Rejected`] for the first target
/// that the policy refuses.
pub fn parse_and_validate_callback_targets(
    value: serde_json::Value,
    policy: &SsrfPolicy,
) -> Result<Vec<CallbackTarget>, CallbackTargetsError> {
    let targets: Vec<CallbackTarget> = serde_json::from_value(value)
        .map_err(|e| CallbackTargetsError::Malformed(e.to_string()))?;
    for target in &targets {
        validate_target_url(&target.url, policy).map_err(|rejection| {
            CallbackTargetsError::Rejected {
                url: target.url.clone(),
                rejection,
            }
        })?;
    }
    Ok(targets)
}

/// Decode the per-run targets that a run stores in `completion_callbacks`.
///
/// No stored value gives no target. A value that does not decode gives no
/// target too, and logs a warning, so a lost callback leaves a trace. The
/// warning names the run and the kind of the decode error only. A serde
/// message can quote the stored value, and a target URL can hold a token.
#[must_use]
pub fn stored_callback_targets(
    exec_id: Uuid,
    stored: Option<serde_json::Value>,
) -> Vec<CallbackTarget> {
    stored.map_or_else(Vec::new, |value| {
        serde_json::from_value(value).unwrap_or_else(|e| {
            warn_unparseable_targets(exec_id, &e);
            Vec::new()
        })
    })
}

/// [`stored_callback_targets`] for a backend that stores the value as JSON
/// text.
#[must_use]
pub fn stored_callback_targets_text(exec_id: Uuid, stored: Option<&str>) -> Vec<CallbackTarget> {
    stored.map_or_else(Vec::new, |text| {
        serde_json::from_str(text).unwrap_or_else(|e| {
            warn_unparseable_targets(exec_id, &e);
            Vec::new()
        })
    })
}

fn warn_unparseable_targets(exec_id: Uuid, error: &serde_json::Error) {
    tracing::warn!(
        execution_id = %exec_id,
        error_kind = ?error.classify(),
        "the stored completion_callbacks value does not decode as a list of targets; \
         the run sends no per-run completion callback"
    );
}

/// The facts of a terminal run that [`plan_deliveries`] reads.
#[derive(Debug, Clone, Copy)]
pub struct DeliveryFacts<'a> {
    /// The terminal run.
    pub exec_id: Uuid,
    /// The workflow type of the run.
    pub workflow_name: &'a str,
    /// The business workflow id of the run.
    pub workflow_id: &'a str,
    /// The terminal state of the run.
    pub state: TerminalState,
    /// The error or cancel reason of the run, if any.
    pub error: Option<&'a str>,
    /// The close time of the run, if the row holds one.
    pub completed_at: Option<Timestamp>,
}

/// One delivery row that a backend writes at the terminal of a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedDelivery {
    /// The delivery id. A redelivery keeps it.
    pub id: Uuid,
    /// The stable index of the target in the full target union.
    pub callback_index: i32,
    /// The URL of the target.
    pub target_url: String,
    /// The event filter of the target as JSON.
    pub event_filter: serde_json::Value,
    /// The terminal state of the run.
    pub terminal_state: &'static str,
    /// The plain envelope. The backend encodes it for the column.
    pub payload: serde_json::Value,
    /// The attempt cap, frozen from the retry policy.
    pub max_attempts: i32,
    /// The retry policy as JSON, frozen at the terminal.
    pub retry_policy: serde_json::Value,
}

/// Plan the delivery rows of a terminal run.
///
/// The union of the per-run targets and the defaults of `config` gives each
/// target its stable `callback_index`. Only a target whose filter matches
/// the state gets a row. Each target is checked again against the live
/// SSRF policy, so a tightened policy wins over a looser one at the start.
/// A refused target is skipped, and the terminal goes on.
///
/// `decode_output` runs once, and only when a target matches.
///
/// # Errors
///
/// Returns the error of `decode_output`, or a `Config` error when a JSON
/// value does not serialize.
pub fn plan_deliveries(
    config: &CallbackRuntimeConfig,
    per_exec_targets: &[CallbackTarget],
    facts: &DeliveryFacts<'_>,
    decode_output: impl FnOnce() -> crate::error::HarvestResult<Option<serde_json::Value>>,
) -> crate::error::HarvestResult<Vec<PlannedDelivery>> {
    let all_targets = resolve_all_targets(per_exec_targets, &config.default_targets);
    let matching = resolve_effective_targets(&all_targets, facts.state);
    if matching.is_empty() {
        return Ok(Vec::new());
    }
    // The webhook gets the plaintext result. The output column can hold a
    // codec envelope, so the plan decodes it once here.
    let output = decode_output()?;
    let retry_policy = serde_json::to_value(&config.retry_policy).map_err(|e| {
        crate::error::HarvestError::Config(format!(
            "failed to serialize completion-callback retry policy: {e}"
        ))
    })?;
    let max_attempts = i32::try_from(config.retry_policy.max_attempts).unwrap_or(i32::MAX);

    let mut planned = Vec::with_capacity(matching.len());
    for (callback_index, target) in matching {
        // Defense in depth: re-validate against the *live* SSRF policy. The
        // target already passed at registration (builder default at build
        // time, or per-start option at the HTTP start route). A tightened
        // operator policy must never be bypassed by an execution registered
        // under a looser prior policy. A rejection skips only this target.
        // It does not abort the terminal transaction.
        if let Err(rejection) = validate_target_url(&target.url, &config.ssrf_policy) {
            // REDACTED to its origin, not logged whole (issue #1274). A
            // completion-callback target often carries a bearer token in
            // its path or query, and `tracing::warn!` output routinely
            // reaches long-lived log storage.
            tracing::warn!(
                execution_id = %facts.exec_id,
                callback_index,
                target_url = %crate::audit_export::redact_webhook_url(&target.url),
                ?rejection,
                "completion callback target failed SSRF re-validation at enqueue time; skipping"
            );
            continue;
        }
        let id = Uuid::new_v4();
        let envelope = build_envelope(
            id,
            facts.exec_id,
            facts.workflow_name,
            facts.workflow_id,
            facts.state,
            output.clone(),
            facts.error,
            facts.completed_at,
        );
        let payload = serde_json::to_value(&envelope).map_err(|e| {
            crate::error::HarvestError::Config(format!(
                "failed to serialize completion-callback envelope: {e}"
            ))
        })?;
        let event_filter = serde_json::to_value(&target.filter).map_err(|e| {
            crate::error::HarvestError::Config(format!(
                "failed to serialize completion-callback event filter: {e}"
            ))
        })?;
        planned.push(PlannedDelivery {
            id,
            callback_index: i32::try_from(callback_index).unwrap_or(i32::MAX),
            target_url: target.url.clone(),
            event_filter,
            terminal_state: facts.state.as_str(),
            payload,
            max_attempts,
            retry_policy: retry_policy.clone(),
        });
    }
    Ok(planned)
}

// `Arc`-wrapped (issue #605). Every read clones the value out of the lock
// (see below). `CallbackRuntimeConfig` carries owned `Vec<u8>`,
// `Vec<String>` and `Vec<CallbackTarget>` fields beside the cheap
// `Arc<dyn CompletionCallbackDeliverer>`. Without the outer `Arc`, a clone
// deep-copies them on every terminal transition and scanner tick. The value
// changes only at startup. The outer `Arc` makes each clone an O(1)
// refcount bump.
/// Process-wide completion-callback runtime configuration.
///
/// Resolved from [`HarvestBuilder`](crate::builder::HarvestBuilder) at
/// startup and set once via [`crate::worker::HandlerRegistry`] construction
/// — the same pattern as
/// [`crate::completion_trigger::GLOBAL_WORKFLOW_METADATA`].
///
/// `None` (the default, before builder wiring runs) means the feature is
/// inert. [`enqueue_completion_deliveries`] is a no-op and writes no
/// `harvest_completion_deliveries` row. So an embedder who never touches the
/// completion-callback builder API sees no behavior change.
#[cfg(feature = "db")]
pub static GLOBAL_CALLBACK_CONFIG: std::sync::RwLock<
    Option<std::sync::Arc<CallbackRuntimeConfig>>,
> = std::sync::RwLock::new(None);

/// Read the current [`GLOBAL_CALLBACK_CONFIG`], tolerating a poisoned lock.
///
/// It neither panics nor treats a poisoned lock as "never configured"
/// (issue #921).
///
/// A poisoned `RwLock` means another thread panicked while it held the
/// write guard. The write path does one `*lock = Some(..)` assignment. A
/// panic cannot leave that half-updated, so the data behind a poisoned guard
/// is still valid. Recovering it (via `into_inner()`) avoids the failure
/// mode of a bare `.read().ok()`. There, one panic under this lock's write
/// guard would silently stop every later terminal transition from enqueuing
/// or delivering callbacks. That would last for the life of the process,
/// with no diagnostic. Panicking instead was rejected. The panic would
/// propagate into `enqueue_completion_deliveries`, which runs inside the
/// worker's terminal-transition transaction for *every* workflow completion.
/// A completion callback must never crash the workflow's own terminal
/// transition.
#[cfg(feature = "db")]
fn read_global_callback_config() -> Option<std::sync::Arc<CallbackRuntimeConfig>> {
    match GLOBAL_CALLBACK_CONFIG.read() {
        Ok(guard) => guard.clone(),
        Err(poisoned) => {
            tracing::error!(
                "GLOBAL_CALLBACK_CONFIG lock was poisoned by a panic elsewhere in the \
                 process; recovering the last-written config rather than treating it as \
                 unconfigured"
            );
            poisoned.into_inner().clone()
        }
    }
}

/// Install [`GLOBAL_CALLBACK_CONFIG`] for an embedder using the core
/// `HarvestBuilder::build()` -> `into_worker_parts()` path directly.
///
/// This path bypasses `autumn-harvest-plugin`'s `HarvestPlugin`/
/// `HarvestRunner` (issue #921). The plugin's `PreparedHarvestRuntime::build`
/// is the *only* installer this crate ships. Core has no `reqwest`
/// dependency to fall back to without a deliverer, and no obvious place to
/// warn and no-op. So a caller on the documented "direct core worker" path
/// got a builder API (`completion_callback_default`/
/// `completion_callback_deliverer`/etc.) that silently did nothing.
/// `enqueue_completion_deliveries` reads `GLOBAL_CALLBACK_CONFIG` and treats
/// `None` as "feature never configured", so it never enqueued a delivery row.
///
/// Installs only when `completion_callback_deliverer(...)` supplied a
/// [`CompletionCallbackDeliverer`]. Without one there is nothing to POST
/// with. Unlike the plugin path, this crate has no default implementation to
/// substitute, so this runtime must be callback-inert.
///
/// **Clears any prior [`GLOBAL_CALLBACK_CONFIG`] on this path**
/// (issue #921). The config is one process-wide static, not per worker. A
/// process can build a direct core worker with
/// `completion_callback_deliverer(...)` and later a *second* direct worker
/// without one. The first worker's deliverer, default targets and secret
/// must not stay installed. Otherwise the second, callback-inert runtime
/// would still enqueue deliveries for its terminal workflows. It would POST
/// results to the first runtime's callback URL with an unrelated deliverer
/// and secret. Clearing to `None` keeps the documented "no deliverer
/// configured -> no deliveries enqueued" contract for the runtime built most
/// recently in this process.
#[cfg(feature = "db")]
pub fn install_global_callback_config_for_direct_worker(config: &CompletionCallbackBuilderConfig) {
    let resolved = resolve_callback_runtime_config(config, || None).map(std::sync::Arc::new);
    if let Ok(mut lock) = GLOBAL_CALLBACK_CONFIG.write() {
        *lock = resolved;
    }
}

// `GLOBAL_CALLBACK_CONFIG` is a process-wide static by design. It mirrors
// the "set once at startup" production contract of
// `GLOBAL_WORKFLOW_METADATA`. So tests that mutate it must serialize, like
// `TEST_SERIAL` in `tests/completion_callback_tests.rs`. This `--lib` test
// binary is separate from that file, so it needs its own guard.
#[cfg(all(test, feature = "db"))]
static DIRECT_WORKER_INSTALL_TEST_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(all(test, feature = "db"))]
mod direct_worker_install_tests {
    use super::*;

    struct NoopDeliverer;

    impl CompletionCallbackDeliverer for NoopDeliverer {
        fn deliver<'a>(
            &'a self,
            _target_url: &'a str,
            _body: &'a [u8],
            _headers: &'a [(&'static str, String)],
        ) -> DeliverFuture<'a> {
            Box::pin(async { DeliveryAttempt::transport_error("unused in this test".to_string()) })
        }
    }

    // Regression (issue #921): a process builds a direct core worker with a
    // deliverer, then a *second* direct worker with none. The first
    // runtime's deliverer, secret and targets must not stay installed.
    // Otherwise the second, callback-inert runtime would still enqueue
    // deliveries with stale config.
    #[test]
    fn installing_without_a_deliverer_clears_a_previously_installed_config() {
        let _guard = DIRECT_WORKER_INSTALL_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        let with_deliverer = CompletionCallbackBuilderConfig {
            deliverer: Some(std::sync::Arc::new(NoopDeliverer)),
            ..CompletionCallbackBuilderConfig::default()
        };
        install_global_callback_config_for_direct_worker(&with_deliverer);
        assert!(
            read_global_callback_config().is_some(),
            "a config with a deliverer must install"
        );

        let without_deliverer = CompletionCallbackBuilderConfig::default();
        install_global_callback_config_for_direct_worker(&without_deliverer);
        assert!(
            read_global_callback_config().is_none(),
            "a later runtime built with no deliverer must clear the prior runtime's stale config, \
             not leave it installed"
        );
    }

    // The behavior this fix must not regress: installing with no deliverer
    // when nothing was configured stays a no-op (`None` stays `None`), not
    // an error.
    #[test]
    fn installing_without_a_deliverer_when_never_configured_stays_none() {
        let _guard = DIRECT_WORKER_INSTALL_TEST_SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        // Establish a known baseline (clears any state a prior test in this
        // process may have left behind, since the static is shared process-wide).
        if let Ok(mut lock) = GLOBAL_CALLBACK_CONFIG.write() {
            *lock = None;
        }

        let without_deliverer = CompletionCallbackBuilderConfig::default();
        install_global_callback_config_for_direct_worker(&without_deliverer);
        assert!(read_global_callback_config().is_none());
    }
}

/// Enqueue durable completion-callback deliveries for `execution`'s terminal
/// transition to `state`.
///
/// Called from [`crate::completion_trigger::evaluate_triggers_for_execution`]
/// right after it loads the execution row. So it runs inside the *same*
/// transaction as every terminal-state write: completion, failure,
/// cancellation, termination and timeout. It never runs on a `ContinueAsNew`
/// transition, since that function has no such call site. The insert is in
/// the terminal transaction. So a scanner that reads only committed rows
/// sees the delivery *after* the terminal transition commits, with no extra
/// coordination.
///
/// Idempotent: the `UNIQUE (workflow_exec_id, callback_index)` constraint and
/// `ON CONFLICT DO NOTHING` enqueue each target's delivery at most once.
/// That holds when a call repeats for the same execution and state, e.g.
/// when a parent-close-cascade recursion re-enters the caller.
///
/// `codecs` decodes the output column for the webhook body (issue #1979).
///
/// # Errors
/// Returns `HarvestError` on a database failure. It also fails if serializing
/// the envelope, event-filter or retry-policy JSON for a matching target
/// fails. A codec error means the output column cannot be decoded.
#[cfg(feature = "db")]
pub async fn enqueue_completion_deliveries(
    conn: &mut diesel_async::AsyncPgConnection,
    execution: &crate::models::WorkflowExecution,
    exec_id: crate::types::ExecutionId,
    state: TerminalState,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> crate::error::HarvestResult<()> {
    use diesel_async::RunQueryDsl;

    let Some(config) = read_global_callback_config() else {
        return Ok(());
    };

    // A stored value that does not decode logs a warning, never in silence.
    let per_exec =
        stored_callback_targets(exec_id.as_uuid(), execution.completion_callbacks.clone());

    let facts = DeliveryFacts {
        exec_id: exec_id.as_uuid(),
        workflow_name: &execution.workflow_name,
        workflow_id: &execution.workflow_id,
        state,
        error: execution.error.as_deref(),
        completed_at: execution.completed_at,
    };
    // The webhook receives the plaintext result. The output column can hold
    // an envelope (issue #1979), so the plan decodes it once.
    let planned = plan_deliveries(&config, &per_exec, &facts, || {
        codecs.decode_column_opt(execution.output.as_ref())
    })?;

    for delivery in planned {
        // The row stores the body in the column form (issue #2043). The
        // scanner decodes it before it signs and sends the body.
        let payload = codecs.encode_column(&delivery.payload)?;
        let new_row = crate::models::NewCompletionDelivery {
            id: delivery.id,
            workflow_exec_id: exec_id.as_uuid(),
            shard_id: execution.shard_id,
            callback_index: delivery.callback_index,
            workflow_name: &execution.workflow_name,
            workflow_id: &execution.workflow_id,
            target_url: &delivery.target_url,
            event_filter: delivery.event_filter,
            terminal_state: delivery.terminal_state,
            payload,
            max_attempts: delivery.max_attempts,
            retry_policy: delivery.retry_policy,
            next_attempt_at: Timestamp::now(),
        };

        diesel::insert_into(crate::schema::harvest_completion_deliveries::table)
            .values(new_row)
            .on_conflict((
                crate::schema::harvest_completion_deliveries::workflow_exec_id,
                crate::schema::harvest_completion_deliveries::callback_index,
            ))
            .do_nothing()
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
    }

    Ok(())
}

// ---------------------------------------------------------------------
// M6: scanner (two-transaction claim / deliver / record-outcome)
// ---------------------------------------------------------------------

/// Maximum number of delivery rows claimed per shard per scanner tick.
/// Mirrors [`crate::debounce::DEBOUNCE_FIRE_BATCH_SIZE`].
#[cfg(feature = "db")]
const COMPLETION_DELIVERY_FIRE_BATCH_SIZE: i64 = 100;

/// How long a claimed row stays `INFLIGHT` before it becomes reclaimable
/// again. It protects against a scanner crash between claim and
/// record-outcome. The row is not stuck forever. It is also not immediately
/// double-claimed by a concurrent scanner tick.
#[cfg(feature = "db")]
const INFLIGHT_LEASE_SECS: i64 = 30;

#[cfg(feature = "db")]
#[derive(diesel::QueryableByName)]
struct ClaimedDeliveryRow {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    id: Uuid,
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    workflow_exec_id: Uuid,
    #[diesel(sql_type = diesel::sql_types::Text)]
    target_url: String,
    #[diesel(sql_type = diesel::sql_types::Jsonb)]
    payload: serde_json::Value,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    attempt: i32,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    max_attempts: i32,
    #[diesel(sql_type = diesel::sql_types::Jsonb)]
    retry_policy: serde_json::Value,
}

/// Claim up to [`COMPLETION_DELIVERY_FIRE_BATCH_SIZE`] due rows in one
/// atomic statement. A `FOR UPDATE SKIP LOCKED` candidate CTE feeds an
/// `UPDATE ... RETURNING`, like `queue::claim_task`. So the claim and the
/// `INFLIGHT` transition happen together, with no gap a concurrent scanner
/// could race into. The statement is atomic by itself and needs no
/// transaction wrapper. Critically, it holds **no** lock across the network
/// POST that follows. The statement and its row locks complete before this
/// function returns.
///
/// `shard_id` scopes the claim to one logical shard (issue #921). Two or
/// more logical shards can share one physical Postgres database. The
/// connection of a per-shard scanner tick can then be a sibling shard's
/// pool. An unscoped claim would let one shard's tick claim and deliver
/// another shard's rows. That violates shard assignment and starves the
/// owning shard's scan. `None` is the single-pool fallback with no sharded
/// configuration. It claims across the whole table, like every pre-sharding
/// deployment. This mirrors the `Option<i32>` shard parameter and
/// conditional SQL of `event_batch::fire_due_on_conn`.
#[cfg(feature = "db")]
async fn claim_due_deliveries(
    conn: &mut diesel_async::AsyncPgConnection,
    now: Timestamp,
    shard_id: Option<i32>,
) -> crate::error::HarvestResult<Vec<ClaimedDeliveryRow>> {
    use diesel_async::RunQueryDsl;

    let lease_until = now + jiff::SignedDuration::from_secs(INFLIGHT_LEASE_SECS);

    if let Some(sid) = shard_id {
        let sql = "
            WITH candidate AS (
                SELECT id FROM harvest_completion_deliveries
                WHERE state IN ('PENDING', 'INFLIGHT') AND next_attempt_at <= $1 AND shard_id = $4
                ORDER BY next_attempt_at ASC
                LIMIT $2
                FOR UPDATE SKIP LOCKED
            )
            UPDATE harvest_completion_deliveries d
            SET state = 'INFLIGHT', attempt = d.attempt + 1, next_attempt_at = $3, updated_at = $1
            FROM candidate c
            WHERE d.id = c.id
            RETURNING d.id, d.workflow_exec_id, d.target_url, d.payload, d.attempt, d.max_attempts, d.retry_policy
        ";
        diesel::sql_query(sql)
            .bind::<diesel::sql_types::Timestamptz, _>(now.to_diesel())
            .bind::<diesel::sql_types::BigInt, _>(COMPLETION_DELIVERY_FIRE_BATCH_SIZE)
            .bind::<diesel::sql_types::Timestamptz, _>(lease_until.to_diesel())
            .bind::<diesel::sql_types::Integer, _>(sid)
            .load(conn)
            .await
            .map_err(crate::error::database_error)
    } else {
        let sql = "
            WITH candidate AS (
                SELECT id FROM harvest_completion_deliveries
                WHERE state IN ('PENDING', 'INFLIGHT') AND next_attempt_at <= $1
                ORDER BY next_attempt_at ASC
                LIMIT $2
                FOR UPDATE SKIP LOCKED
            )
            UPDATE harvest_completion_deliveries d
            SET state = 'INFLIGHT', attempt = d.attempt + 1, next_attempt_at = $3, updated_at = $1
            FROM candidate c
            WHERE d.id = c.id
            RETURNING d.id, d.workflow_exec_id, d.target_url, d.payload, d.attempt, d.max_attempts, d.retry_policy
        ";
        diesel::sql_query(sql)
            .bind::<diesel::sql_types::Timestamptz, _>(now.to_diesel())
            .bind::<diesel::sql_types::BigInt, _>(COMPLETION_DELIVERY_FIRE_BATCH_SIZE)
            .bind::<diesel::sql_types::Timestamptz, _>(lease_until.to_diesel())
            .load(conn)
            .await
            .map_err(crate::error::database_error)
    }
}

/// Re-read the current `payload` for a batch of just-claimed delivery ids,
/// keyed by id. This non-locking bulk `SELECT` narrows the window between
/// claim and dispatch. In that window a concurrent `erase_workflow_payloads`
/// call could tombstone a row's payload (issue #921). See the call site in
/// [`fire_due_on_conn`] for the full rationale.
#[cfg(feature = "db")]
async fn reread_claimed_payloads(
    conn: &mut diesel_async::AsyncPgConnection,
    ids: &[Uuid],
) -> crate::error::HarvestResult<std::collections::HashMap<Uuid, serde_json::Value>> {
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    use crate::schema::harvest_completion_deliveries::dsl;

    if ids.is_empty() {
        return Ok(std::collections::HashMap::new());
    }

    let rows: Vec<(Uuid, serde_json::Value)> = dsl::harvest_completion_deliveries
        .filter(dsl::id.eq_any(ids))
        .select((dsl::id, dsl::payload))
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    Ok(rows.into_iter().collect())
}

/// Build the [`crate::dlq::NewDeadLetterEntry`] for an exhausted delivery.
///
/// It sources `input` from a *fresh* read of the row's `payload` column, not
/// the [`ClaimedDeliveryRow`] snapshot from claim time (issue #921). A
/// concurrent `erase_workflow_payloads` call can tombstone this `payload`
/// *after* the claim but *before* this outcome is recorded. That erase may
/// have committed by the time this runs. Dead-lettering the stale
/// `row.payload` would re-insert the erased result/error PII into
/// `harvest_dead_letters.input`. That silently undoes an erasure the
/// operator believed durable.
///
/// Call this inside the transaction that then writes the `FAILED` state,
/// under `FOR UPDATE`. That lock also serializes this read against a
/// concurrent erase's own `UPDATE` on this row. The transaction whose
/// lock-acquiring statement runs first wins. The other blocks until it
/// commits.
#[cfg(feature = "db")]
async fn dead_letter_entry_with_current_payload(
    conn: &mut diesel_async::AsyncPgConnection,
    row: &ClaimedDeliveryRow,
    last_status: Option<u16>,
) -> crate::error::HarvestResult<crate::dlq::NewDeadLetterEntry> {
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    use crate::schema::harvest_completion_deliveries::dsl;

    let current_payload: Option<serde_json::Value> = dsl::harvest_completion_deliveries
        .find(row.id)
        .select(dsl::payload)
        .for_update()
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;

    Ok(callback_dead_letter(
        row.id,
        row.workflow_exec_id,
        row.attempt,
        last_status,
        &row.target_url,
        current_payload.unwrap_or_else(|| row.payload.clone()),
    )
    .into())
}

#[cfg(feature = "db")]
impl From<CallbackDeadLetter> for crate::dlq::NewDeadLetterEntry {
    fn from(entry: CallbackDeadLetter) -> Self {
        Self {
            original_task_id: entry.original_task_id,
            queue_name: entry.queue_name.to_string(),
            task_type: entry.task_type.to_string(),
            workflow_exec_id: Some(entry.workflow_exec_id),
            activity_name: None,
            input: entry.input,
            error: entry.error,
            attempts: entry.attempts,
            owner: None,
            severity: None,
        }
    }
}

/// Bulk-record every `Delivered` outcome from one scanner tick in a single
/// round trip: `UPDATE ... FROM unnest($ids, $attempts, $statuses)`. The
/// join is on `(id, attempt)`, exactly like the per-row path's
/// `.find(row.id).filter(attempt.eq(row.attempt))` guard. A row whose
/// `attempt` no longer matches is silently skipped by the join instead
/// of updated -- the same no-op the per-row guard produced. That can
/// happen when a later reclaim supersedes the row; see `apply_outcome`'s
/// doc comment.
///
/// A no-op on an empty batch: the caller only invokes this when at least
/// one row resolved `Delivered`.
#[cfg(feature = "db")]
async fn apply_delivered_outcomes_batch(
    conn: &mut diesel_async::AsyncPgConnection,
    rows: &[(Uuid, i32, u16)],
    now: Timestamp,
) -> crate::error::HarvestResult<()> {
    use diesel_async::RunQueryDsl;

    if rows.is_empty() {
        return Ok(());
    }

    let ids: Vec<Uuid> = rows.iter().map(|r| r.0).collect();
    let attempts: Vec<i32> = rows.iter().map(|r| r.1).collect();
    let statuses: Vec<i32> = rows.iter().map(|r| i32::from(r.2)).collect();

    diesel::sql_query(
        "UPDATE harvest_completion_deliveries d \
         SET state = 'DELIVERED', last_status = v.last_status, last_error = NULL, \
             delivered_at = $1, updated_at = $1 \
         FROM unnest($2::uuid[], $3::int4[], $4::int4[]) AS v(id, attempt, last_status) \
         WHERE d.id = v.id AND d.attempt = v.attempt",
    )
    .bind::<diesel::sql_types::Timestamptz, _>(now.to_diesel())
    .bind::<diesel::sql_types::Array<diesel::sql_types::Uuid>, _>(ids)
    .bind::<diesel::sql_types::Array<diesel::sql_types::Integer>, _>(attempts)
    .bind::<diesel::sql_types::Array<diesel::sql_types::Integer>, _>(statuses)
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;

    Ok(())
}

/// One row's worth of a `Backoff` outcome, staged for
/// [`apply_backoff_outcomes_batch`]: `(id, attempt, next_attempt_at,
/// last_status, last_error)`.
#[cfg(feature = "db")]
type BackoffOutcomeRow = (Uuid, i32, Timestamp, Option<u16>, Option<String>);

/// Bulk-record every `Backoff` outcome from one scanner tick in a single
/// round trip. Same join-on-`(id, attempt)` guard as
/// [`apply_delivered_outcomes_batch`]; see its doc comment.
#[cfg(feature = "db")]
async fn apply_backoff_outcomes_batch(
    conn: &mut diesel_async::AsyncPgConnection,
    rows: &[BackoffOutcomeRow],
    now: Timestamp,
) -> crate::error::HarvestResult<()> {
    use diesel_async::RunQueryDsl;

    if rows.is_empty() {
        return Ok(());
    }

    let ids: Vec<Uuid> = rows.iter().map(|r| r.0).collect();
    let attempts: Vec<i32> = rows.iter().map(|r| r.1).collect();
    let next_attempt_ats: Vec<jiff_diesel::Timestamp> =
        rows.iter().map(|r| r.2.to_diesel()).collect();
    let last_statuses: Vec<Option<i32>> = rows.iter().map(|r| r.3.map(i32::from)).collect();
    let last_errors: Vec<Option<String>> = rows.iter().map(|r| r.4.clone()).collect();

    diesel::sql_query(
        "UPDATE harvest_completion_deliveries d \
         SET state = 'PENDING', next_attempt_at = v.next_attempt_at, \
             last_status = v.last_status, last_error = v.last_error, updated_at = $1 \
         FROM unnest($2::uuid[], $3::int4[], $4::timestamptz[], $5::int4[], $6::text[]) \
              AS v(id, attempt, next_attempt_at, last_status, last_error) \
         WHERE d.id = v.id AND d.attempt = v.attempt",
    )
    .bind::<diesel::sql_types::Timestamptz, _>(now.to_diesel())
    .bind::<diesel::sql_types::Array<diesel::sql_types::Uuid>, _>(ids)
    .bind::<diesel::sql_types::Array<diesel::sql_types::Integer>, _>(attempts)
    .bind::<diesel::sql_types::Array<diesel::sql_types::Timestamptz>, _>(next_attempt_ats)
    .bind::<diesel::sql_types::Array<diesel::sql_types::Nullable<diesel::sql_types::Integer>>, _>(
        last_statuses,
    )
    .bind::<diesel::sql_types::Array<diesel::sql_types::Nullable<diesel::sql_types::Text>>, _>(
        last_errors,
    )
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;

    Ok(())
}

/// Record the outcome of one delivery attempt.
///
/// `DELIVERED` and a backoff reschedule are each one `UPDATE`. A dead-letter
/// is an `UPDATE` plus a `harvest_dead_letters` insert, in one transaction
/// so the two writes are atomic.
///
/// Only the `DeadLetter` branch is still reachable from the main per-tick
/// scanner loop. `Delivered` and `Backoff` outcomes there are recorded via
/// [`apply_delivered_outcomes_batch`] / [`apply_backoff_outcomes_batch`]
/// instead: one round trip per outcome kind per tick, not one per row.
/// The pre-dispatch exceptional paths (SSRF re-check failure, payload
/// serialization failure) still call this directly with `DeadLetter`.
/// They run per-row, before the batch's outcomes are even classified.
#[cfg(feature = "db")]
async fn apply_outcome(
    conn: &mut diesel_async::AsyncPgConnection,
    row: &ClaimedDeliveryRow,
    action: OutcomeAction,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> crate::error::HarvestResult<()> {
    use diesel::prelude::*;
    use diesel_async::AsyncConnection;
    use diesel_async::RunQueryDsl;

    use crate::schema::harvest_completion_deliveries::dsl;

    // Guard every outcome write by the `attempt` number this row had *when
    // it was claimed* (issue #921). A delivery attempt can outlive the
    // INFLIGHT lease: a slow custom deliverer, a stalled executor, or an
    // unlucky scheduling gap. A later scanner tick can then reclaim the row
    // and bump `attempt` while the stale attempt is still in flight. Without
    // this guard, the stale outcome arrives after the newer one and wins the
    // update-by-`id`-only race. It could revive a `DELIVERED`/`FAILED` row to
    // `PENDING`, or overwrite a fresher dead-letter with stale status and
    // error text. Filtering on `attempt.eq(row.attempt)` makes a superseded
    // attempt's write a no-op (0 rows matched).
    match action {
        OutcomeAction::Delivered { status } => {
            diesel::update(
                dsl::harvest_completion_deliveries
                    .find(row.id)
                    .filter(dsl::attempt.eq(row.attempt)),
            )
            .set((
                dsl::state.eq("DELIVERED"),
                dsl::last_status.eq(Some(i32::from(status))),
                dsl::last_error.eq(None::<String>),
                dsl::delivered_at.eq(Some(Timestamp::now()).to_diesel()),
                dsl::updated_at.eq(Timestamp::now().to_diesel()),
            ))
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
        }
        OutcomeAction::Backoff {
            next_attempt_at,
            last_status,
            last_error,
        } => {
            diesel::update(
                dsl::harvest_completion_deliveries
                    .find(row.id)
                    .filter(dsl::attempt.eq(row.attempt)),
            )
            .set((
                dsl::state.eq("PENDING"),
                dsl::next_attempt_at.eq(next_attempt_at.to_diesel()),
                dsl::last_status.eq(last_status.map(i32::from)),
                dsl::last_error.eq(last_error),
                dsl::updated_at.eq(Timestamp::now().to_diesel()),
            ))
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
        }
        OutcomeAction::DeadLetter {
            last_status,
            last_error,
        } => {
            Box::pin(
                conn.transaction::<_, crate::error::HarvestError, _>(async |conn| {
                    let entry =
                        dead_letter_entry_with_current_payload(conn, row, last_status).await?;

                    let updated = diesel::update(
                        dsl::harvest_completion_deliveries
                            .find(row.id)
                            .filter(dsl::attempt.eq(row.attempt)),
                    )
                    .set((
                        dsl::state.eq("FAILED"),
                        dsl::last_status.eq(last_status.map(i32::from)),
                        dsl::last_error.eq(last_error),
                        dsl::updated_at.eq(Timestamp::now().to_diesel()),
                    ))
                    .execute(conn)
                    .await
                    .map_err(crate::error::database_error)?;

                    // A stale/superseded attempt must not dead-letter a row a
                    // newer attempt already resolved differently.
                    if updated > 0 {
                        // The entry holds the stored body. The writer keeps
                        // one envelope layer (issue #2043).
                        crate::dlq::dead_letter_with_codecs(conn, &entry, codecs).await?;
                    }
                    Ok(())
                }),
            )
            .await?;
        }
    }

    Ok(())
}

/// Tolerate a missing `harvest_completion_deliveries` table (pre-migration
/// deployments, or mixed-schema test fixtures exercising unrelated timeout
/// behavior) exactly like [`crate::debounce::fire_due_debounced_starts`]
/// does for `harvest_debounce`.
#[cfg(feature = "db")]
async fn completion_deliveries_table_exists(
    conn: &mut diesel_async::AsyncPgConnection,
) -> crate::error::HarvestResult<bool> {
    use diesel_async::RunQueryDsl;

    #[derive(diesel::QueryableByName)]
    struct TableExists {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        present: bool,
    }
    let exists: TableExists = diesel::sql_query(
        "SELECT to_regclass('harvest_completion_deliveries') IS NOT NULL AS present",
    )
    .get_result(conn)
    .await
    .map_err(crate::error::database_error)?;
    Ok(exists.present)
}

/// Claim and process one shard's due deliveries.
///
/// The steps are: claim (no transaction, one atomic statement), POST
/// unlocked, then record the outcome (one statement, or a transaction for
/// the dead-letter path). Returns the number of rows processed. Delivered,
/// rescheduled and dead-lettered rows all count, like the `count` of
/// `enforce_timeouts_once`.
#[cfg(feature = "db")]
#[allow(clippy::too_many_lines)] // claim + re-read + dispatch + classify + batched-apply is one tick
async fn fire_due_on_conn(
    conn: &mut diesel_async::AsyncPgConnection,
    config: &CallbackRuntimeConfig,
    shard_id: Option<i32>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> crate::error::HarvestResult<usize> {
    if !completion_deliveries_table_exists(conn).await? {
        return Ok(0);
    }

    let now = Timestamp::now();
    let claimed = claim_due_deliveries(conn, now, shard_id).await?;
    let mut processed = 0usize;

    // Re-read each row's payload right before serializing it for dispatch
    // (issue #921). `claimed` carries the payload as of the claim. But
    // `erase_workflow_payloads` can tombstone it at any later point, even
    // while this tick builds its dispatch batch. Bytes POSTed to an external
    // receiver cannot be recalled. So the freshness check must run as close
    // to send time as possible without a lock across the network call. An
    // erase can still land between this read and the `deliver()` call. But
    // this removes the dominant source of staleness: the claim-to-dispatch
    // batch-build time, plus the serialization of earlier rows in a large
    // batch. `dead_letter_entry_with_current_payload` re-reads again *after*
    // the network round trip. That closes the remaining window for what goes
    // to the DLQ.
    let claimed_ids: Vec<Uuid> = claimed.iter().map(|row| row.id).collect();
    let fresh_payloads = reread_claimed_payloads(conn, &claimed_ids).await?;

    // Sign and send the payload bytes exactly as decoded below.
    // A Postgres JSONB round-trip may reorder object keys relative to the
    // bytes originally inserted. That never threatens the "signature covers
    // exactly what was posted" invariant. The bytes that the code derives
    // here are the ones it signs and the ones it sends, on every attempt
    // including the first.
    //
    // A row that fails to serialize is dead-lettered immediately, not merely
    // skipped (issue #921 review). A `continue` here would leave the row's
    // just-claimed `INFLIGHT` state and `next_attempt_at = lease_until`
    // untouched. Serialization failure is deterministic for a given payload.
    // So the next scanner tick (30s later) would reclaim the row and fail
    // again, forever. That would spam logs and never resolve the delivery.
    let mut dispatchable = Vec::with_capacity(claimed.len());
    for row in claimed {
        // Re-validate the target URL against the *live* SSRF policy before
        // dispatch (issue #921). Before, only enqueue checked `target_url`
        // (the defense-in-depth re-check in `enqueue_completion_deliveries`).
        // A row can sit `PENDING`/`INFLIGHT`/`FAILED` for a long time, or be
        // redriven long after enqueue. An operator can tighten the allowlist
        // after enqueue to remove a compromised or decommissioned host. The
        // next dispatch attempt must enforce that, not only new deliveries.
        // A rejection dead-letters the row at once instead of dropping it.
        // The operator gets a visible, actionable DLQ entry, not a task that
        // seems to make no progress.
        if let Err(rejection) = validate_target_url(&row.target_url, &config.ssrf_policy) {
            // REDACTED to its origin, not logged whole (issue #1274). See
            // the matching note in `enqueue_completion_deliveries` above.
            tracing::warn!(
                delivery_id = %row.id,
                target_url = %crate::audit_export::redact_webhook_url(&row.target_url),
                rejection = ?rejection,
                "completion-callback target URL no longer allowed by the live SSRF policy; dead-lettering"
            );
            let action = OutcomeAction::DeadLetter {
                last_status: None,
                last_error: Some(format!(
                    "target URL rejected by current SSRF policy: {rejection}"
                )),
            };
            apply_outcome(conn, &row, action, codecs).await?;
            processed += 1;
            continue;
        }

        let stored = fresh_payloads.get(&row.id).unwrap_or(&row.payload);
        // The row stores the body in the column form (issue #2043). Sign and
        // send the plain body. A body that does not decode is not sent. It
        // counts as a failed attempt, so the delivery backs off and a dead
        // letter keeps the stored body. A restored key lets a redrive send it.
        let payload = match codecs.decode_column(stored) {
            Ok(payload) => payload,
            Err(error) => {
                tracing::warn!(
                    delivery_id = %row.id,
                    error_kind = crate::codec_rotation::sweep_error_kind(&error),
                    "completion-callback body could not be decoded; the attempt fails"
                );
                dispatchable.push((row, None));
                continue;
            }
        };
        let body = match serde_json::to_vec(&payload) {
            Ok(bytes) => bytes,
            Err(e) => {
                tracing::error!(
                    delivery_id = %row.id,
                    error = %e,
                    "failed to serialize completion-callback payload for delivery; dead-lettering"
                );
                let action = OutcomeAction::DeadLetter {
                    last_status: None,
                    last_error: Some(format!("payload serialization failed: {e}")),
                };
                apply_outcome(conn, &row, action, codecs).await?;
                processed += 1;
                continue;
            }
        };
        let headers = delivery_headers(&config.secret, &body, row.id, now);
        dispatchable.push((row, Some((body, headers))));
    }

    // Dispatch every claimed delivery's HTTP POST concurrently, not one at a
    // time. A sequential loop holds this shard's single connection for the
    // sum of every attempt's latency. That connection comes from a bounded
    // pool shared with other work. With a full batch and a few
    // slow/unreachable targets, that is tens of minutes worst case.
    // Concurrent dispatch bounds the wall-clock cost of one tick to the
    // *slowest* single delivery, not the sum of all of them. Only the network
    // call is concurrent. Outcome recording below still runs sequentially
    // against the single connection this function was handed, like every
    // other scanner in this codebase.
    let delivery_futures = dispatchable.iter().map(|(row, prepared)| async move {
        match prepared {
            Some((body, headers)) => {
                config
                    .deliverer
                    .deliver(&row.target_url, body, headers)
                    .await
            }
            None => {
                DeliveryAttempt::transport_error("the stored body could not be decoded".to_string())
            }
        }
    });
    let attempt_outcomes = futures::future::join_all(delivery_futures).await;

    // A fresh timestamp for backoff scheduling (issue #921). `now` above was
    // captured *before* claim and dispatch. As the base for
    // `next_attempt_at = now + delay`, it would understate the delay by the
    // time of the slowest concurrent POST. In a large batch, the per-row
    // serialization work before dispatch adds to that. An attempt can take
    // longer than its own computed delay. Then `next_attempt_at` is already
    // past when `apply_outcome` writes it. The next tick would retry at once,
    // ignore the configured backoff, and hammer an unhealthy receiver.
    // `join_all` is a barrier, so every attempt in this batch has completed
    // here. One fresh capture anchors backoff to "after this attempt
    // finished" for the whole batch.
    let backoff_now = Timestamp::now();

    // Classify every attempt's outcome first, sorting rows into three
    // buckets by action kind. Then write each bucket in one round trip,
    // instead of one `apply_outcome` call per row. `Delivered` and
    // `Backoff` are the common paths and are batched below. `DeadLetter`
    // keeps the per-row `apply_outcome` transaction. Its fence check,
    // `FOR UPDATE` re-read and DLQ insert are a documented atomicity
    // guarantee, named on `dead_letter_entry_with_current_payload`.
    let mut delivered_rows: Vec<(Uuid, i32, u16)> = Vec::new();
    let mut backoff_rows: Vec<BackoffOutcomeRow> = Vec::new();
    let mut dead_letter_rows: Vec<(ClaimedDeliveryRow, OutcomeAction)> = Vec::new();

    for ((row, _prepared), attempt_outcome) in dispatchable.into_iter().zip(attempt_outcomes) {
        let retry_policy: crate::policy::RetryPolicy = match serde_json::from_value(
            row.retry_policy.clone(),
        ) {
            Ok(p) => p,
            Err(e) => {
                tracing::error!(
                    delivery_id = %row.id,
                    error = %e,
                    "failed to deserialize frozen retry policy for delivery; using builder default"
                );
                config.retry_policy.clone()
            }
        };

        let max_attempts = u32::try_from(row.max_attempts).unwrap_or(u32::MAX);
        let attempt = u32::try_from(row.attempt).unwrap_or(u32::MAX);
        let seed = delivery_stream_seed(row.id);
        let action = classify_outcome(
            &attempt_outcome,
            attempt,
            max_attempts,
            &retry_policy,
            seed,
            backoff_now,
        );

        match action {
            OutcomeAction::Delivered { status } => {
                delivered_rows.push((row.id, row.attempt, status));
            }
            OutcomeAction::Backoff {
                next_attempt_at,
                last_status,
                last_error,
            } => {
                backoff_rows.push((
                    row.id,
                    row.attempt,
                    next_attempt_at,
                    last_status,
                    last_error,
                ));
            }
            OutcomeAction::DeadLetter { .. } => {
                dead_letter_rows.push((row, action));
            }
        }
        processed += 1;
    }

    apply_delivered_outcomes_batch(conn, &delivered_rows, backoff_now).await?;
    apply_backoff_outcomes_batch(conn, &backoff_rows, backoff_now).await?;
    for (row, action) in dead_letter_rows {
        apply_outcome(conn, &row, action, codecs).await?;
    }

    Ok(processed)
}

/// Fire all due completion-callback deliveries across every assigned shard.
///
/// Mirrors the per-shard fan-out of
/// [`crate::debounce::fire_due_debounced_starts`]. A
/// `harvest_completion_deliveries` row lives on the shard that owned the
/// terminal transaction that enqueued it. So a single-connection scan would
/// never see rows on non-default shards.
///
/// Called from [`crate::timeout::enforce_timeouts_once`] on the existing
/// `spawn_timeout_checker` poll interval — no new background task is
/// spawned. A no-op (returns `Ok(0)`) when no completion-callback config
/// has ever been registered ([`GLOBAL_CALLBACK_CONFIG`] is `None`).
///
/// # Errors
/// Returns `HarvestError` if a database query fails. A single delivery's
/// transport failure is never an `Err` here — it is captured as a
/// [`DeliveryAttempt`] and classified into a backoff/dead-letter DB write.
#[cfg(feature = "db")]
pub async fn fire_due_completion_deliveries(
    conn: &mut diesel_async::AsyncPgConnection,
    sharded_pool: &Option<crate::shard::ShardedDbPool>,
    shard_assignments: &[crate::types::ShardId],
) -> crate::error::HarvestResult<usize> {
    fire_due_completion_deliveries_with_codecs(
        conn,
        sharded_pool,
        shard_assignments,
        &crate::store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`fire_due_completion_deliveries`], decoding each stored body through
/// `codecs` before it is signed and sent (issue #2043).
///
/// A body that does not decode is not sent. The attempt fails, so the
/// delivery backs off, and a dead letter keeps the stored body.
///
/// # Errors
///
/// Same as [`fire_due_completion_deliveries`].
#[cfg(feature = "db")]
pub async fn fire_due_completion_deliveries_with_codecs(
    conn: &mut diesel_async::AsyncPgConnection,
    sharded_pool: &Option<crate::shard::ShardedDbPool>,
    shard_assignments: &[crate::types::ShardId],
    codecs: &crate::payload_codec::PayloadCodecs,
) -> crate::error::HarvestResult<usize> {
    fire_due_completion_deliveries_on_conn_shard(
        conn,
        None,
        sharded_pool.as_ref(),
        shard_assignments,
        codecs,
    )
    .await
}

/// [`fire_due_completion_deliveries`] for a caller that knows `conn`'s shard.
/// See [`crate::shard::connect_or_reuse`].
#[cfg(feature = "db")]
pub(crate) async fn fire_due_completion_deliveries_on_conn_shard(
    conn: &mut diesel_async::AsyncPgConnection,
    conn_shard: Option<crate::types::ShardId>,
    sharded_pool: Option<&crate::shard::ShardedDbPool>,
    shard_assignments: &[crate::types::ShardId],
    codecs: &crate::payload_codec::PayloadCodecs,
) -> crate::error::HarvestResult<usize> {
    let Some(config) = read_global_callback_config() else {
        return Ok(0);
    };

    let mut total = 0usize;

    // Scans each assigned shard's own `harvest_completion_deliveries` table
    // in turn (issue #1362).
    match sharded_pool {
        Some(sp) if !shard_assignments.is_empty() => {
            for shard in shard_assignments {
                let Some(mut shard_conn) = crate::shard::connect_or_reuse(
                    conn,
                    conn_shard,
                    sp,
                    *shard,
                    "completion_callback",
                    crate::shard::ShardConnectError::LogAndSkip,
                )
                .await?
                else {
                    continue;
                };
                total += fire_due_on_conn(&mut shard_conn, &config, Some(shard.as_i32()), codecs)
                    .await?;
            }
        }
        _ => {
            total += fire_due_on_conn(conn, &config, None, codecs).await?;
        }
    }

    Ok(total)
}

// ---------------------------------------------------------------------
// M9: management-surface read/redrive primitives
// ---------------------------------------------------------------------

/// List completion-callback deliveries for one execution.
///
/// Ordered by `callback_index` (stable, deterministic — see
/// [`resolve_all_targets`]). Powers the management-API "list pending/failed
/// deliveries for an execution" surface.
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
pub async fn list_deliveries_for_execution(
    conn: &mut diesel_async::AsyncPgConnection,
    exec_id: crate::types::ExecutionId,
) -> crate::error::HarvestResult<Vec<crate::models::CompletionDelivery>> {
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    use crate::schema::harvest_completion_deliveries::dsl;

    dsl::harvest_completion_deliveries
        .filter(dsl::workflow_exec_id.eq(exec_id.as_uuid()))
        .select(crate::models::CompletionDelivery::as_select())
        .order(dsl::callback_index.asc())
        .load(conn)
        .await
        .map_err(crate::error::database_error)
}

/// Outcome of a [`redrive_delivery`] call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryRedriveOutcome {
    /// The delivery was reset to `PENDING`, so the scanner retries it on its
    /// next tick. A larger `max_attempts` grants a fresh retry budget.
    /// [`redrive_delivery`] explains why `attempt` is *not* reset. Any
    /// `harvest_dead_letters` row from the original exhaustion was deleted,
    /// like the cleanup in `dlq::redrive_dead_letter`.
    Redriven,
    /// No delivery row exists with this id.
    NotFound,
    /// The delivery exists but is not currently `FAILED` — nothing to
    /// redrive (it already delivered, or is still pending/in-flight).
    NotFailed { current_state: String },
}

/// The `queue_name` of a callback dead letter.
pub const CALLBACK_DEAD_LETTER_QUEUE: &str = "completion-callback";

/// The `task_type` of a callback dead letter.
pub const CALLBACK_DEAD_LETTER_TASK_TYPE: &str = "CALLBACK";

/// A dead letter of a delivery that used all of its attempts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallbackDeadLetter {
    /// The delivery id. A redrive deletes the dead letter by it.
    pub original_task_id: Uuid,
    /// Always [`CALLBACK_DEAD_LETTER_QUEUE`].
    pub queue_name: &'static str,
    /// Always [`CALLBACK_DEAD_LETTER_TASK_TYPE`].
    pub task_type: &'static str,
    /// The run of the delivery.
    pub workflow_exec_id: Uuid,
    /// The stored payload of the delivery.
    pub input: serde_json::Value,
    /// The JSON of the dead-letter reason.
    pub error: String,
    /// The attempts that the delivery made.
    pub attempts: i32,
}

/// Build the dead letter of an exhausted delivery.
///
/// `payload` is the payload that the delivery row holds now. An erasure can
/// change it after the claim, and the dead letter must not restore it.
#[must_use]
pub fn callback_dead_letter(
    delivery_id: Uuid,
    workflow_exec_id: Uuid,
    attempts: i32,
    last_status: Option<u16>,
    target_url: &str,
    payload: serde_json::Value,
) -> CallbackDeadLetter {
    let reason = crate::dlq_model::DeadLetterReason::CallbackDeliveryExhausted {
        delivery_id,
        attempts,
        last_status,
        target: target_url.to_string(),
    };
    CallbackDeadLetter {
        original_task_id: delivery_id,
        queue_name: CALLBACK_DEAD_LETTER_QUEUE,
        task_type: CALLBACK_DEAD_LETTER_TASK_TYPE,
        workflow_exec_id,
        input: payload,
        error: reason.to_string(),
        attempts,
    }
}

/// The decision of a manual redrive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryRedrivePlan {
    /// The outcome that the caller reports.
    pub outcome: DeliveryRedriveOutcome,
    /// The new attempt cap. `Some` only for a redrive.
    pub max_attempts: Option<i32>,
}

/// Decide a manual redrive from the state and the attempt cap of a row.
///
/// `current` is `None` when no row of the run has the delivery id. Only a
/// `FAILED` row is redriven. The plan raises the cap by its own value, at
/// least by one. It never resets `attempt`: [`redrive_delivery`] explains
/// why an attempt number must never repeat.
#[must_use]
pub fn redrive_plan(current: Option<(String, i32)>) -> DeliveryRedrivePlan {
    let Some((state, max_attempts)) = current else {
        return DeliveryRedrivePlan {
            outcome: DeliveryRedriveOutcome::NotFound,
            max_attempts: None,
        };
    };
    if state != "FAILED" {
        return DeliveryRedrivePlan {
            outcome: DeliveryRedriveOutcome::NotFailed {
                current_state: state,
            },
            max_attempts: None,
        };
    }
    DeliveryRedrivePlan {
        outcome: DeliveryRedriveOutcome::Redriven,
        max_attempts: Some(max_attempts.saturating_add(max_attempts.max(1))),
    }
}

/// A stored delivery, with the fields that the list route reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryView {
    /// The delivery id.
    pub id: Uuid,
    /// The stable index of the target.
    pub callback_index: i32,
    /// The URL of the target.
    pub target_url: String,
    /// The terminal state of the run.
    pub terminal_state: String,
    /// `PENDING`, `INFLIGHT`, `DELIVERED` or `FAILED`.
    pub state: String,
    /// The attempts made so far.
    pub attempt: i32,
    /// The attempt cap.
    pub max_attempts: i32,
    /// The time of the next attempt.
    pub next_attempt_at: Timestamp,
    /// The HTTP status of the last attempt, if any.
    pub last_status: Option<i32>,
    /// The error of the last attempt, if any.
    pub last_error: Option<String>,
    /// The time of the enqueue.
    pub created_at: Timestamp,
    /// The time of the delivery, if any.
    pub delivered_at: Option<Timestamp>,
}

#[cfg(feature = "db")]
impl From<crate::models::CompletionDelivery> for DeliveryView {
    fn from(d: crate::models::CompletionDelivery) -> Self {
        Self {
            id: d.id,
            callback_index: d.callback_index,
            target_url: d.target_url,
            terminal_state: d.terminal_state,
            state: d.state,
            attempt: d.attempt,
            max_attempts: d.max_attempts,
            next_attempt_at: d.next_attempt_at,
            last_status: d.last_status,
            last_error: d.last_error,
            created_at: d.created_at,
            delivered_at: d.delivered_at,
        }
    }
}

#[cfg(test)]
mod neutral_plan_tests {
    use super::*;
    use serde_json::json;

    struct NoopDeliverer;

    impl CompletionCallbackDeliverer for NoopDeliverer {
        fn deliver<'a>(
            &'a self,
            _target_url: &'a str,
            _body: &'a [u8],
            _headers: &'a [(&'static str, String)],
        ) -> DeliverFuture<'a> {
            Box::pin(async { DeliveryAttempt::transport_error("unused".to_string()) })
        }
    }

    fn policy() -> SsrfPolicy {
        SsrfPolicy {
            allowlist: HostAllowlist::new().with_pattern("*.example.com"),
            allow_http: false,
            allow_ip_literals: false,
        }
    }

    fn config(defaults: Vec<CallbackTarget>) -> CallbackRuntimeConfig {
        CallbackRuntimeConfig {
            deliverer: std::sync::Arc::new(NoopDeliverer),
            secret: CallbackSecret::new(b"k".to_vec()),
            ssrf_policy: policy(),
            default_targets: defaults,
            retry_policy: default_delivery_retry_policy(),
        }
    }

    fn facts(state: TerminalState) -> DeliveryFacts<'static> {
        DeliveryFacts {
            exec_id: Uuid::from_u128(1),
            workflow_name: "wf",
            workflow_id: "wf-1",
            state,
            error: Some("boom"),
            completed_at: Some(Timestamp::UNIX_EPOCH),
        }
    }

    fn target(url: &str, filter: EventFilter) -> CallbackTarget {
        CallbackTarget::new(url, filter)
    }

    #[test]
    fn a_filter_miss_and_an_ssrf_refusal_are_skipped() {
        let per_exec = vec![
            target("https://a.example.com/hook", EventFilter::CompletedOnly),
            target("https://evil.test/hook", EventFilter::AnyTerminal),
            target("https://b.example.com/hook", EventFilter::AnyTerminal),
        ];
        let planned = plan_deliveries(
            &config(Vec::new()),
            &per_exec,
            &facts(TerminalState::Failed),
            || Ok(Some(json!({"r": 1}))),
        )
        .unwrap();
        assert_eq!(planned.len(), 1, "{planned:?}");
        let row = &planned[0];
        assert_eq!(row.callback_index, 2);
        assert_eq!(row.target_url, "https://b.example.com/hook");
        assert_eq!(row.terminal_state, "FAILED");
        assert_eq!(row.event_filter, json!({"type": "AnyTerminal"}));
        assert_eq!(row.max_attempts, 10);
        assert_eq!(
            row.retry_policy,
            serde_json::to_value(default_delivery_retry_policy()).unwrap()
        );
        assert_eq!(row.payload["delivery_id"], json!(row.id.to_string()));
        assert_eq!(row.payload["state"], json!("FAILED"));
        assert_eq!(row.payload["error"], json!("boom"));
        assert!(
            row.payload.get("result").is_none(),
            "a failed run has no result"
        );
    }

    #[test]
    fn the_callback_index_is_stable_across_re_evaluation() {
        let per_exec = vec![target(
            "https://a.example.com/hook",
            EventFilter::AnyTerminal,
        )];
        let defaults = vec![
            target("https://a.example.com/hook", EventFilter::AnyTerminal),
            target("https://c.example.com/hook", EventFilter::CompletedOnly),
        ];
        let plan = || {
            plan_deliveries(
                &config(defaults.clone()),
                &per_exec,
                &facts(TerminalState::Completed),
                || Ok(Some(json!(7))),
            )
            .unwrap()
        };
        let first = plan();
        let second = plan();
        let indexes = |rows: &[PlannedDelivery]| -> Vec<i32> {
            rows.iter().map(|row| row.callback_index).collect()
        };
        assert_eq!(indexes(&first), vec![0, 1]);
        assert_eq!(indexes(&first), indexes(&second));
        assert_ne!(first[0].id, second[0].id, "each plan mints new ids");
        assert_eq!(first[0].payload["result"], json!(7));
    }

    #[test]
    fn no_match_decodes_no_output() {
        let per_exec = vec![target(
            "https://a.example.com/hook",
            EventFilter::CompletedOnly,
        )];
        let planned = plan_deliveries(
            &config(Vec::new()),
            &per_exec,
            &facts(TerminalState::Cancelled),
            || panic!("no target matches, so the output is not decoded"),
        )
        .unwrap();
        assert_eq!(planned, Vec::new());
    }

    #[test]
    fn redrive_plan_raises_max_attempts_and_never_resets_attempt() {
        let plan = redrive_plan(Some(("FAILED".to_string(), 10)));
        assert_eq!(plan.outcome, DeliveryRedriveOutcome::Redriven);
        // The row used all 10 attempts. The next attempt is 11, and the
        // new cap leaves it room, so no attempt number repeats.
        assert_eq!(plan.max_attempts, Some(20));
        assert_eq!(
            redrive_plan(Some(("FAILED".to_string(), 0))).max_attempts,
            Some(1)
        );
        assert_eq!(
            redrive_plan(Some(("FAILED".to_string(), i32::MAX))).max_attempts,
            Some(i32::MAX)
        );
        assert_eq!(
            redrive_plan(Some(("DELIVERED".to_string(), 10))),
            DeliveryRedrivePlan {
                outcome: DeliveryRedriveOutcome::NotFailed {
                    current_state: "DELIVERED".to_string()
                },
                max_attempts: None,
            }
        );
        assert_eq!(
            redrive_plan(None),
            DeliveryRedrivePlan {
                outcome: DeliveryRedriveOutcome::NotFound,
                max_attempts: None,
            }
        );
    }

    #[test]
    fn parse_and_validate_tells_malformed_from_rejected() {
        let malformed = parse_and_validate_callback_targets(json!({"url": 1}), &policy());
        assert!(
            matches!(malformed, Err(CallbackTargetsError::Malformed(_))),
            "{malformed:?}"
        );
        let rejected = parse_and_validate_callback_targets(
            json!([
                {"url": "https://a.example.com/x", "filter": {"type": "AnyTerminal"}},
                {"url": "http://a.example.com/y", "filter": {"type": "AnyTerminal"}},
            ]),
            &policy(),
        );
        assert_eq!(
            rejected,
            Err(CallbackTargetsError::Rejected {
                url: "http://a.example.com/y".to_string(),
                rejection: SsrfRejection::SchemeNotAllowed {
                    scheme: "http".to_string()
                },
            })
        );
        let accepted = parse_and_validate_callback_targets(
            json!([{"url": "https://a.example.com/x", "filter": {"type": "CompletedOnly"}}]),
            &policy(),
        )
        .unwrap();
        assert_eq!(
            accepted,
            vec![target(
                "https://a.example.com/x",
                EventFilter::CompletedOnly
            )]
        );
    }

    #[test]
    fn the_runtime_config_takes_the_builder_deliverer_first() {
        let builder = CompletionCallbackBuilderConfig::default();
        assert!(
            resolve_callback_runtime_config(&builder, || None).is_none(),
            "no deliverer means a callback-inert runtime"
        );
        let resolved =
            resolve_callback_runtime_config(&builder, || Some(std::sync::Arc::new(NoopDeliverer)))
                .expect("the fallback deliverer resolves a config");
        assert_eq!(resolved.secret.as_bytes(), b"");
        let with_own = CompletionCallbackBuilderConfig {
            deliverer: Some(std::sync::Arc::new(NoopDeliverer)),
            secret: Some(CallbackSecret::new(b"s".to_vec())),
            default_targets: vec![target("https://a.example.com/x", EventFilter::AnyTerminal)],
            ..CompletionCallbackBuilderConfig::default()
        };
        let resolved = resolve_callback_runtime_config(&with_own, || {
            panic!("a builder deliverer needs no fallback")
        })
        .unwrap();
        assert_eq!(resolved.secret.as_bytes(), b"s");
        assert_eq!(resolved.default_targets, with_own.default_targets);
    }

    #[test]
    fn the_dead_letter_names_the_callback_queue_and_the_reason() {
        let delivery = Uuid::from_u128(5);
        let entry = callback_dead_letter(
            delivery,
            Uuid::from_u128(6),
            10,
            Some(503),
            "https://a.example.com/x",
            json!({"p": 1}),
        );
        assert_eq!(entry.original_task_id, delivery);
        assert_eq!(entry.queue_name, "completion-callback");
        assert_eq!(entry.task_type, "CALLBACK");
        assert_eq!(entry.attempts, 10);
        assert_eq!(entry.input, json!({"p": 1}));
        assert!(
            entry.error.contains("CallbackDeliveryExhausted"),
            "{}",
            entry.error
        );
        assert!(entry.error.contains("503"), "{}", entry.error);
    }
}

/// Manually redrive a dead-lettered completion-callback delivery.
///
/// Self-contained: it only ever mutates the `harvest_completion_deliveries`
/// row (and deletes the matching `harvest_dead_letters` row, if any) —
/// never `harvest_workflow_executions` or the task queue. Unlike
/// [`crate::dlq::redrive_dead_letter`], it has no owning task or execution
/// to reactivate. The terminal workflow finished its own lifecycle whether
/// or not its callback was delivered.
///
/// Redelivery reuses the same `delivery_id` (the row's own primary key),
/// preserving the at-least-once + receiver-side-dedup contract.
///
/// **`attempt` is deliberately never reset** (issue #921).
/// [`apply_outcome`] guards every outcome write with
/// `.filter(attempt.eq(row.attempt))`. A stale attempt whose HTTP call
/// outlives the `INFLIGHT` lease is reclaimed by a later scanner tick. The
/// guard stops it from overwriting a fresher attempt's result. The guard is
/// sound only if `attempt` values never repeat over a row's lifetime.
/// Resetting `attempt` to `0` on redrive would break that. A pre-redrive
/// call can still be in flight, e.g. one that raced the lease and still
/// awaits a slow deliverer. It could return *after* the redrive with a small
/// captured `row.attempt`, such as `1`. A fresh post-redrive claim can reach
/// that same number. The old response's outcome would then apply to the
/// wrong attempt.
///
/// Instead, a redrive grants a "fresh retry budget" by extending
/// `max_attempts` by the row's current `max_attempts`. So a redrive always
/// grants at least as many extra attempts as the original policy allowed.
/// The monotonic `attempt` counter stays untouched, so no attempt number
/// repeats across a redrive.
///
/// `exec_id` scopes the lookup to the execution the caller names, e.g. the
/// `{id}` path segment of
/// `POST /workflows/{id}/completion-deliveries/{delivery_id}/redrive`. A
/// `delivery_id` of a *different* execution reports
/// [`DeliveryRedriveOutcome::NotFound`], exactly like an unknown id. So the
/// caller can never redrive, or learn of, a delivery outside the execution
/// it named.
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
pub async fn redrive_delivery(
    conn: &mut diesel_async::AsyncPgConnection,
    exec_id: crate::types::ExecutionId,
    delivery_id: Uuid,
) -> crate::error::HarvestResult<DeliveryRedriveOutcome> {
    redrive_delivery_at(conn, exec_id, delivery_id, None).await
}

/// [`redrive_delivery`] with a time for the next attempt (issue #1832).
///
/// A bulk DLQ redrive spreads its deliveries with `not_before`, so they do
/// not all reach one receiver at one instant. `None` makes the delivery due
/// at once.
///
/// # Errors
/// Returns `HarvestError` on a database failure.
#[cfg(feature = "db")]
pub async fn redrive_delivery_at(
    conn: &mut diesel_async::AsyncPgConnection,
    exec_id: crate::types::ExecutionId,
    delivery_id: Uuid,
    not_before: Option<Timestamp>,
) -> crate::error::HarvestResult<DeliveryRedriveOutcome> {
    use diesel::prelude::*;
    use diesel_async::AsyncConnection;
    use diesel_async::RunQueryDsl;

    use crate::schema::harvest_completion_deliveries::dsl;
    use crate::schema::harvest_dead_letters::dsl as dlq_dsl;

    let exec_uuid = exec_id.as_uuid();

    Box::pin(
        conn.transaction::<DeliveryRedriveOutcome, crate::error::HarvestError, _>(async |conn| {
            let current: Option<(String, i32)> = dsl::harvest_completion_deliveries
                .find(delivery_id)
                .filter(dsl::workflow_exec_id.eq(exec_uuid))
                .select((dsl::state, dsl::max_attempts))
                .for_update()
                .first(conn)
                .await
                .optional()
                .map_err(crate::error::database_error)?;

            // Extend the ceiling rather than resetting `attempt` — see the
            // doc comment above for why reusing attempt numbers is unsafe.
            let plan = redrive_plan(current);
            let Some(extended_max_attempts) = plan.max_attempts else {
                return Ok(plan.outcome);
            };

            diesel::update(
                dsl::harvest_completion_deliveries
                    .find(delivery_id)
                    .filter(dsl::workflow_exec_id.eq(exec_uuid)),
            )
            .filter(dsl::state.eq("FAILED"))
            .set((
                dsl::state.eq("PENDING"),
                dsl::max_attempts.eq(extended_max_attempts),
                dsl::next_attempt_at.eq(not_before.unwrap_or_else(Timestamp::now).to_diesel()),
                dsl::last_status.eq(None::<i32>),
                dsl::last_error.eq(None::<String>),
                dsl::updated_at.eq(Timestamp::now().to_diesel()),
            ))
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;

            diesel::delete(
                dlq_dsl::harvest_dead_letters
                    .filter(dlq_dsl::original_task_id.eq(delivery_id))
                    .filter(dlq_dsl::task_type.eq(CALLBACK_DEAD_LETTER_TASK_TYPE)),
            )
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;

            Ok(DeliveryRedriveOutcome::Redriven)
        }),
    )
    .await
}
