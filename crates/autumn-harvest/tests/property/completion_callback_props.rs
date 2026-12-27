//! Property tests for [`autumn_harvest::completion_callback::validate_target_url`]
//! SSRF guarding (Tier B target 10).
//!
//! Contract under test:
//! - a non-routable IP-literal target is **never** accepted. That covers
//!   loopback, private, link-local, CGNAT, ULA, unspecified, multicast and
//!   broadcast. It holds even under the maximally permissive policy
//!   (`allow_ip_literals = true`, `allow_http = true`);
//! - `validate_target_url` is total (never panics) on arbitrary input.
//! - `plan_deliveries` plans a row only for a target that matches the state
//!   and passes the live policy. Its `callback_index` is the place of the
//!   target in the full union, so a second plan gives the same indexes.

use autumn_harvest::completion_callback::{
    CallbackRuntimeConfig, CallbackSecret, CallbackTarget, CompletionCallbackDeliverer,
    DeliverFuture, DeliveryAttempt, DeliveryFacts, EventFilter, HostAllowlist, SsrfPolicy,
    TerminalState, default_delivery_retry_policy, plan_deliveries, resolve_all_targets,
    validate_target_url,
};
use proptest::prelude::*;

use super::prop_config::config;

/// The most permissive policy that still enforces IP-literal routability. If a
/// URL is rejected under *this* policy, it is rejected under every policy.
fn permissive_policy() -> SsrfPolicy {
    SsrfPolicy::new(HostAllowlist::new())
        .with_allow_ip_literals(true)
        .with_allow_http(true)
}

/// Strategy producing a URL string whose host is a guaranteed-non-routable
/// IPv4 literal. It excludes `0.x.y.z` other than `0.0.0.0` on purpose. Only
/// `0.0.0.0` is `is_unspecified`, so the guard does not block a general
/// `0.a.b.c`.
fn internal_ipv4_url() -> impl Strategy<Value = String> {
    let octet = 0u8..=255;
    prop_oneof![
        (octet.clone(), octet.clone(), octet.clone())
            .prop_map(|(a, b, c)| format!("127.{a}.{b}.{c}")),
        (octet.clone(), octet.clone(), octet.clone())
            .prop_map(|(a, b, c)| format!("10.{a}.{b}.{c}")),
        (16u8..=31, octet.clone(), octet.clone()).prop_map(|(a, b, c)| format!("172.{a}.{b}.{c}")),
        (octet.clone(), octet.clone()).prop_map(|(b, c)| format!("192.168.{b}.{c}")),
        (octet.clone(), octet.clone()).prop_map(|(b, c)| format!("169.254.{b}.{c}")),
        (64u8..=127, octet.clone(), octet.clone()).prop_map(|(a, b, c)| format!("100.{a}.{b}.{c}")),
        Just("0.0.0.0".to_string()),
        Just("255.255.255.255".to_string()),
        (224u8..=239, octet.clone(), octet.clone(), octet)
            .prop_map(|(a, b, c, d)| format!("{a}.{b}.{c}.{d}")),
    ]
    .prop_map(|ip| format!("https://{ip}/callback"))
}

/// Strategy producing a URL string whose host is a non-routable IPv6 literal.
fn internal_ipv6_url() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("::1".to_string()),
        Just("::".to_string()),
        any::<u16>().prop_map(|n| format!("fc00::{n:x}")),
        any::<u16>().prop_map(|n| format!("fd00::{n:x}")),
        any::<u16>().prop_map(|n| format!("fe80::{n:x}")),
    ]
    .prop_map(|ip| format!("https://[{ip}]/callback"))
}

proptest! {
    #![proptest_config(config())]

    /// Internal IPv4 targets are never accepted, even by the permissive policy.
    #[test]
    fn internal_ipv4_never_validates(url in internal_ipv4_url()) {
        let policy = permissive_policy();
        prop_assert!(
            validate_target_url(&url, &policy).is_err(),
            "internal IPv4 URL was accepted: {url}"
        );
    }

    /// Internal IPv6 targets are never accepted, even by the permissive policy.
    #[test]
    fn internal_ipv6_never_validates(url in internal_ipv6_url()) {
        let policy = permissive_policy();
        prop_assert!(
            validate_target_url(&url, &policy).is_err(),
            "internal IPv6 URL was accepted: {url}"
        );
    }

    /// Total function: never panics on arbitrary input.
    #[test]
    fn validate_is_total(s in any::<String>()) {
        let policy = permissive_policy();
        let _ = validate_target_url(&s, &policy);
    }
}

/// A deliverer that the plan never calls.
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

/// Each terminal state.
fn terminal_state() -> impl Strategy<Value = TerminalState> {
    prop_oneof![
        Just(TerminalState::Completed),
        Just(TerminalState::Failed),
        Just(TerminalState::Cancelled),
        Just(TerminalState::TimedOut),
        Just(TerminalState::Terminated),
    ]
}

/// A target with a host that the allowlist may refuse.
fn target() -> impl Strategy<Value = CallbackTarget> {
    let filter = prop_oneof![
        Just(EventFilter::CompletedOnly),
        Just(EventFilter::AnyTerminal),
        proptest::collection::vec(terminal_state(), 0..3).prop_map(EventFilter::States),
    ];
    (prop_oneof![Just("ok"), Just("bad")], "[a-c]{1,2}", filter).prop_map(|(zone, path, filter)| {
        CallbackTarget::new(format!("https://{zone}.example.com/{path}"), filter)
    })
}

proptest! {
    #![proptest_config(config())]

    /// Each planned row matches the state and passes the policy, and a
    /// second plan gives the same indexes.
    #[test]
    fn plan_deliveries_keeps_the_stable_index(
        per_exec in proptest::collection::vec(target(), 0..4),
        defaults in proptest::collection::vec(target(), 0..3),
        state in terminal_state(),
    ) {
        let config = CallbackRuntimeConfig {
            deliverer: std::sync::Arc::new(NoopDeliverer),
            secret: CallbackSecret::new(b"k".to_vec()),
            ssrf_policy: SsrfPolicy::new(HostAllowlist::new().with_pattern("ok.example.com")),
            default_targets: defaults.clone(),
            retry_policy: default_delivery_retry_policy(),
        };
        let facts = DeliveryFacts {
            exec_id: uuid::Uuid::from_u128(1),
            workflow_name: "wf",
            workflow_id: "wf-1",
            state,
            error: None,
            completed_at: None,
        };
        let first = plan_deliveries(&config, &per_exec, &facts, || Ok(None)).unwrap();
        let second = plan_deliveries(&config, &per_exec, &facts, || Ok(None)).unwrap();
        let all = resolve_all_targets(&per_exec, &defaults);
        let expected: Vec<i32> = all
            .iter()
            .enumerate()
            .filter(|(_, t)| t.filter.matches(state) && validate_target_url(&t.url, &config.ssrf_policy).is_ok())
            .map(|(i, _)| i32::try_from(i).unwrap())
            .collect();
        let indexes = |rows: &[autumn_harvest::completion_callback::PlannedDelivery]| -> Vec<i32> {
            rows.iter().map(|row| row.callback_index).collect()
        };
        prop_assert_eq!(indexes(&first), indexes(&second));
        prop_assert_eq!(indexes(&first), expected);
        for row in &first {
            let index = usize::try_from(row.callback_index).unwrap();
            prop_assert_eq!(&row.target_url, &all[index].url);
        }
    }
}
