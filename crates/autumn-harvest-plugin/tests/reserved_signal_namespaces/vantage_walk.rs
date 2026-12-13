//! The route walk of the Vantage dashboard (issue #2972).
//!
//! Vantage has no route catalog. So the walk reads the forms of the
//! workflow detail page, as an admin sees it. A form carries a signal name
//! when it has a `signal_name` field. Each of its actions is a Vantage
//! route, including each `formaction` of a submit button.
//!
//! - The generic signal form refuses each reserved name. It renders the
//!   refusal and sends nothing.
//! - Each answer action takes the names of its own kind only.
//!
//! A new action that carries a signal name fails the walk until it gets a
//! case here.

use super::*;

use std::collections::BTreeSet;

use autumn_harvest::audit::{OP_WORKFLOW_AGENT_ANSWER, SOURCE_UI};

/// The value of each `name="..."` attribute in `html`.
fn attribute_values(html: &str, name: &str) -> Vec<String> {
    let needle = format!(r#"{name}=""#);
    html.match_indices(&needle)
        .filter(|(at, _)| {
            // `action` must not match the tail of `formaction`.
            html[..*at]
                .chars()
                .next_back()
                .is_none_or(char::is_whitespace)
        })
        .filter_map(|(at, _)| {
            let rest = &html[at + needle.len()..];
            rest.find('"').map(|end| rest[..end].to_string())
        })
        .collect()
}

/// Each action of a detail page form that has a `signal_name` field.
fn signal_actions(html: &str) -> BTreeSet<String> {
    let mut actions = BTreeSet::new();
    for form in html.split("<form").skip(1) {
        let form = form.split("</form>").next().unwrap_or_default();
        if !form.contains(r#"name="signal_name""#) {
            continue;
        }
        actions.extend(attribute_values(form, "action"));
        actions.extend(attribute_values(form, "formaction"));
    }
    actions
}

/// A form body: each byte outside the unreserved set is percent-encoded.
pub fn form_body(fields: &[(&str, &str)]) -> String {
    fields
        .iter()
        .map(|(key, value)| {
            let encoded: String = value
                .bytes()
                .map(|byte| {
                    if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) {
                        char::from(byte).to_string()
                    } else {
                        format!("%{byte:02X}")
                    }
                })
                .collect();
            format!("{key}={encoded}")
        })
        .collect::<Vec<_>>()
        .join("&")
}

impl Fixture {
    /// Send one Vantage request as an admin session.
    async fn ui(&self, method: &str, uri: &str, body: String) -> (StatusCode, String) {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/x-www-form-urlencoded")
            .header("sec-fetch-site", "same-origin")
            .header(ADMIN_SESSION_HEADER, "1")
            .header("x-harvest-actor", "vantage-walk")
            .body(Body::from(body))
            .expect("request");
        let response = self
            .ui_app
            .clone()
            .oneshot(request)
            .await
            .expect("response");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        (status, String::from_utf8_lossy(&bytes).to_string())
    }
}

/// Each Vantage form action that carries a signal name refuses each
/// reserved name, or takes the names of its own answer kind only.
#[tokio::test]
async fn each_vantage_form_that_carries_a_signal_name_refuses_a_reserved_name() {
    let fixture = Fixture::new().await;
    let exec_id = fixture.seed_run(SWS_WORKFLOW, "walk-ui", "RUNNING").await;
    let exec = exec_id.to_string();

    let (status, html) = fixture
        .ui("GET", &format!("/workflows/{exec}"), String::new())
        .await;
    assert_eq!(status, StatusCode::OK, "{html}");
    let actions = signal_actions(&html);
    let signal_action = format!("{exec}/signal");
    let answer_actions: Vec<(String, AnswerKind)> = AnswerKind::ALL
        .into_iter()
        .map(|kind| {
            (
                format!("{exec}/agent-answers/{}", kind.route_segment()),
                kind,
            )
        })
        .collect();
    let known: BTreeSet<String> = std::iter::once(signal_action.clone())
        .chain(answer_actions.iter().map(|(action, _)| action.clone()))
        .collect();
    assert_eq!(
        actions, known,
        "each Vantage action that carries a signal name needs a case in this walk"
    );

    // The page sits at `/workflows/{exec}`, so an action resolves under
    // `/workflows/`.
    for prefix in RESERVED_SIGNAL_PREFIXES {
        let name = format!("{prefix}0:0:c1");
        let body = form_body(&[
            ("signal_name", &name),
            ("payload", r#"{"verdict":"approve"}"#),
        ]);
        let (status, html) = fixture
            .ui("POST", &format!("/workflows/{signal_action}"), body)
            .await;
        assert_eq!(status, StatusCode::OK, "{name}: {html}");
        assert!(
            html.contains("a generic signal route never delivers one"),
            "{name}: the page shows the refusal: {html}"
        );
    }
    assert_eq!(
        fixture.signal_rows(exec_id).await,
        0,
        "the signal form sends no reserved name"
    );
    let refused = fixture
        .failed_rows("vantage-walk")
        .await
        .into_iter()
        .filter(|row| {
            row.source == SOURCE_UI
                && row.error_summary.as_deref() == Some(RESERVED_SIGNAL_NAMESPACE)
        })
        .count();
    assert_eq!(refused, RESERVED_SIGNAL_PREFIXES.len());

    let mut delivered = 0;
    for (action, kind) in &answer_actions {
        let payload = match kind {
            AnswerKind::Approval => r#"{"verdict":"approve"}"#,
            AnswerKind::Authorization => r#"{"outcome":"connected"}"#,
            AnswerKind::Demotion => r#"{"target":{"kind":"native","tool":"send","violations":1}}"#,
            AnswerKind::Reconcile => r#"{"verdict":"landed"}"#,
            AnswerKind::Undo => "{}",
        };
        for (n, prefix) in RESERVED_SIGNAL_PREFIXES.into_iter().enumerate() {
            let name = format!("{prefix}{n}:0:c1");
            let body = form_body(&[("signal_name", &name), ("payload", payload)]);
            let (status, html) = fixture
                .ui("POST", &format!("/workflows/{action}"), body)
                .await;
            if kind.accepts(&name) {
                assert_eq!(status, StatusCode::SEE_OTHER, "{action} {name}: {html}");
                delivered += 1;
            } else {
                assert_eq!(status, StatusCode::OK, "{action} {name}: {html}");
                assert!(html.contains("answer route accepts only"), "{html}");
            }
        }
    }
    let accepted: usize = AnswerKind::ALL
        .iter()
        .map(|kind| kind.accepted_prefixes().len())
        .sum();
    assert_eq!(delivered, accepted);
    assert_eq!(
        usize::try_from(fixture.signal_rows(exec_id).await).expect("a count"),
        accepted,
        "only the answer actions deliver"
    );
    let answers = fixture.rows("vantage-walk", OP_WORKFLOW_AGENT_ANSWER).await;
    assert_eq!(
        answers.len(),
        RESERVED_SIGNAL_PREFIXES.len() * answer_actions.len(),
        "each answer request writes one row"
    );
    assert!(
        answers.iter().all(|row| row.source == SOURCE_UI),
        "{answers:?}"
    );
}
