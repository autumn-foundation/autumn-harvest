//! The `IfPresent` rule over its input space (V19, issue #3042).

use serde_json::json;

use super::kernel::{
    Compensation, Lookup, Provenance, Verdict, if_present, kept_verdict, key_proved, readback_due,
    strong_lookup,
};
use super::presence::{Against, Checked, check, lookup};
use super::{
    Absence, Classified, Fence, Inverse, KeyPlacement, Precondition, Presence, Reconciled,
    Reversibility, TargetRef, UndoToken,
};

const KEY: &str = "ah1f-forward";

const LOOKUPS: [Lookup; 3] = [Lookup::None, Lookup::Eventual, Lookup::Strong];
const VERDICTS: [Verdict; 3] = [Verdict::Landed, Verdict::NotLanded, Verdict::Unknowable];
const PROVENANCES: [Provenance; 3] = [Provenance::None, Provenance::KeyName, Provenance::KeyStamp];
const STATUSES: [Compensation; 13] = [
    Compensation::Restored,
    Compensation::AlreadyRestored,
    Compensation::Fenced,
    Compensation::NotLanded,
    Compensation::Expired,
    Compensation::Conflict,
    Compensation::Erased,
    Compensation::NeedsAuthorization,
    Compensation::Refused,
    Compensation::RefusedOpen,
    Compensation::Unsupported,
    Compensation::InDoubt,
    Compensation::Unknown,
];

fn token(key: &str) -> UndoToken {
    let target = TargetRef::new("obj:1").expect("a short target");
    UndoToken::new(key, target, Inverse::Discard)
        .with_post_version("3")
        .with_fence(Fence::KeyedCreate)
}

fn capture(precondition: Precondition) -> Classified {
    let target = TargetRef::new("obj:1").expect("a short target");
    Classified::new(Reversibility::Clean, target).with_precondition(precondition)
}

fn against(placement: Option<KeyPlacement>, capture: Option<&Classified>) -> Against<'_> {
    Against {
        placement,
        capture,
        forward_key: KEY,
        wants_token: true,
    }
}

const STRONG: Option<KeyPlacement> = Some(KeyPlacement::ClientAssignedName);
const EVENTUAL: Option<KeyPlacement> = Some(KeyPlacement::Metadata {
    strongly_consistent: false,
});

fn kept(checked: &Checked) -> Option<&UndoToken> {
    match checked {
        Checked::Landed { undo, .. } => undo.as_deref(),
        Checked::NotLanded | Checked::Unknowable { .. } => None,
    }
}

/// Issue #3042 (V19). Only a strong lookup at the pre-call state keeps
/// `NotLanded`, and no input lifts a verdict to `Landed`.
#[test]
fn kept_verdict_over_its_whole_input_space() {
    for lookup in LOOKUPS {
        for verdict in VERDICTS {
            for at_v0 in [false, true] {
                let kept = kept_verdict(lookup, verdict, at_v0);
                let expected = match verdict {
                    Verdict::Landed => Verdict::Landed,
                    Verdict::NotLanded if lookup == Lookup::Strong && at_v0 => Verdict::NotLanded,
                    Verdict::NotLanded | Verdict::Unknowable => Verdict::Unknowable,
                };
                assert_eq!(kept, expected, "{lookup:?} {verdict:?} {at_v0}");
            }
        }
    }
}

/// Issue #3042 (V19). The token of a reconcile compensates only on a proof
/// by key, a strong lookup and a `Landed`.
#[test]
fn if_present_over_its_whole_input_space() {
    for lookup in LOOKUPS {
        for verdict in VERDICTS {
            for proved in [false, true] {
                let expected = strong_lookup(lookup) && proved && verdict == Verdict::Landed;
                assert_eq!(if_present(lookup, verdict, proved), expected);
            }
        }
    }
    for provenance in PROVENANCES {
        for name in [false, true] {
            for stamp in [false, true] {
                let expected = match provenance {
                    Provenance::None => false,
                    Provenance::KeyName => name,
                    Provenance::KeyStamp => stamp,
                };
                assert_eq!(key_proved(provenance, name, stamp), expected);
            }
        }
    }
}

/// Issue #3042. Only a `NotLanded` of a token with no remote fence
/// schedules a readback.
#[test]
fn only_an_unfenced_not_landed_schedules_a_readback() {
    for status in STATUSES {
        for fenced in [false, true] {
            let expected = status == Compensation::NotLanded && !fenced;
            assert_eq!(
                readback_due(status, fenced),
                expected,
                "{status:?} {fenced}"
            );
        }
    }
}

/// Issue #3042. Each placement maps to its lookup. An unknown kind decodes
/// to the catch-all, which reads as no placement.
#[test]
fn each_placement_maps_to_its_lookup() {
    let cases = [
        (Some(KeyPlacement::ClientAssignedName), Lookup::Strong),
        (Some(KeyPlacement::RemoteKeyLookup), Lookup::Strong),
        (
            Some(KeyPlacement::Metadata {
                strongly_consistent: true,
            }),
            Lookup::Strong,
        ),
        (EVENTUAL, Lookup::Eventual),
        (Some(KeyPlacement::Unknown), Lookup::None),
        (None, Lookup::None),
    ];
    for (placement, expected) in cases {
        assert_eq!(lookup(placement), expected, "{placement:?}");
    }
    let decoded: KeyPlacement =
        serde_json::from_value(json!({"kind": "future_placement"})).expect("decodes");
    assert_eq!(decoded, KeyPlacement::Unknown);
    let metadata = KeyPlacement::Metadata {
        strongly_consistent: true,
    };
    let encoded = serde_json::to_value(metadata).expect("encodes");
    assert_eq!(
        encoded,
        json!({"kind": "metadata", "strongly_consistent": true})
    );
}

/// Issue #3042. A key name or a key stamp at the post-call version proves
/// presence. A name without the key, a stamp of another key or version,
/// and no proof keep no token.
#[test]
fn a_landed_token_stays_only_on_a_proof_by_key() {
    let landed = |presence: Option<Presence>| {
        let result = Reconciled::landed(json!("ok")).with_undo(token(KEY));
        let result = match presence {
            Some(presence) => result.with_presence(presence),
            None => result,
        };
        check(result, against(STRONG, None))
    };
    let named = format!("objects/{KEY}");
    assert!(kept(&landed(Some(Presence::key_name(named)))).is_some());
    assert!(kept(&landed(Some(Presence::key_stamp(KEY, "3")))).is_some());
    assert!(kept(&landed(Some(Presence::key_name("objects/similar")))).is_none());
    assert!(kept(&landed(Some(Presence::key_stamp("ah1f-other", "3")))).is_none());
    assert!(kept(&landed(Some(Presence::key_stamp(KEY, "2")))).is_none());
    assert!(kept(&landed(None)).is_none());
}

/// Issue #3042 (#3011). A token with a wrong key, an unknown version or an
/// invalid target is refused. So is a token of a call that may keep none,
/// and a token under a lookup that is not strong. The output stays.
#[test]
fn a_reconcile_token_that_breaks_a_rule_is_refused() {
    let proof = || Presence::key_stamp(KEY, "3");
    let wrong = Reconciled::landed(json!("ok"))
        .with_undo(token("ah1f-another-call"))
        .with_presence(proof());
    let checked = check(wrong, against(STRONG, None));
    assert_eq!(
        checked,
        Checked::Landed {
            output: json!("ok"),
            undo: None
        }
    );
    let unsupported: UndoToken =
        serde_json::from_value(json!({"v": 9, "key": KEY, "post_version": "3"})).expect("decodes");
    let result = Reconciled::landed(json!("ok"))
        .with_undo(unsupported)
        .with_presence(proof());
    assert!(kept(&check(result, against(STRONG, None))).is_none());
    let long: UndoToken = serde_json::from_value(
        json!({"v": 1, "key": KEY, "post_version": "3", "target": "x".repeat(600)}),
    )
    .expect("decodes");
    let result = Reconciled::landed(json!("ok"))
        .with_undo(long)
        .with_presence(proof());
    assert!(kept(&check(result, against(STRONG, None))).is_none());
    for placement in [None, EVENTUAL] {
        let result = Reconciled::landed(json!("ok"))
            .with_undo(token(KEY))
            .with_presence(proof());
        assert!(kept(&check(result, against(placement, None))).is_none());
    }
    let result = Reconciled::landed(json!("ok"))
        .with_undo(token(KEY))
        .with_presence(proof());
    let no_intent = Against {
        wants_token: false,
        ..against(STRONG, None)
    };
    assert!(kept(&check(result, no_intent)).is_none());
}

/// Issue #3042 (R7, M4). A `NotLanded` stays only under a strong lookup at
/// the pre-call state of the capture. An eventually consistent placement
/// gives `Unknowable`, never `NotLanded`.
#[test]
fn a_not_landed_needs_a_strong_lookup_at_the_pre_call_state() {
    let versioned = capture(Precondition::IfMatch {
        version: "4".to_owned(),
    });
    let named = capture(Precondition::IfAbsent {
        name: KEY.to_owned(),
    });
    let not_landed = |absence: Option<Absence>| {
        absence.map_or_else(Reconciled::not_landed, |absence| {
            Reconciled::not_landed().with_absence(absence)
        })
    };
    let at = |version: &str| Some(Absence::at_version(version));
    let cases = [
        (STRONG, Some(&versioned), at("4"), true),
        (STRONG, Some(&versioned), at("5"), false),
        (STRONG, Some(&versioned), None, false),
        (STRONG, Some(&named), Some(Absence::name_absent(KEY)), true),
        (
            STRONG,
            Some(&named),
            Some(Absence::name_absent("other")),
            false,
        ),
        (STRONG, Some(&named), at("4"), false),
        (STRONG, None, at("4"), false),
        (EVENTUAL, Some(&versioned), at("4"), false),
        (None, Some(&versioned), at("4"), false),
    ];
    for (placement, capture, absence, expected) in cases {
        let checked = check(not_landed(absence.clone()), against(placement, capture));
        let landed = checked == Checked::NotLanded;
        assert_eq!(landed, expected, "{placement:?} {absence:?}");
        if !expected {
            assert!(matches!(checked, Checked::Unknowable { .. }), "{checked:?}");
        }
    }
    let unknowable = check(Reconciled::unknowable("down"), against(STRONG, None));
    assert_eq!(
        unknowable,
        Checked::Unknowable {
            reason: "down".to_owned()
        }
    );
}

/// Issue #3042. The builders set their evidence on the matching variant
/// only.
#[test]
fn the_builders_set_evidence_on_the_matching_variant_only() {
    let proof = Presence::key_name(KEY);
    assert_eq!(
        Reconciled::not_landed().with_presence(proof.clone()),
        Reconciled::not_landed()
    );
    assert_eq!(
        Reconciled::landed(json!(1)).with_absence(Absence::at_version("1")),
        Reconciled::landed(json!(1))
    );
    assert_eq!(
        Reconciled::unknowable("x").with_presence(proof),
        Reconciled::unknowable("x")
    );
}
