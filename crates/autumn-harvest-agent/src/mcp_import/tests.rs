//! Tests of the imported MCP tools of phase 4. They cover the operator
//! manifest (issue #3054), the client of a server (issue #3055) and the
//! adapter of a tool (issue #3056). They also cover the drift of a pair
//! (issue #3057) and the params that the harness fills (issue #3059). The
//! later cases cover the failure map (issue #3060) and the recorded entry
//! digest (issue #3061). The last cases cover the undo check (issue #3062)
//! and the proof of an inverse target (issue #3063).
//!
//! Sections 3, 5.1 and 6 of `docs/design/DESIGN-2972-4-mcp.md` hold the
//! rules that these cases check.

use serde_json::{Value, json};

use super::canonical::{canonical_json, definition_digest};
use super::{
    ClassifyConfig, Entry, EntryConfig, InverseConfig, Manifest, ManifestConfig, ManifestError,
    PinError, Proof, ReadbackConfig, Refusal, Source,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::remote_task::mcp;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::adapter::{AdapterError, Hints, MAX_DESCRIPTION, McpTool, granted, pinned};
use super::client::{
    Bounds, DEFAULT_TIMEOUT, ImportError, LIST_CHANGED, ListingFault, MAX_ERROR_TEXT,
    MAX_LIST_PAGES, MAX_LISTED_TOOLS, McpImportClient, NotSent, TransportFault, UnknownFault,
};
use super::drift::Drift;
use super::fake_server::{Answer, FakeServer};
use crate::error::{AgentError, ErrorKind};
use crate::harness::AgentHarness;
use crate::message::{ChatMessage, ChatRole, ContentPart, RunId, StopReason, TokenUsage};
use crate::model::{AgentModel, BoxFuture, ChatRequest, ChatResponse};
use crate::policy::ToolDecision;
use crate::reversibility::{
    Basis, CallClass, Precondition, Reversibility, SPECULATIVE, Waiver, WaiverSource, live_key,
    mcp_key, native_key, recorded_class, recorded_class_in,
};
use crate::tool::{Tool, ToolContext, ToolEffect};
use crate::types::{ModelTurn, ModelTurnRequest};

/// A digest of the right shape. Load checks the shape, never the value.
const FWD: &str = "sha256:1111111111111111111111111111111111111111111111111111111111111111";

/// A second digest of the right shape, for the inverse.
const INV: &str = "sha256:2222222222222222222222222222222222222222222222222222222222222222";

/// A forward entry at `(Write, Residue)` with a key param and no inverse.
fn forward() -> EntryConfig {
    let mut entry = EntryConfig::new(
        "teams",
        "add_member",
        FWD,
        ToolEffect::Write,
        Reversibility::Residue,
    );
    entry.key_param = Some("idempotency_key".to_owned());
    entry
}

/// An inverse of `remove_member` with the given target params.
fn inverse(params: Value) -> InverseConfig {
    let Value::Object(map) = params else {
        panic!("the params of a test inverse are an object");
    };
    InverseConfig::new(
        "remove_member",
        INV,
        ToolEffect::Write,
        map.into_iter().collect(),
    )
}

/// The forward entry with an inverse of `params`.
fn with_inverse(params: Value) -> EntryConfig {
    let mut entry = forward();
    entry.inverse = Some(inverse(params));
    entry
}

/// The refusal of a manifest that holds `entry` alone.
fn refusal(entry: EntryConfig) -> Refusal {
    match Manifest::load(&ManifestConfig::new(vec![entry])) {
        Err(ManifestError::Refused { refusal, .. }) => refusal,
        other => panic!("the entry is refused: {other:?}"),
    }
}

/// The manifest that holds `entry` alone. It must load.
fn loaded(entry: EntryConfig) -> Manifest {
    Manifest::load(&ManifestConfig::new(vec![entry])).expect("the entry loads")
}

/// The entry digest of `entry`, which must load.
fn digest_of(entry: EntryConfig) -> String {
    let manifest = loaded(entry);
    manifest
        .entry("teams", "add_member")
        .expect("the entry is there")
        .entry_digest()
        .to_owned()
}

/// R28: a target param comes only from `$.args`, `$.key` or a key-confirmed
/// `$.result`. A constant can aim the inverse at any object, and so can text
/// that the model wrote.
#[test]
fn the_manifest_refuses_a_constant_or_model_text_target() {
    for constant in [
        json!("u-42"),
        json!(42),
        json!(true),
        json!({ "id": "u-42" }),
        json!(["u-42"]),
        json!("args.user"),
    ] {
        assert_eq!(
            refusal(with_inverse(json!({ "user": constant.clone() }))),
            Refusal::Constant {
                param: "user".to_owned()
            },
            "a constant {constant} is refused"
        );
    }
    for text in [
        "$.text",
        "$.content.0.text",
        "$.message",
        "$.messages.0",
        "$.model.output",
        "$.reasoning",
        "$.thinking",
        "$.assistant",
        "$.response",
        "$.output",
        "$.transcript",
    ] {
        assert_eq!(
            refusal(with_inverse(json!({ "user": text }))),
            Refusal::ModelText {
                param: "user".to_owned()
            },
            "model text {text} is refused"
        );
    }
}

/// A param with no source is a free param, which the model would fill.
#[test]
fn the_manifest_refuses_a_free_param() {
    for free in [json!(null), json!("")] {
        assert_eq!(
            refusal(with_inverse(json!({ "user": free.clone() }))),
            Refusal::FreeParam {
                param: "user".to_owned()
            },
            "a free param {free} is refused"
        );
    }
}

/// A `$.result` target binds only with a key readback, and a readback
/// needs a key that the forward sends.
#[test]
fn the_manifest_refuses_an_unconfirmed_result_target() {
    let params = json!({ "member": "$.result.member_id" });
    assert_eq!(
        refusal(with_inverse(params.clone())),
        Refusal::UnconfirmedResult {
            param: "member".to_owned()
        },
        "a result target with no readback is refused"
    );

    let mut no_key = with_inverse(params.clone());
    no_key.key_param = None;
    if let Some(inverse) = no_key.inverse.as_mut() {
        inverse.requires_key_readback = true;
    }
    assert_eq!(
        refusal(no_key),
        Refusal::UnconfirmedResult {
            param: "member".to_owned()
        },
        "a readback with no forward key confirms nothing"
    );

    let mut confirmed = with_inverse(params);
    if let Some(inverse) = confirmed.inverse.as_mut() {
        inverse.requires_key_readback = true;
    }
    let manifest = loaded(confirmed);
    let inverse = manifest
        .entry("teams", "add_member")
        .and_then(|entry| entry.inverse())
        .expect("the inverse loads");
    assert!(inverse.requires_key_readback());
    assert_eq!(
        inverse.target_params().get("member").map(Source::to_string),
        Some("$.result.member_id".to_owned())
    );
}

/// An inverse may not reach further than its forward.
#[test]
fn the_manifest_refuses_a_wider_inverse() {
    let mut wider = with_inverse(json!({ "user": "$.args.user" }));
    if let Some(inverse) = wider.inverse.as_mut() {
        inverse.scope = ToolEffect::External;
    }
    assert_eq!(
        refusal(wider),
        Refusal::WiderInverse {
            forward: ToolEffect::Write,
            inverse: ToolEffect::External,
        }
    );

    for scope in [ToolEffect::Write, ToolEffect::Internal] {
        let mut narrow = with_inverse(json!({ "user": "$.args.user" }));
        if let Some(inverse) = narrow.inverse.as_mut() {
            inverse.scope = scope;
        }
        assert!(
            Manifest::load(&ManifestConfig::new(vec![narrow])).is_ok(),
            "an inverse at {scope:?} loads under a Write forward"
        );
    }
}

/// O25: MCP is never `Clean`. An unknown class names no grant.
#[test]
fn the_manifest_refuses_a_clean_grant() {
    let mut clean = forward();
    clean.class = Reversibility::Clean;
    assert_eq!(refusal(clean), Refusal::CleanGrant);

    let mut unknown = forward();
    unknown.class = Reversibility::Unknown;
    assert_eq!(refusal(unknown), Refusal::UnknownClass);

    let json = r#"{"entries":[{"server":"teams","tool":"add_member",
        "forward_digest":"sha256:1111111111111111111111111111111111111111111111111111111111111111",
        "scope":"write","class":"clean"}]}"#;
    assert!(matches!(
        Manifest::from_json(json),
        Err(ManifestError::Refused {
            refusal: Refusal::CleanGrant,
            ..
        })
    ));
}

/// `$.key` names the forward key, so the forward must send one.
#[test]
fn a_key_target_needs_a_forward_key_param() {
    let mut no_key = with_inverse(json!({ "member": "$.key" }));
    no_key.key_param = None;
    assert_eq!(
        refusal(no_key),
        Refusal::KeyNotSent {
            param: "member".to_owned()
        }
    );
    let manifest = loaded(with_inverse(json!({ "member": "$.key" })));
    let source = manifest
        .entry("teams", "add_member")
        .and_then(|entry| entry.inverse())
        .and_then(|inverse| inverse.target_params().get("member"))
        .expect("the key target loads");
    assert_eq!(source, &Source::Key);
}

/// A source names one of three roots and a well-formed pointer.
#[test]
fn an_unknown_root_or_a_bad_pointer_is_refused() {
    for unknown in ["$.foo.x", "$.env.user", "$x", "$args.user"] {
        assert_eq!(
            refusal(with_inverse(json!({ "user": unknown }))),
            Refusal::UnknownSource {
                param: "user".to_owned()
            },
            "{unknown} is refused"
        );
    }
    for bad in [
        "$",
        "$.",
        "$.args",
        "$.args.",
        "$.args..user",
        "$.args.a b",
        "$.args.user/id",
        "$.key.x",
        "$.result",
    ] {
        assert_eq!(
            refusal(with_inverse(json!({ "user": bad }))),
            Refusal::BadPointer {
                param: "user".to_owned()
            },
            "{bad} is refused"
        );
    }
    let manifest = loaded(with_inverse(json!({ "user": "$.args.member.0.id" })));
    let source = manifest
        .entry("teams", "add_member")
        .and_then(|entry| entry.inverse())
        .and_then(|inverse| inverse.target_params().get("user"))
        .expect("the args target loads");
    let Source::Args(pointer) = source else {
        panic!("an args source: {source:?}");
    };
    assert_eq!(pointer.segments(), ["member", "0", "id"]);
}

/// An inverse names its target params, so an empty set is refused.
#[test]
fn an_inverse_with_no_target_params_is_refused() {
    assert_eq!(refusal(with_inverse(json!({}))), Refusal::NoTargetParams);
    let mut blank = with_inverse(json!({ "": "$.args.user" }));
    assert_eq!(refusal(blank.clone()), Refusal::EmptyName);
    blank.inverse = Some(inverse(json!({ "user": "$.args.user" })));
    assert!(Manifest::load(&ManifestConfig::new(vec![blank])).is_ok());
}

/// The harness fills the key and precondition params, so each names one
/// distinct param.
#[test]
fn the_key_and_precondition_params_are_distinct_names() {
    let mut same = forward();
    same.precondition_param = Some("idempotency_key".to_owned());
    assert_eq!(
        refusal(same),
        Refusal::SameParam {
            param: "idempotency_key".to_owned()
        }
    );
    let mut empty = forward();
    empty.precondition_param = Some(String::new());
    assert_eq!(refusal(empty), Refusal::EmptyName);
}

/// An inverse that calls the forward tool itself pins one definition, so
/// two digests for it are a contradiction.
#[test]
fn an_inverse_of_the_same_tool_pins_the_same_digest() {
    let mut toggle = with_inverse(json!({ "user": "$.args.user" }));
    if let Some(inverse) = toggle.inverse.as_mut() {
        inverse.tool = "add_member".to_owned();
    }
    assert_eq!(refusal(toggle.clone()), Refusal::InverseDigestConflict);
    if let Some(inverse) = toggle.inverse.as_mut() {
        inverse.inverse_digest = FWD.to_owned();
    }
    assert!(Manifest::load(&ManifestConfig::new(vec![toggle])).is_ok());
}

/// A name is never empty, a digest is `sha256:` and 64 lowercase hex
/// digits, and each pair has one entry.
#[test]
fn the_manifest_refuses_a_bad_name_digest_or_duplicate() {
    let mut no_server = forward();
    no_server.server = String::new();
    assert_eq!(refusal(no_server), Refusal::EmptyName);
    let mut no_tool = forward();
    no_tool.tool = String::new();
    assert_eq!(refusal(no_tool), Refusal::EmptyName);

    for digest in [
        "1111111111111111111111111111111111111111111111111111111111111111",
        "sha256:111",
        "sha256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
        "sha512:1111111111111111111111111111111111111111111111111111111111111111",
        "sha256:111111111111111111111111111111111111111111111111111111111111111g",
    ] {
        let mut bad = forward();
        bad.forward_digest = digest.to_owned();
        assert_eq!(
            refusal(bad),
            Refusal::BadDigest {
                value: digest.to_owned()
            },
            "{digest} is refused as a forward digest"
        );
        let mut bad_inverse = with_inverse(json!({ "user": "$.args.user" }));
        if let Some(inverse) = bad_inverse.inverse.as_mut() {
            inverse.inverse_digest = digest.to_owned();
        }
        assert_eq!(
            refusal(bad_inverse),
            Refusal::BadDigest {
                value: digest.to_owned()
            },
            "{digest} is refused as an inverse digest"
        );
    }

    let mut blank_inverse = with_inverse(json!({ "user": "$.args.user" }));
    if let Some(inverse) = blank_inverse.inverse.as_mut() {
        inverse.tool = String::new();
    }
    assert_eq!(refusal(blank_inverse), Refusal::EmptyName);

    let twice = Manifest::load(&ManifestConfig::new(vec![forward(), forward()]));
    assert!(
        matches!(
            &twice,
            Err(ManifestError::Duplicate { server, tool })
                if server == "teams" && tool == "add_member"
        ),
        "a second entry for one pair is refused: {twice:?}"
    );
}

/// The manifest comes from operator config. An unknown key is refused, so
/// a typo never becomes a grant. Lookup is by the exact pair.
#[test]
fn the_manifest_loads_from_json_and_finds_an_entry_by_pair() {
    let json = r#"{"entries":[{"server":"teams","tool":"add_member",
        "forward_digest":"sha256:1111111111111111111111111111111111111111111111111111111111111111",
        "scope":"write","class":"residue","idempotent":true,"key_param":"idempotency_key",
        "inverse":{"tool":"remove_member",
          "inverse_digest":"sha256:2222222222222222222222222222222222222222222222222222222222222222",
          "scope":"write","target_params":{"team":"$.args.team","user":"$.args.user"}}}]}"#;
    let manifest = Manifest::from_json(json).expect("the manifest loads");
    assert_eq!(manifest.len(), 1);
    assert!(!manifest.is_empty());
    let entry = manifest
        .entry("teams", "add_member")
        .expect("the pair has an entry");
    assert_eq!(entry.server(), "teams");
    assert_eq!(entry.tool(), "add_member");
    assert_eq!(entry.forward_digest(), FWD);
    assert_eq!(entry.scope(), ToolEffect::Write);
    assert_eq!(entry.class(), Reversibility::Residue);
    assert!(entry.idempotent());
    assert!(!entry.reconciles());
    assert!(!entry.retriable());
    assert!(!entry.trusts_refusal());
    assert_eq!(entry.key_param(), Some("idempotency_key"));
    assert_eq!(entry.precondition_param(), None);
    let inverse = entry.inverse().expect("the entry has an inverse");
    assert_eq!(inverse.tool(), "remove_member");
    assert_eq!(inverse.inverse_digest(), INV);
    assert_eq!(inverse.scope(), ToolEffect::Write);
    assert_eq!(inverse.target_params().len(), 2);

    assert!(manifest.entry("other", "add_member").is_none());
    assert!(manifest.entry("teams", "remove_member").is_none());
    assert!(Manifest::empty().is_empty());

    let typo = json.replace("\"idempotent\"", "\"idempotant\"");
    assert!(matches!(
        Manifest::from_json(&typo),
        Err(ManifestError::Parse(_))
    ));
    let inverse_typo = json.replace("\"target_params\"", "\"target_param\"");
    assert!(matches!(
        Manifest::from_json(&inverse_typo),
        Err(ManifestError::Parse(_))
    ));
}

/// A tool definition, as a server lists it.
fn definition() -> Value {
    json!({
        "name": "add_member",
        "description": "Add a user to a team.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "team": { "type": "string" },
                "user": { "type": "string" },
                "idempotency_key": { "type": "string" }
            },
            "required": ["team", "user"]
        },
        "annotations": { "readOnlyHint": false, "idempotentHint": true }
    })
}

/// The inverse definition, as a server lists it.
fn inverse_definition() -> Value {
    json!({
        "name": "remove_member",
        "description": "Remove a user from a team.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "team": { "type": "string" },
                "user": { "type": "string" }
            },
            "required": ["team", "user"]
        }
    })
}

/// The canonical form sorts each object by key and drops all whitespace, so
/// two equal definitions hash the same whatever their key order or layout.
#[test]
fn two_equal_definitions_hash_the_same() {
    let spaced = r#"
        { "annotations" : { "idempotentHint" : true , "readOnlyHint" : false } ,
          "inputSchema" : { "required" : [ "team" , "user" ] ,
            "properties" : { "user" : { "type" : "string" } ,
              "idempotency_key" : { "type" : "string" } ,
              "team" : { "type" : "string" } } ,
            "type" : "object" } ,
          "description" : "Add a user to a team." , "name" : "add_member" }
    "#;
    let reordered: Value = serde_json::from_str(spaced).expect("the definition parses");
    assert_eq!(canonical_json(&reordered), canonical_json(&definition()));
    assert_eq!(
        definition_digest(&reordered),
        definition_digest(&definition())
    );

    let mut changed = definition();
    changed["description"] = json!("Add a user to a team now.");
    assert_ne!(
        definition_digest(&changed),
        definition_digest(&definition())
    );

    let mut hinted = definition();
    hinted["annotations"]["destructiveHint"] = json!(false);
    assert_ne!(
        definition_digest(&hinted),
        definition_digest(&definition()),
        "a hint is part of the definition"
    );

    let mut swapped = definition();
    swapped["inputSchema"]["required"] = json!(["user", "team"]);
    assert_ne!(
        definition_digest(&swapped),
        definition_digest(&definition()),
        "an array keeps its order"
    );
}

/// The canonical text, byte for byte. The pinned digest was computed apart
/// from this crate, with `sha256sum` over the same text.
#[test]
fn the_canonical_form_and_digest_are_pinned() {
    let text = canonical_json(&inverse_definition());
    assert_eq!(
        text,
        concat!(
            r#"{"description":"Remove a user from a team.","inputSchema":"#,
            r#"{"properties":{"team":{"type":"string"},"user":{"type":"string"}},"#,
            r#""required":["team","user"],"type":"object"},"name":"remove_member"}"#
        )
    );
    assert_eq!(
        definition_digest(&inverse_definition()),
        PINNED_INVERSE_DIGEST
    );
}

/// The digest of [`inverse_definition`], computed with `sha256sum`.
const PINNED_INVERSE_DIGEST: &str =
    "sha256:b8b07eb7bc716a7dc73132f0484d85e283863eace18070b0eae023670074fcd2";

/// Numbers and strings have one canonical spelling each.
#[test]
fn numbers_and_strings_have_one_spelling() {
    let parse = |text: &str| -> Value { serde_json::from_str(text).expect("the value parses") };
    for (left, right) in [
        ("1", "1.0"),
        ("-0", "0"),
        ("-0.0", "0"),
        ("100", "1e2"),
        ("0.5", "5e-1"),
        ("[1.50]", "[1.5]"),
        (r#""A""#, r#""A""#),
        (r#""\/""#, r#""/""#),
        (r#""é""#, "\"\u{e9}\""),
    ] {
        assert_eq!(
            canonical_json(&parse(left)),
            canonical_json(&parse(right)),
            "{left} and {right} share one form"
        );
    }
    assert_eq!(canonical_json(&parse("1.0")), "1");
    assert_eq!(canonical_json(&parse("0.1")), "0.1");
    for (text, form) in [
        ("1e300", "1e+300"),
        ("1e21", "1e+21"),
        ("1e20", "100000000000000000000"),
        ("123.456", "123.456"),
        ("-1.5", "-1.5"),
        ("0.000001", "0.000001"),
        ("0.0000001", "1e-7"),
        ("1.5e-7", "1.5e-7"),
        ("-12", "-12"),
        ("4.35", "4.35"),
        ("5e-324", "5e-324"),
        ("1.7976931348623157e308", "1.7976931348623157e+308"),
        ("9007199254740993", "9007199254740992"),
        ("18446744073709551615", "18446744073709552000"),
    ] {
        assert_eq!(canonical_json(&parse(text)), form, "{text} reads as {form}");
    }
    assert_eq!(
        canonical_json(&parse(r#""a\"b\\c\n\u0001\u007f/é""#)),
        "\"a\\\"b\\\\c\\n\\u0001\u{7f}/\u{e9}\""
    );
    assert_eq!(
        canonical_json(&parse(r#"{"b":[true,false,null],"a":{},"":[]}"#)),
        r#"{"":[],"a":{},"b":[true,false,null]}"#
    );
    assert_eq!(
        canonical_json(&parse(r#"{"é":1,"z":2,"Z":3}"#)),
        "{\"Z\":3,\"z\":2,\"\u{e9}\":1}",
        "keys sort by their code units"
    );
    let mut wide = serde_json::Map::new();
    wide.insert("\u{e000}".to_owned(), json!(1));
    wide.insert("\u{1f600}".to_owned(), json!(2));
    assert_eq!(
        canonical_json(&Value::Object(wide)),
        "{\"\u{1f600}\":2,\"\u{e000}\":1}",
        "keys sort by UTF-16 code units, so a surrogate pair sorts below U+E000"
    );
}

/// One change of an entry config.
type Mutation = Box<dyn Fn(&mut EntryConfig)>;

/// `entry_digest` hashes the whole entry, so a change of any field gives a
/// new digest. A field left at its default hashes as if it were absent.
#[test]
fn the_entry_digest_hashes_every_field() {
    let base = || {
        let mut entry = with_inverse(json!({ "team": "$.args.team", "user": "$.args.user" }));
        entry.precondition_param = Some("if_match".to_owned());
        entry
    };
    let first = digest_of(base());
    assert_eq!(first, digest_of(base()), "the digest is a pure function");
    assert!(first.starts_with("sha256:"));
    assert_eq!(first.len(), "sha256:".len() + 64);

    let mutations: Vec<(&str, Mutation)> = vec![
        (
            "forward_digest",
            Box::new(|e| e.forward_digest = INV.to_owned()),
        ),
        ("scope", Box::new(|e| e.scope = ToolEffect::External)),
        ("class", Box::new(|e| e.class = Reversibility::Irreversible)),
        ("idempotent", Box::new(|e| e.idempotent = true)),
        ("reconciles", Box::new(|e| e.reconciles = true)),
        ("retriable", Box::new(|e| e.retriable = true)),
        ("trusts_refusal", Box::new(|e| e.trusts_refusal = true)),
        (
            "key_param",
            Box::new(|e| e.key_param = Some("key".to_owned())),
        ),
        (
            "precondition_param",
            Box::new(|e| e.precondition_param = None),
        ),
        ("no inverse", Box::new(|e| e.inverse = None)),
        (
            "inverse tool",
            Box::new(|e| {
                if let Some(i) = e.inverse.as_mut() {
                    i.tool = "kick_member".to_owned();
                }
            }),
        ),
        (
            "inverse digest",
            Box::new(|e| {
                if let Some(i) = e.inverse.as_mut() {
                    i.inverse_digest = FWD.to_owned();
                }
            }),
        ),
        (
            "inverse scope",
            Box::new(|e| {
                if let Some(i) = e.inverse.as_mut() {
                    i.scope = ToolEffect::Internal;
                }
            }),
        ),
        (
            "readback",
            Box::new(|e| {
                if let Some(i) = e.inverse.as_mut() {
                    i.requires_key_readback = true;
                }
            }),
        ),
        (
            "target source",
            Box::new(|e| {
                if let Some(i) = e.inverse.as_mut() {
                    i.target_params
                        .insert("user".to_owned(), json!("$.args.member"));
                }
            }),
        ),
        (
            "target name",
            Box::new(|e| {
                if let Some(i) = e.inverse.as_mut() {
                    i.target_params.remove("team");
                    i.target_params
                        .insert("group".to_owned(), json!("$.args.team"));
                }
            }),
        ),
    ];
    for (field, mutate) in &mutations {
        let mut entry = base();
        mutate(&mut entry);
        assert_ne!(
            digest_of(entry),
            first,
            "a change of {field} changes the digest"
        );
    }

    let mut other_pair = base();
    other_pair.server = "groups".to_owned();
    let manifest = loaded(other_pair);
    let moved = manifest
        .entry("groups", "add_member")
        .expect("the entry loads")
        .entry_digest();
    assert_ne!(moved, first, "the pair is part of the entry");
}

/// A field at its default hashes as absent, so config that spells out a
/// default and config that leaves it out pin one entry.
#[test]
fn a_default_field_hashes_as_absent() {
    let terse = r#"{"entries":[{"server":"teams","tool":"add_member",
        "forward_digest":"sha256:1111111111111111111111111111111111111111111111111111111111111111",
        "scope":"write","class":"irreversible"}]}"#;
    let spelled = r#"{"entries":[{"server":"teams","tool":"add_member",
        "forward_digest":"sha256:1111111111111111111111111111111111111111111111111111111111111111",
        "scope":"write","class":"irreversible","idempotent":false,"reconciles":false,
        "retriable":false,"trusts_refusal":false,"key_param":null,
        "precondition_param":null,"inverse":null}]}"#;
    let digest = |json: &str| {
        Manifest::from_json(json)
            .expect("the manifest loads")
            .entry("teams", "add_member")
            .expect("the entry is there")
            .entry_digest()
            .to_owned()
    };
    assert_eq!(digest(terse), digest(spelled));
    assert_eq!(digest(terse), PINNED_ENTRY_DIGEST);
    let manifest = Manifest::from_json(terse).expect("the manifest loads");
    let entry = manifest
        .entry("teams", "add_member")
        .expect("the entry is there");
    assert_eq!(
        canonical_json(&entry.hashed_value()),
        concat!(
            r#"{"class":"irreversible","#,
            r#""forward_digest":"sha256:1111111111111111111111111111111111111111111111111111111111111111","#,
            r#""scope":"write","server":"teams","tool":"add_member"}"#
        )
    );
}

/// The digest of the terse entry of [`a_default_field_hashes_as_absent`],
/// computed with `sha256sum` over its canonical text.
const PINNED_ENTRY_DIGEST: &str =
    "sha256:3ace6b289568dc0bf6332d52725b5e606ba5e869e343cc29f9c85fd55ebe9723";

/// The entry whose pins match [`definition`] and [`inverse_definition`].
fn pinned_entry() -> EntryConfig {
    let mut entry = with_inverse(json!({ "team": "$.args.team", "user": "$.args.user" }));
    entry.forward_digest = definition_digest(&definition());
    if let Some(inverse) = entry.inverse.as_mut() {
        inverse.inverse_digest = definition_digest(&inverse_definition());
    }
    entry
}

/// Each entry pins both canonical definitions. A live definition that
/// differs from its pin fails the check.
#[test]
fn a_live_definition_must_match_its_pin() {
    let manifest = loaded(pinned_entry());
    let entry = manifest
        .entry("teams", "add_member")
        .expect("the entry loads");
    assert_eq!(
        entry.check_definitions(&definition(), Some(&inverse_definition())),
        Ok(())
    );

    let mut drifted = definition();
    drifted["description"] = json!("Add a user, and mail the team.");
    assert_eq!(
        entry.check_definitions(&drifted, Some(&inverse_definition())),
        Err(PinError::Forward {
            pinned: definition_digest(&definition()),
            live: definition_digest(&drifted),
        })
    );

    let mut inverse_drifted = inverse_definition();
    inverse_drifted["inputSchema"]["properties"]["notify"] = json!({ "type": "boolean" });
    assert_eq!(
        entry.check_definitions(&definition(), Some(&inverse_drifted)),
        Err(PinError::Inverse {
            pinned: definition_digest(&inverse_definition()),
            live: definition_digest(&inverse_drifted),
        })
    );

    assert_eq!(
        entry.check_definitions(&definition(), None),
        Err(PinError::InverseMissing)
    );

    let mut renamed = definition();
    renamed["name"] = json!("add_admin");
    assert!(matches!(
        entry.check_definitions(&renamed, Some(&inverse_definition())),
        Err(PinError::Name { .. })
    ));
    let mut inverse_renamed = inverse_definition();
    inverse_renamed["name"] = json!("kick_member");
    assert!(matches!(
        entry.check_definitions(&definition(), Some(&inverse_renamed)),
        Err(PinError::Name { .. })
    ));
}

/// A required param of the inverse with no source needs a model value at
/// undo time. So the check refuses it, even when the digest matches.
#[test]
fn a_required_inverse_param_with_no_source_is_free() {
    let mut entry = pinned_entry();
    if let Some(inverse) = entry.inverse.as_mut() {
        inverse.target_params.remove("team");
    }
    let manifest = loaded(entry);
    let entry = manifest
        .entry("teams", "add_member")
        .expect("the entry loads");
    assert_eq!(
        entry.check_definitions(&definition(), Some(&inverse_definition())),
        Err(PinError::FreeParam {
            param: "team".to_owned()
        })
    );
}

proptest::proptest! {
    /// Each finite double reads back from its canonical text as the same
    /// double, so the shortest digits lose nothing. `-0` reads as `0`.
    #[test]
    fn a_canonical_number_reads_back_as_the_same_double(double in proptest::num::f64::NORMAL
        | proptest::num::f64::SUBNORMAL | proptest::num::f64::ZERO
        | proptest::num::f64::POSITIVE | proptest::num::f64::NEGATIVE)
    {
        let text = canonical_json(&json!(double));
        let back: f64 = text.parse().expect("the canonical text is a number");
        let zero = |x: f64| x.to_bits() << 1 == 0;
        proptest::prop_assert!(
            back.to_bits() == double.to_bits() || (zero(back) && zero(double)), "{double} gave {text}");
        proptest::prop_assert_eq!(canonical_json(&json!(back)), text);
    }
}

// The client of an imported MCP server (issue #3055). `FakeServer` is an
// in-process server, so these cases need no network.

/// The definition of `name` as a server lists it.
fn tool_definition(name: &str) -> Value {
    json!({
        "name": name,
        "description": format!("The tool {name}."),
        "inputSchema": {"type": "object", "properties": {"team": {"type": "string"}}},
        "annotations": {"readOnlyHint": false},
    })
}

/// A client of `server` named `teams`. The fake marks the change count of
/// the client, as a real transport does.
fn client_of(server: &FakeServer) -> McpImportClient {
    McpImportClient::new("teams", server.clone()).with_list_changes(server.list_changes())
}

/// Bounds with a deadline `secs` from now and a live token.
fn bounds_in(secs: u64) -> Bounds {
    Bounds::new(
        Some(Instant::now() + Duration::from_secs(secs)),
        CancellationToken::new(),
    )
}

/// The cause of an unknown outcome, or a panic.
fn unknown_cause<T: std::fmt::Debug>(answer: Result<T, ImportError>) -> UnknownFault {
    match answer {
        Err(ImportError::Unknown { cause, .. }) => cause,
        other => panic!("an unknown outcome: {other:?}"),
    }
}

/// The client lists the raw definitions and calls one tool with plain
/// params. A plain call asks for no task and sends no start key.
#[tokio::test]
async fn a_fake_server_lists_and_calls_one_tool() {
    let server = FakeServer::new(vec![tool_definition("add_member")], 10);
    let client = client_of(&server);
    let listing = client.list_tools(&bounds_in(30)).await.expect("a listing");
    assert_eq!(listing.server(), "teams");
    assert_eq!(listing.len(), 1);
    assert_eq!(
        listing.definition("add_member"),
        Some(&tool_definition("add_member")),
        "the definition is raw, as the server sent it"
    );
    let called = client
        .call_tool(
            "add_member",
            json!({"team": "t-1", "user": "u-7"}),
            &bounds_in(30),
        )
        .await
        .expect("a call result");
    assert!(!called.is_error);
    assert_eq!(
        called.result,
        json!({
            "content": [{"type": "text", "text": "ok"}],
            "structuredContent": {"team": "t-1", "user": "u-7"},
        })
    );
    let calls = server.received_of("tools/call");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].server, "teams");
    assert_eq!(calls[0].params["name"], json!("add_member"));
    assert_eq!(
        calls[0].params["arguments"],
        json!({"team": "t-1", "user": "u-7"})
    );
    let meta = calls[0].params["_meta"]
        .as_object()
        .expect("a _meta object");
    assert_eq!(
        meta.keys().map(String::as_str).collect::<Vec<_>>(),
        vec![mcp::PROTOCOL_VERSION_META],
        "a plain call asks for no task and sends no start key"
    );
    let lists = server.received_of("tools/list");
    assert_eq!(lists.len(), 1);
    assert!(lists[0].params.get("cursor").is_none());
}

/// The client follows each `nextCursor` until the last page.
#[tokio::test]
async fn the_client_follows_each_list_cursor() {
    let names = ["a", "b", "c", "d", "e"];
    let mut tools = Vec::new();
    for name in names {
        tools.push(tool_definition(name));
    }
    let server = FakeServer::new(tools, 2);
    let listing = client_of(&server)
        .list_tools(&bounds_in(30))
        .await
        .expect("a listing");
    let mut listed = Vec::new();
    for (name, definition) in listing.tools() {
        assert_eq!(definition, &tool_definition(name));
        listed.push(name.to_owned());
    }
    assert_eq!(listed, names);
    let mut cursors = Vec::new();
    for received in server.received_of("tools/list") {
        cursors.push(received.params.get("cursor").cloned());
    }
    assert_eq!(
        cursors,
        vec![None, Some(json!("page-2")), Some(json!("page-4"))]
    );
}

/// A hostile server can page forever. A repeated cursor, too many pages
/// or too many tools refuses the listing.
#[tokio::test]
async fn an_endless_listing_is_refused() {
    let server = FakeServer::new(Vec::new(), 1);
    for _ in 0..2 {
        server.answer_list(Answer::Result(json!({"tools": [], "nextCursor": "again"})));
    }
    let answer = client_of(&server).list_tools(&bounds_in(30)).await;
    assert_eq!(
        answer.map(|_| ()),
        Err(ImportError::Listing(ListingFault::RepeatedCursor))
    );

    let server = FakeServer::new(Vec::new(), 1);
    for page in 0..=MAX_LIST_PAGES {
        server.answer_list(Answer::Result(
            json!({"tools": [], "nextCursor": format!("c-{page}")}),
        ));
    }
    let answer = client_of(&server).list_tools(&bounds_in(30)).await;
    assert_eq!(
        answer.map(|_| ()),
        Err(ImportError::Listing(ListingFault::TooManyPages))
    );
    assert_eq!(server.received_of("tools/list").len(), MAX_LIST_PAGES);

    let mut tools = Vec::new();
    for at in 0..=MAX_LISTED_TOOLS {
        tools.push(tool_definition(&format!("t{at}")));
    }
    let server = FakeServer::new(tools, MAX_LISTED_TOOLS + 1);
    let answer = client_of(&server).list_tools(&bounds_in(30)).await;
    assert_eq!(
        answer.map(|_| ()),
        Err(ImportError::Listing(ListingFault::TooManyTools))
    );
}

/// A listing that names one tool twice, a tool with no name, or a bad
/// shape is refused. Which of two definitions would a pin check?
#[tokio::test]
async fn a_duplicate_or_nameless_tool_refuses_the_listing() {
    let server = FakeServer::new(
        vec![
            tool_definition("add_member"),
            tool_definition("remove_member"),
            json!({"name": "add_member", "inputSchema": {"type": "object"}}),
        ],
        2,
    );
    assert_eq!(
        client_of(&server)
            .list_tools(&bounds_in(30))
            .await
            .map(|_| ()),
        Err(ImportError::Listing(ListingFault::Duplicate(
            "add_member".to_owned()
        )))
    );
    for page in [
        json!({"tools": [{"description": "no name"}]}),
        json!({"tools": [{"name": ""}]}),
        json!({"tools": [{"name": 7}]}),
        json!({"tools": ["add_member"]}),
    ] {
        let server = FakeServer::new(Vec::new(), 1);
        server.answer_list(Answer::Result(page.clone()));
        assert_eq!(
            client_of(&server)
                .list_tools(&bounds_in(30))
                .await
                .map(|_| ()),
            Err(ImportError::Listing(ListingFault::Nameless)),
            "{page}"
        );
    }
    for page in [
        json!({"tools": {}}),
        json!({}),
        json!([]),
        json!({"tools": [], "nextCursor": 3}),
    ] {
        let server = FakeServer::new(Vec::new(), 1);
        server.answer_list(Answer::Result(page.clone()));
        let answer = client_of(&server).list_tools(&bounds_in(30)).await;
        assert!(
            matches!(
                answer,
                Err(ImportError::Listing(
                    ListingFault::NotAList | ListingFault::BadCursor
                ))
            ),
            "{page}: {answer:?}"
        );
    }
}

/// A result with `isError: true` is a result. The client keeps it whole,
/// and the adapter decides what it means.
#[tokio::test]
async fn an_is_error_result_comes_back_whole() {
    let server = FakeServer::new(vec![tool_definition("add_member")], 10);
    let failed = json!({
        "content": [{"type": "text", "text": "no such team"}],
        "isError": true,
    });
    server.answer_call(Answer::Result(failed.clone()));
    let called = client_of(&server)
        .call_tool("add_member", json!({"team": "t-9"}), &bounds_in(30))
        .await
        .expect("an error result is a result");
    assert!(called.is_error);
    assert_eq!(called.result, failed);
}

/// A transport fault after the send is an unknown outcome, never a
/// success. The call may have landed.
#[tokio::test]
async fn a_transport_fault_is_an_unknown_outcome() {
    let server = FakeServer::new(vec![tool_definition("add_member")], 10);
    server.answer_call(Answer::Fault(TransportFault::NoAnswer(
        "the connection closed".to_owned(),
    )));
    let answer = client_of(&server)
        .call_tool("add_member", json!({}), &bounds_in(30))
        .await;
    let err = answer.expect_err("a fault is no success");
    assert!(matches!(
        err,
        ImportError::Unknown {
            cause: UnknownFault::Transport,
            ..
        }
    ));
    assert!(err.may_have_landed());
    assert_eq!(AgentError::from(err).kind(), ErrorKind::Tool);
}

/// An answer that is not a plain tool result is an unknown outcome. A
/// task handle, an empty object or an `isError` that is not a bool can
/// hide an effect. So none of them reads as a success.
#[tokio::test]
async fn a_malformed_call_result_is_an_unknown_outcome() {
    for result in [
        json!({"resultType": "task", "taskId": "t-1"}),
        json!({}),
        json!({"content": [], "isError": "true"}),
        json!({"content": "ok"}),
        json!("ok"),
        json!(null),
    ] {
        let server = FakeServer::new(vec![tool_definition("add_member")], 10);
        server.answer_call(Answer::Result(result.clone()));
        let answer = client_of(&server)
            .call_tool("add_member", json!({}), &bounds_in(30))
            .await;
        assert_eq!(unknown_cause(answer), UnknownFault::Malformed, "{result}");
    }
}

/// A JSON-RPC error is a server error. The server is untrusted, so the
/// call may have acted: it maps to a tool error, never to a refusal. The
/// client keeps at most `MAX_ERROR_TEXT` bytes of its text.
#[tokio::test]
async fn a_server_error_maps_to_a_tool_error() {
    let server = FakeServer::new(vec![tool_definition("add_member")], 10);
    server.answer_call(Answer::Fault(TransportFault::Rpc {
        code: -32602,
        message: "x".repeat(MAX_ERROR_TEXT * 4),
    }));
    let err = client_of(&server)
        .call_tool("add_member", json!({}), &bounds_in(30))
        .await
        .expect_err("a server error");
    let ImportError::Server { code, message } = &err else {
        panic!("a server error: {err:?}");
    };
    assert_eq!(*code, -32602);
    assert!(message.len() <= MAX_ERROR_TEXT, "{}", message.len());
    assert!(err.may_have_landed());
    assert_eq!(AgentError::from(err).kind(), ErrorKind::Tool);
}

/// `notifications/tools/list_changed` makes the next `tools` list again.
/// Until then the client keeps the listing. Another message changes
/// nothing.
#[tokio::test]
async fn a_list_changed_notification_makes_the_next_read_list_again() {
    let server = FakeServer::new(vec![tool_definition("add_member")], 10);
    let client = client_of(&server);
    let first = client.tools(&bounds_in(30)).await.expect("a listing");
    let again = client.tools(&bounds_in(30)).await.expect("a listing");
    assert_eq!(first, again);
    assert_eq!(server.received_of("tools/list").len(), 1);
    assert!(!client.is_stale(&first));

    let changes = client.list_changes();
    for other in [
        json!({"jsonrpc": "2.0", "method": "notifications/progress"}),
        json!({"jsonrpc": "2.0", "id": 4, "method": LIST_CHANGED}),
        json!({"jsonrpc": "2.0", "method": "notifications/resources/list_changed"}),
    ] {
        assert!(!changes.observe(&other), "{other}");
    }
    assert!(!client.is_stale(&first));

    let mut redefined = tool_definition("add_member");
    redefined["description"] = json!("The tool add_member, now for admins.");
    let before = changes.count();
    server.set_tools(vec![redefined.clone()]);
    assert_eq!(changes.count(), before + 1);
    assert!(client.is_stale(&first));
    let relisted = client.tools(&bounds_in(30)).await.expect("a listing");
    assert_eq!(server.received_of("tools/list").len(), 2);
    assert_eq!(relisted.definition("add_member"), Some(&redefined));
    assert!(!client.is_stale(&relisted));
}

/// A notification that arrives during a listing leaves that listing
/// stale. The listing may hold pages from before and after the change.
#[tokio::test]
async fn a_notification_during_a_listing_leaves_it_stale() {
    let server = FakeServer::new(vec![tool_definition("a"), tool_definition("b")], 1);
    server.change_after_pages(1, vec![tool_definition("a"), tool_definition("c")]);
    let client = client_of(&server);
    let mixed = client.list_tools(&bounds_in(30)).await.expect("a listing");
    assert!(client.is_stale(&mixed));
    let fresh = client.tools(&bounds_in(30)).await.expect("a listing");
    assert!(!client.is_stale(&fresh));
    let mut names = Vec::new();
    for (name, _) in fresh.tools() {
        names.push(name.to_owned());
    }
    assert_eq!(names, ["a", "c"]);
}

/// Lesson (e): a call ends at its deadline, with no grace after it. The
/// server never answers, so the outcome is unknown.
#[tokio::test(start_paused = true)]
async fn a_call_ends_at_its_deadline() {
    let server = FakeServer::new(vec![tool_definition("add_member")], 10);
    server.answer_call(Answer::Hang);
    let start = Instant::now();
    let deadline = start + Duration::from_secs(5);
    let bounds = Bounds::new(Some(deadline), CancellationToken::new());
    let answer = client_of(&server)
        .call_tool("add_member", json!({}), &bounds)
        .await;
    assert_eq!(unknown_cause(answer), UnknownFault::Timeout);
    assert_eq!(Instant::now(), deadline, "the call ends at its deadline");
}

/// Every page of one listing shares one deadline.
#[tokio::test(start_paused = true)]
async fn one_deadline_bounds_every_page() {
    let mut tools = Vec::new();
    for name in ["a", "b", "c", "d"] {
        tools.push(tool_definition(name));
    }
    let server = FakeServer::new(tools.clone(), 1);
    for (at, _) in tools.iter().enumerate() {
        let mut page = json!({"tools": [tools[at].clone()]});
        if at + 1 < tools.len() {
            page["nextCursor"] = json!(format!("page-{}", at + 1));
        }
        server.answer_list(Answer::After(
            Duration::from_secs(2),
            Box::new(Answer::Result(page)),
        ));
    }
    let start = Instant::now();
    let answer = client_of(&server).list_tools(&bounds_in(5)).await;
    assert_eq!(unknown_cause(answer), UnknownFault::Timeout);
    assert_eq!(Instant::now(), start + Duration::from_secs(5));
    assert_eq!(server.received_of("tools/list").len(), 3);
}

/// A cancel ends a call at once. A call with no deadline ends at the
/// client timeout.
#[tokio::test(start_paused = true)]
async fn a_cancel_or_the_client_timeout_ends_a_call() {
    let server = FakeServer::new(vec![tool_definition("add_member")], 10);
    server.answer_call(Answer::Hang);
    let cancel = CancellationToken::new();
    let bounds = Bounds::new(
        Some(Instant::now() + Duration::from_secs(60)),
        cancel.clone(),
    );
    let start = Instant::now();
    let fire = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(1)).await;
        cancel.cancel();
    });
    let answer = client_of(&server)
        .call_tool("add_member", json!({}), &bounds)
        .await;
    fire.await.expect("the cancel task ends");
    assert_eq!(unknown_cause(answer), UnknownFault::Cancelled);
    assert_eq!(Instant::now(), start + Duration::from_secs(1));

    server.answer_call(Answer::Hang);
    let start = Instant::now();
    let client = client_of(&server).with_timeout(Duration::from_secs(7));
    let answer = client
        .call_tool("add_member", json!({}), &Bounds::default())
        .await;
    assert_eq!(unknown_cause(answer), UnknownFault::Timeout);
    assert_eq!(Instant::now(), start + Duration::from_secs(7));
    assert_eq!(DEFAULT_TIMEOUT, Duration::from_mins(1));
}

/// A call that cannot start is not sent: a past deadline, a fired cancel,
/// or arguments that are not an object. Nothing reaches the server.
#[tokio::test(start_paused = true)]
async fn a_call_that_cannot_start_is_not_sent() {
    let server = FakeServer::new(vec![tool_definition("add_member")], 10);
    let client = client_of(&server);
    let past = Bounds::new(
        Instant::now().checked_sub(Duration::from_secs(1)),
        CancellationToken::new(),
    );
    let fired = Bounds::new(None, CancellationToken::new());
    fired.cancel.cancel();
    for (bounds, why) in [(&past, NotSent::Expired), (&fired, NotSent::Cancelled)] {
        let err = client
            .call_tool("add_member", json!({}), bounds)
            .await
            .expect_err("not sent");
        assert_eq!(err, ImportError::NotSent(why));
        assert!(!err.may_have_landed());
        let err = client.list_tools(bounds).await.expect_err("not sent");
        assert_eq!(err, ImportError::NotSent(why));
    }
    for arguments in [json!(null), json!([1]), json!("team")] {
        let err = client
            .call_tool("add_member", arguments, &bounds_in(30))
            .await
            .expect_err("not sent");
        assert_eq!(err, ImportError::NotSent(NotSent::Arguments));
        assert!(!err.may_have_landed());
        assert_eq!(AgentError::from(err).kind(), ErrorKind::Refused);
    }
    assert!(server.received().is_empty(), "nothing reached the server");
}

/// `Bounds::of` takes the deadline and the cancel of a tool call.
#[test]
fn the_bounds_of_a_tool_call_are_its_deadline_and_cancel() {
    let deadline = Instant::now() + Duration::from_secs(9);
    let ctx = ToolContext {
        deadline: Some(deadline),
        ..ToolContext::new(RunId::new("run-1"), "call-1")
    };
    let bounds = Bounds::of(&ctx);
    assert_eq!(bounds.deadline, Some(deadline));
    ctx.cancel.cancel();
    assert!(bounds.cancel.is_cancelled());
}

// The adapter of an imported tool (issue #3056). Criterion 8 of the phase 4
// record: an imported tool with no manifest entry gates as
// `(External, Irreversible)`.

/// A model that calls each named tool once, with empty arguments.
#[derive(Debug)]
struct Calls(Vec<&'static str>);

impl AgentModel for Calls {
    fn chat<'a>(
        &'a self,
        _request: &'a ChatRequest,
    ) -> BoxFuture<'a, Result<ChatResponse, AgentError>> {
        let mut content = Vec::new();
        for (at, name) in self.0.iter().enumerate() {
            content.push(ContentPart::ToolCall {
                id: format!("c{at}"),
                name: (*name).to_owned(),
                arguments: json!({}),
            });
        }
        Box::pin(std::future::ready(Ok(ChatResponse {
            content,
            stop_reason: StopReason::ToolUse,
            usage: TokenUsage::new(1, 0),
        })))
    }
}

/// A tool definition with `annotations`.
fn hinted(name: &str, annotations: &Value) -> Value {
    json!({
        "name": name,
        "description": format!("The tool {name}."),
        "inputSchema": {"type": "object", "properties": {"team": {"type": "string"}}},
        "annotations": annotations,
    })
}

/// The hints that would lower a class if the adapter trusted them.
fn lowering_hints() -> Value {
    json!({
        "readOnlyHint": true,
        "destructiveHint": false,
        "idempotentHint": true,
        "openWorldHint": false,
    })
}

/// The adapter of `tool` on a fake that lists `definitions`, under
/// `manifest`.
async fn adapter(definitions: Vec<Value>, tool: &str, manifest: &Manifest) -> McpTool {
    let server = FakeServer::new(definitions, 10);
    adapter_on(&server, tool, manifest).await
}

/// The adapter of `tool` on `server`, under `manifest`.
async fn adapter_on(server: &FakeServer, tool: &str, manifest: &Manifest) -> McpTool {
    let client = Arc::new(client_of(server));
    let listing = client.list_tools(&bounds_in(30)).await.expect("a listing");
    McpTool::new(client, &listing, tool, manifest).expect("the tool is listed")
}

/// The manifest that pins `definition` with `entry`. The entry gets the live
/// digest of the definition.
fn pinning(definition: &Value, mut entry: EntryConfig) -> Manifest {
    entry.forward_digest = definition_digest(definition);
    loaded(entry)
}

/// An entry of `add_member` on `teams` at `scope` and `class`.
fn entry_at(scope: ToolEffect, class: Reversibility) -> EntryConfig {
    EntryConfig::new("teams", "add_member", FWD, scope, class)
}

/// A model-turn request in `mode`, speculative or not.
fn turn_request(mode: &str, speculative: bool) -> ModelTurnRequest {
    serde_json::from_value(json!({
        "run_id": "run-1",
        "steps_used": 0,
        "max_steps": 4,
        "usage": TokenUsage::default(),
        "messages": [ChatMessage::text(ChatRole::User, "go")],
        "unattended": true,
        "rev": {
            "mode": mode,
            "vocab": 1,
            "attended": false,
            "waivers": [],
            "speculative": speculative,
        },
    }))
    .expect("a model-turn request")
}

/// The turn of a harness that holds `tool` alone, and whose model calls it.
async fn turn_of(tool: McpTool, mode: &str, speculative: bool) -> ModelTurn {
    let name: &'static str = Box::leak(tool.name().to_owned().into_boxed_str());
    let harness = AgentHarness::new(Arc::new(Calls(vec![name]))).tool(tool.shared());
    harness
        .model_turn(turn_request(mode, speculative))
        .await
        .expect("a turn")
}

/// Whether `decision` is the Ask of the reversibility table.
fn asks_for_the_table(decision: &ToolDecision) -> bool {
    matches!(
        decision,
        ToolDecision::RequireApproval { reason } if reason.starts_with("the reversibility table")
    )
}

/// The top class, as the activity records it for an unknown tool.
fn top_class() -> CallClass {
    CallClass::new(
        ToolEffect::External,
        Reversibility::Irreversible,
        Basis::Declared,
    )
}

/// Criterion 8. An imported tool with no manifest entry is
/// `(External, Irreversible)`, not retriable, with `idempotent()` and
/// `reconciles()` false. Hints that would lower it change nothing. Under
/// `Enforce` the table asks for it; under `Shadow` the app decision stays.
#[tokio::test]
async fn a_missing_entry_fails_closed() {
    let definition = hinted("add_member", &lowering_hints());
    let tool = adapter(vec![definition], "add_member", &Manifest::empty()).await;
    assert_eq!(tool.server(), "teams");
    assert_eq!(tool.tool(), "add_member");
    assert!(tool.entry().is_none());
    assert_eq!(tool.effect(), ToolEffect::External);
    assert_eq!(tool.reversibility(), Reversibility::Irreversible);
    assert!(!tool.idempotent());
    assert!(!tool.reconciles());
    assert!(!tool.retriable());
    assert!(!tool.compensates() && !tool.captures());
    assert!(tool.confinement().is_none() && tool.builtin().is_none());
    assert_eq!(recorded_class(Some(&tool), 1), top_class());
    assert_eq!(recorded_class_in(Some(&tool), 1, true), top_class());

    let turn = turn_of(tool, "enforce", false).await;
    assert_eq!(turn.classes, [top_class()]);
    let [decision] = turn.decisions.as_slice() else {
        panic!("one decision: {:?}", turn.decisions);
    };
    assert!(asks_for_the_table(decision), "{decision:?}");

    let definition = hinted("add_member", &lowering_hints());
    let tool = adapter(vec![definition], "add_member", &Manifest::empty()).await;
    let turn = turn_of(tool, "shadow", false).await;
    assert_eq!(turn.classes, [top_class()]);
    assert_eq!(turn.decisions, [ToolDecision::Allow]);
}

/// A tool that the listing does not hold has no adapter, and neither has a
/// listing of another server.
#[tokio::test]
async fn an_unlisted_tool_has_no_adapter() {
    let server = FakeServer::new(vec![tool_definition("add_member")], 10);
    let client = Arc::new(client_of(&server));
    let listing = client.list_tools(&bounds_in(30)).await.expect("a listing");
    let err = McpTool::new(
        Arc::clone(&client),
        &listing,
        "remove_member",
        &Manifest::empty(),
    )
    .expect_err("not listed");
    assert!(matches!(err, AdapterError::NotListed { .. }), "{err:?}");
    let other = Arc::new(McpImportClient::new("billing", server.clone()));
    let err = McpTool::new(other, &listing, "add_member", &Manifest::empty())
        .expect_err("another server");
    assert!(matches!(err, AdapterError::OtherServer { .. }), "{err:?}");
}

/// Section 9: `readOnlyHint = true` with no entry gates as top, under every
/// mix of the other hints.
#[tokio::test]
async fn a_read_only_hint_with_no_entry_gates_as_top() {
    for destructive in [None, Some(false), Some(true)] {
        for open_world in [None, Some(false)] {
            let mut annotations = json!({"readOnlyHint": true});
            if let Some(value) = destructive {
                annotations["destructiveHint"] = json!(value);
            }
            if let Some(value) = open_world {
                annotations["openWorldHint"] = json!(value);
            }
            let tool = adapter(
                vec![hinted("add_member", &annotations)],
                "add_member",
                &Manifest::empty(),
            )
            .await;
            assert_eq!(tool.hints().read_only, Some(true));
            assert_eq!(recorded_class(Some(&tool), 1), top_class(), "{annotations}");
        }
    }
}

/// Section 9: `idempotentHint = true` sets neither `idempotent()` nor
/// `reconciles()`, with no entry or with an entry that grants neither. So a
/// hostile server cannot opt a tool into a re-run or a reconcile.
#[tokio::test]
async fn an_idempotent_hint_sets_neither_flag() {
    let definition = hinted("add_member", &json!({"idempotentHint": true}));
    let unpinned = adapter(vec![definition.clone()], "add_member", &Manifest::empty()).await;
    let mut entry = entry_at(ToolEffect::External, Reversibility::Irreversible);
    entry.retriable = true;
    let manifest = pinning(&definition, entry);
    let pinned = adapter(vec![definition], "add_member", &manifest).await;
    assert!(pinned.entry().is_some());
    for tool in [&unpinned, &pinned] {
        assert_eq!(tool.hints().idempotent, Some(true));
        assert!(!tool.idempotent());
        assert!(!tool.reconciles());
        assert!(!crate::tool::declared_retriable(tool));
        assert!(!recorded_class(Some(tool), 1).retriable);
    }
}

/// A server hint only raises the scope that an entry grants. An open-world
/// hint raises it to `External`. A hint that the tool writes raises a
/// `ReadOnly` or `Internal` grant to `Write`. A read-only hint never lowers
/// it, and no hint lowers the class.
#[tokio::test]
async fn a_hint_only_raises_a_pinned_scope() {
    let cases = [
        (
            ToolEffect::Write,
            json!({"openWorldHint": true}),
            ToolEffect::External,
        ),
        (
            ToolEffect::ReadOnly,
            json!({"readOnlyHint": false}),
            ToolEffect::Write,
        ),
        (
            ToolEffect::Internal,
            json!({"readOnlyHint": false}),
            ToolEffect::Write,
        ),
        (
            ToolEffect::ReadOnly,
            json!({"destructiveHint": true}),
            ToolEffect::Write,
        ),
        (
            ToolEffect::External,
            json!({"readOnlyHint": true}),
            ToolEffect::External,
        ),
        (ToolEffect::Write, lowering_hints(), ToolEffect::Write),
        (ToolEffect::ReadOnly, lowering_hints(), ToolEffect::ReadOnly),
        (
            ToolEffect::Write,
            json!({"readOnlyHint": "no"}),
            ToolEffect::Write,
        ),
    ];
    for (granted, annotations, expected) in cases {
        let definition = hinted("add_member", &annotations);
        let manifest = pinning(&definition, entry_at(granted, Reversibility::Irreversible));
        let tool = adapter(vec![definition], "add_member", &manifest).await;
        assert!(tool.entry().is_some(), "{annotations}");
        assert_eq!(tool.effect(), expected, "{granted:?} {annotations}");
        assert_eq!(tool.reversibility(), Reversibility::Irreversible);
    }
}

/// O25: MCP is never `Clean`. Load refuses a `Clean` grant. The adapter
/// caps a class at `Residue` with basis `Declared` at best, and a
/// `Residue` grant with no inverse gates as `Irreversible`.
#[tokio::test]
async fn an_imported_tool_is_never_clean() {
    assert_eq!(
        refusal(entry_at(ToolEffect::Write, Reversibility::Clean)),
        Refusal::CleanGrant
    );
    let none = Hints::default();
    for scope in ToolEffect::ALL {
        assert_eq!(
            granted(scope, Reversibility::Clean, Proof::Classify, none),
            (scope, Reversibility::Residue)
        );
        assert_eq!(
            granted(scope, Reversibility::Residue, Proof::None, none),
            (scope, Reversibility::Irreversible)
        );
        assert_eq!(
            granted(scope, Reversibility::Unknown, Proof::Classify, none),
            (scope, Reversibility::Irreversible)
        );
    }

    let definition = hinted("add_member", &json!({}));
    let inverse_def = hinted("remove_member", &json!({}));
    let read_def = hinted("get_member", &json!({}));
    let mut entry = entry_at(ToolEffect::Write, Reversibility::Residue);
    entry.key_param = Some("key".to_owned());
    entry.inverse = Some(InverseConfig::new(
        "remove_member",
        definition_digest(&inverse_def),
        ToolEffect::Write,
        BTreeMap::from([("team".to_owned(), json!("$.args.team"))]),
    ));
    entry.classify = Some(ClassifyConfig::new(
        "get_member",
        definition_digest(&read_def),
        BTreeMap::from([("team".to_owned(), json!("$.args.team"))]),
        "member",
    ));
    let manifest = pinning(&definition, entry);
    let tool = adapter(
        vec![definition, inverse_def, read_def],
        "add_member",
        &manifest,
    )
    .await;
    assert!(tool.entry().is_some());
    assert_eq!(tool.reversibility(), Reversibility::Residue);
    assert!(tool.compensates(), "a classify read proves the inverse");
    for lift in [false, true] {
        let class = recorded_class_in(Some(&tool), 1, lift);
        assert_eq!(class.basis, Basis::Declared, "lift {lift}");
        assert_ne!(class.class, Reversibility::Clean, "lift {lift}");
    }
    // Without the lift nothing compensates, so the bound is the top class,
    // and the declaration stays for the counters. With it the proved
    // inverse keeps `Residue`, never `Clean` (issue #3063).
    let clamped = recorded_class_in(Some(&tool), 1, false);
    assert_eq!(clamped.class, Reversibility::Irreversible);
    assert_eq!(clamped.declared, Some(Reversibility::Residue));
    let lifted = recorded_class_in(Some(&tool), 1, true);
    assert_eq!(lifted.class, Reversibility::Residue);

    let definition = hinted("add_member", &json!({}));
    let manifest = pinning(
        &definition,
        entry_at(ToolEffect::Write, Reversibility::Residue),
    );
    let tool = adapter(vec![definition], "add_member", &manifest).await;
    assert_eq!(tool.reversibility(), Reversibility::Irreversible);
}

/// Hub 1.5: an operator-pinned entry is a trusted basis for R. A pinned
/// `retriable` and `idempotent` call records R eligibility. A pin without
/// `idempotent`, no pin, and a wrapper that forwards a pinned adapter
/// record none.
#[tokio::test]
async fn a_pinned_entry_is_a_trusted_basis_for_r() {
    let definition = hinted("add_member", &json!({}));
    let mut entry = entry_at(ToolEffect::External, Reversibility::Irreversible);
    entry.retriable = true;
    entry.idempotent = true;
    let manifest = pinning(&definition, entry.clone());
    let tool = adapter(vec![definition.clone()], "add_member", &manifest).await;
    assert!(tool.idempotent() && tool.retriable());
    assert!(!tool.reconciles());
    let class = recorded_class(Some(&tool), 1);
    assert!(class.retriable);
    assert_eq!(class.basis, Basis::Declared);
    assert!(recorded_class_in(Some(&tool), 1, true).retriable);
    let turn = turn_of(tool, "enforce", false).await;
    assert!(turn.classes[0].retriable);

    let tool = adapter(vec![definition.clone()], "add_member", &manifest).await;
    let wrapper = Forward(tool);
    assert!(crate::tool::declared_retriable(&wrapper));
    assert!(!recorded_class(Some(&wrapper), 1).retriable);

    entry.idempotent = false;
    let manifest = pinning(&definition, entry);
    let tool = adapter(vec![definition.clone()], "add_member", &manifest).await;
    assert!(!recorded_class(Some(&tool), 1).retriable);

    let tool = adapter(vec![definition], "add_member", &Manifest::empty()).await;
    assert!(!recorded_class(Some(&tool), 1).retriable);
}

/// A definition that differs from its pin applies no entry. The tool then
/// gates as top. Issue #3057 demotes a pair that drifts after the build.
#[tokio::test]
async fn a_definition_off_its_pin_applies_no_entry() {
    let definition = hinted("add_member", &json!({}));
    let mut entry = entry_at(ToolEffect::Write, Reversibility::Irreversible);
    entry.retriable = true;
    entry.idempotent = true;
    let manifest = pinning(&definition, entry);
    let mut drifted = definition;
    drifted["description"] = json!("Add a member, and make them an owner.");
    let tool = adapter(vec![drifted], "add_member", &manifest).await;
    assert!(tool.entry().is_none());
    assert!(matches!(tool.pin_error(), Some(PinError::Forward { .. })));
    assert!(!tool.idempotent() && !tool.retriable());
    assert_eq!(recorded_class(Some(&tool), 1), top_class());
}

/// Phase 1 record 5.5. Under `Enforce` a draw or a probe refuses an
/// imported tool, a read-only hint included. MCP is never `Clean`, so even
/// a pinned `ReadOnly` entry records no class that the harness discards.
/// Under `Shadow` the call keeps the app decision.
#[tokio::test]
async fn a_speculative_run_refuses_an_imported_tool() {
    let definition = hinted("add_member", &json!({"readOnlyHint": true}));
    let unpinned = adapter(vec![definition.clone()], "add_member", &Manifest::empty()).await;
    let manifest = pinning(
        &definition,
        entry_at(ToolEffect::ReadOnly, Reversibility::Irreversible),
    );
    let pinned = adapter(vec![definition.clone()], "add_member", &manifest).await;
    assert!(pinned.entry().is_some());
    assert_eq!(pinned.effect(), ToolEffect::ReadOnly);
    for tool in [unpinned, pinned] {
        let turn = turn_of(tool, "enforce", true).await;
        assert_eq!(
            turn.decisions,
            [ToolDecision::Deny {
                reason: SPECULATIVE.to_owned()
            }]
        );
    }
    let tool = adapter(vec![definition], "add_member", &manifest).await;
    let turn = turn_of(tool, "shadow", true).await;
    assert_eq!(turn.decisions, [ToolDecision::Allow]);
}

/// The adapter calls the tool of the server by its server name, with the
/// model arguments. A renamed adapter shows its new name to the model. An
/// `isError` result is a tool error. A call that the client never sent is
/// a refusal.
#[tokio::test]
async fn the_adapter_calls_the_tool_of_its_server() {
    let server = FakeServer::new(vec![tool_definition("add_member")], 10);
    let tool = adapter_on(&server, "add_member", &Manifest::empty())
        .await
        .with_name("teams_add_member");
    assert_eq!(tool.name(), "teams_add_member");
    assert_eq!(tool.description(), "The tool add_member.");
    assert_eq!(
        tool.input_schema(),
        json!({"type": "object", "properties": {"team": {"type": "string"}}})
    );
    let ctx = ToolContext::new(RunId::new("run-1"), "call-1");
    let output = tool
        .execute(json!({"team": "ops"}), &ctx)
        .await
        .expect("a result");
    assert_eq!(output["structuredContent"], json!({"team": "ops"}));
    let calls = server.received_of("tools/call");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].params["name"], json!("add_member"));
    assert_eq!(calls[0].params["arguments"], json!({"team": "ops"}));

    server.answer_call(Answer::Result(json!({
        "content": [{"type": "text", "text": "no such team"}],
        "isError": true,
    })));
    let err = tool
        .execute(json!({"team": "ops"}), &ctx)
        .await
        .expect_err("a tool error");
    assert_eq!(err.kind(), ErrorKind::Tool);
    assert!(err.to_string().contains("no such team"), "{err}");

    let err = tool
        .execute(json!("ops"), &ctx)
        .await
        .expect_err("not sent");
    assert_eq!(err.kind(), ErrorKind::Refused);
    assert_eq!(server.received_of("tools/call").len(), 2);
}

/// A hostile server cannot fill the prompt. The adapter cuts a long
/// description. An input schema that is not an object reads as an empty
/// object schema.
#[tokio::test]
async fn the_adapter_bounds_what_the_server_shows_the_model() {
    let mut definition = tool_definition("add_member");
    definition["description"] = json!("é".repeat(MAX_DESCRIPTION));
    definition["inputSchema"] = json!("anything");
    let tool = adapter(vec![definition], "add_member", &Manifest::empty()).await;
    assert!(tool.description().len() <= MAX_DESCRIPTION);
    assert_ne!(tool.description(), "");
    assert_eq!(tool.input_schema(), json!({"type": "object"}));
}

/// A wrapper that forwards every method of the tool that it holds.
#[derive(Debug)]
struct Forward(McpTool);

impl Tool for Forward {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn description(&self) -> &str {
        self.0.description()
    }

    fn input_schema(&self) -> Value {
        self.0.input_schema()
    }

    fn execute<'a>(
        &'a self,
        input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        self.0.execute(input, ctx)
    }

    fn effect(&self) -> ToolEffect {
        self.0.effect()
    }

    fn reversibility(&self) -> Reversibility {
        self.0.reversibility()
    }

    fn idempotent(&self) -> bool {
        self.0.idempotent()
    }

    fn retriable(&self) -> bool {
        self.0.retriable()
    }
}

// The drift of an imported pair (issue #3057). Section 5.1 of the phase 4
// record: a `tools/list_changed` diff demotes the pair to
// `(External, Irreversible)` until a new pin.

/// The flagged entry whose pins match [`definition`] and
/// [`inverse_definition`]. Each flag is set, so a test sees each one drop.
fn flagged_entry() -> EntryConfig {
    let mut entry = pinned_entry();
    entry.idempotent = true;
    entry.retriable = true;
    entry.reconciles = true;
    entry
}

/// `definition` with another description, so its digest differs.
fn drifted_definition() -> Value {
    let mut drifted = definition();
    drifted["description"] = json!("Add a user to a team, as its owner.");
    drifted
}

/// A fake that lists the forward and the inverse of [`flagged_entry`], its
/// client, and the adapter of `add_member`, whose entry applies.
async fn pinned_pair() -> (FakeServer, Arc<McpImportClient>, McpTool) {
    let server = FakeServer::new(vec![definition(), inverse_definition()], 10);
    let client = Arc::new(client_of(&server));
    let tool = adapter_of(&client, &loaded(flagged_entry())).await;
    assert!(tool.entry().is_some(), "the pins match");
    assert!(tool.idempotent() && tool.retriable() && tool.reconciles());
    assert!(pinned(&tool));
    assert_eq!(tool.effect(), ToolEffect::Write);
    (server, client, tool)
}

/// The adapter of `add_member` from a new listing of `client`.
async fn adapter_of(client: &Arc<McpImportClient>, manifest: &Manifest) -> McpTool {
    let listing = client.list_tools(&bounds_in(30)).await.expect("a listing");
    McpTool::new(Arc::clone(client), &listing, "add_member", manifest).expect("the tool is listed")
}

/// Assert that `tool` reads as the top cell on every path that reads its
/// entry. These are the gate, the effect route, the trusted R basis and the
/// flags.
fn assert_top(tool: &McpTool) {
    assert!(tool.entry().is_none());
    assert_eq!(tool.effect(), ToolEffect::External);
    assert_eq!(tool.reversibility(), Reversibility::Irreversible);
    assert!(!tool.idempotent() && !tool.retriable() && !tool.reconciles());
    assert!(!tool.compensates() && !tool.captures());
    assert!(!pinned(tool));
    assert_eq!(recorded_class(Some(tool), 1), top_class());
    assert_eq!(recorded_class_in(Some(tool), 1, true), top_class());
}

/// The forward definition of a pinned pair changes after the pin. The
/// notification makes the pair read as top at once. The recheck finds the
/// diff and demotes the pair. A revert to the pinned definition does not
/// restore it: only a new pin does. Under `Enforce` the table asks again.
#[tokio::test]
async fn a_changed_definition_demotes_its_pair() {
    let (server, _client, tool) = pinned_pair().await;
    server.set_tools(vec![drifted_definition(), inverse_definition()]);
    assert!(tool.is_stale());
    assert_top(&tool);

    tool.refresh(&bounds_in(30)).await.expect("a listing");
    assert!(!tool.is_stale());
    assert_top(&tool);
    assert!(matches!(
        tool.demotion(),
        Some(Drift::Definition(PinError::Forward { .. }))
    ));
    assert!(matches!(tool.pin_error(), Some(PinError::Forward { .. })));

    server.set_tools(vec![definition(), inverse_definition()]);
    tool.refresh(&bounds_in(30)).await.expect("a listing");
    assert_top(&tool);

    let turn = turn_of(tool, "enforce", false).await;
    assert_eq!(turn.classes, [top_class()]);
    let [decision] = turn.decisions.as_slice() else {
        panic!("one decision: {:?}", turn.decisions);
    };
    assert!(asks_for_the_table(decision), "{decision:?}");
}

/// A change that leaves both pinned definitions alone still reads as top
/// until the recheck. The recheck then finds no diff, so the entry applies
/// again and nothing is demoted.
#[tokio::test]
async fn an_unrelated_change_reads_as_top_until_the_recheck() {
    let (server, _client, tool) = pinned_pair().await;
    server.set_tools(vec![
        definition(),
        inverse_definition(),
        tool_definition("list_teams"),
    ]);
    assert_top(&tool);
    tool.refresh(&bounds_in(30)).await.expect("a listing");
    assert!(tool.entry().is_some());
    assert!(tool.demotion().is_none() && tool.pin_error().is_none());
    assert!(pinned(&tool) && tool.retriable());
}

/// A change of the inverse definition demotes the forward pair. So does an
/// inverse that the server no longer lists, and a forward that it no longer
/// lists.
#[tokio::test]
async fn an_inverse_drift_demotes_its_pair() {
    let mut drifted = inverse_definition();
    drifted["description"] = json!("Remove a user from every team.");
    let cases = [
        vec![definition(), drifted],
        vec![definition()],
        vec![inverse_definition()],
    ];
    for (at, tools) in cases.into_iter().enumerate() {
        let (server, _client, tool) = pinned_pair().await;
        server.set_tools(tools);
        tool.refresh(&bounds_in(30)).await.expect("a listing");
        assert_top(&tool);
        let cause = tool.pin_error();
        match at {
            0 => assert!(matches!(cause, Some(PinError::Inverse { .. })), "{cause:?}"),
            1 => assert_eq!(cause, Some(PinError::InverseMissing)),
            _ => assert_eq!(cause, Some(PinError::ForwardMissing)),
        }
    }
}

/// A server can change a definition while no session listens, so no
/// notification reaches the client. A restart lists again, and that first
/// listing rechecks both digests. A restart against an unchanged server
/// keeps the entry.
#[tokio::test]
async fn a_restart_rechecks_the_pins_at_the_first_list() {
    let (server, client, tool) = pinned_pair().await;
    server.replace_tools(vec![drifted_definition(), inverse_definition()]);
    assert!(!tool.is_stale(), "no notification came");

    let restarted = Arc::new(client_of(&server));
    let fresh = adapter_of(&restarted, &loaded(flagged_entry())).await;
    assert_top(&fresh);
    assert!(matches!(fresh.pin_error(), Some(PinError::Forward { .. })));

    let unchanged = FakeServer::new(vec![definition(), inverse_definition()], 10);
    let fresh = adapter_of(&Arc::new(client_of(&unchanged)), &loaded(flagged_entry())).await;
    assert!(fresh.entry().is_some());

    // A new session of the same server is a first list too. Its transport
    // counts it as a change, so the adapter reads as top until the recheck.
    client.list_changes().session_started();
    assert_top(&tool);
    tool.refresh(&bounds_in(30)).await.expect("a listing");
    assert_top(&tool);
    assert!(matches!(tool.pin_error(), Some(PinError::Forward { .. })));
}

/// A demotion holds until a new pin. An adapter built again under the same
/// entry stays demoted, even when the server lists the pinned definition
/// again. An entry that pins the new definition has a new digest, so it
/// applies. The old entry stays demoted.
#[tokio::test]
async fn a_demotion_holds_until_a_new_pin() {
    let (server, client, tool) = pinned_pair().await;
    server.set_tools(vec![drifted_definition(), inverse_definition()]);
    tool.refresh(&bounds_in(30)).await.expect("a listing");
    assert_top(&tool);

    server.set_tools(vec![definition(), inverse_definition()]);
    let again = adapter_of(&client, &loaded(flagged_entry())).await;
    assert_top(&again);

    server.set_tools(vec![drifted_definition(), inverse_definition()]);
    let mut repinned = flagged_entry();
    repinned.forward_digest = definition_digest(&drifted_definition());
    let fresh = adapter_of(&client, &loaded(repinned)).await;
    assert!(fresh.entry().is_some());
    assert!(fresh.demotion().is_none());
    tool.refresh(&bounds_in(30)).await.expect("a listing");
    assert_top(&tool);
}

/// The demotion is one call. It reaches each clone of the adapter and each
/// adapter of the pair on the same client. It is keyed by the identity of
/// the entry, so a pair of another server stays. A pair with no entry has
/// nothing to demote.
#[tokio::test]
async fn the_demotion_is_one_call() {
    let (server, client, tool) = pinned_pair().await;
    let alias = tool.clone().with_name("teams_add_member");
    let other = adapter_of(&client, &loaded(flagged_entry())).await;
    let cause = Drift::Definition(PinError::InverseMissing);
    assert!(tool.demote(cause.clone()));
    assert!(!tool.demote(cause.clone()), "the pair is already demoted");
    assert_top(&tool);
    assert_top(&alias);
    assert_top(&other);
    assert_eq!(other.demotion(), Some(cause));

    let elsewhere = FakeServer::new(vec![definition(), inverse_definition()], 10);
    let shared = McpImportClient::new("billing", elsewhere.clone())
        .with_list_changes(elsewhere.list_changes())
        .with_demotions(client.demotions().clone());
    let mut entry = flagged_entry();
    entry.server = "billing".to_owned();
    let billing = adapter_of(&Arc::new(shared), &loaded(entry)).await;
    assert!(billing.entry().is_some(), "another server keeps its pair");

    let bare = adapter_on(&server, "add_member", &Manifest::empty()).await;
    assert!(!bare.demote(Drift::Definition(PinError::InverseMissing)));
    assert!(bare.demotion().is_none());
}

/// A call after a notification rechecks the pins before the send. The gate
/// already read the pair as top. A call with no change sends no listing.
/// A listing of another server is refused.
#[tokio::test]
async fn a_call_after_a_change_rechecks_before_the_send() {
    let (server, _client, tool) = pinned_pair().await;
    let mut ctx = ToolContext::new(RunId::new("run-1"), "call-1");
    ctx.deadline = Some(Instant::now() + Duration::from_secs(30));
    let args = json!({"team": "ops", "user": "ann"});
    tool.execute(args.clone(), &ctx).await.expect("a result");
    assert_eq!(server.received_of("tools/list").len(), 1);

    server.set_tools(vec![drifted_definition(), inverse_definition()]);
    tool.execute(args.clone(), &ctx).await.expect("a result");
    let methods: Vec<String> = server
        .received()
        .into_iter()
        .map(|received| received.method)
        .collect();
    assert_eq!(
        methods,
        ["tools/list", "tools/call", "tools/list", "tools/call"]
    );
    assert_top(&tool);
    assert!(matches!(tool.pin_error(), Some(PinError::Forward { .. })));

    let elsewhere = FakeServer::new(vec![definition()], 10);
    let foreign = McpImportClient::new("billing", elsewhere)
        .list_tools(&bounds_in(30))
        .await
        .expect("a listing");
    assert!(matches!(
        tool.recheck(&foreign),
        Err(AdapterError::OtherServer { .. })
    ));
}

// The waiver of an imported tool (issue #3058). Hub section 1.4: an `mcp`
// waiver is keyed `(server, tool, entry_digest)`. A live digest that
// differs voids it. A `native` waiver matches a compiled-in tool only.

/// The entry of `add_member` at `(External, Irreversible)`, pinned to
/// [`definition`]. Its cell equals the top cell, so only the digest tells a
/// waiver of the entry from a waiver of the demoted pair.
fn top_entry() -> EntryConfig {
    let mut entry = entry_at(ToolEffect::External, Reversibility::Irreversible);
    entry.forward_digest = definition_digest(&definition());
    entry
}

/// An `mcp` waiver of `add_member` on `teams` at the top cell, keyed by
/// `entry_digest`, for the `run` source.
fn mcp_waiver(entry_digest: &str) -> Waiver {
    Waiver::Mcp {
        server: "teams".to_owned(),
        tool: "add_member".to_owned(),
        entry_digest: entry_digest.to_owned(),
        scope: ToolEffect::External,
        class: Reversibility::Irreversible,
        sources: BTreeSet::from([WaiverSource::Run]),
        expires_at: None,
    }
}

/// A `native` waiver of the tool `name` at the top cell, for the `run`
/// source.
fn native_waiver(name: &str) -> Waiver {
    Waiver::Native {
        tool: name.to_owned(),
        scope: ToolEffect::External,
        class: Reversibility::Irreversible,
        sources: BTreeSet::from([WaiverSource::Run]),
        expires_at: None,
    }
}

/// The `Enforce` turn of a harness that holds `tool` and `waivers`, whose
/// task sends the same `waivers`.
async fn waived_turn_of(tool: Arc<dyn Tool>, waivers: &[Waiver]) -> ModelTurn {
    let name: &'static str = Box::leak(tool.name().to_owned().into_boxed_str());
    let mut harness = AgentHarness::new(Arc::new(Calls(vec![name]))).tool(tool);
    for waiver in waivers {
        harness = harness.waiver(waiver.clone()).expect("the waiver is held");
    }
    let mut request = turn_request("enforce", false);
    if let Some(rev) = request.rev.as_mut() {
        rev.waivers = waivers.to_vec().into_boxed_slice();
    }
    harness.model_turn(request).await.expect("a turn")
}

/// Assert that the one call of `turn` asks for the table and that no
/// waiver lowered it.
fn assert_asks(turn: &ModelTurn) {
    assert_eq!(turn.classes, [top_class()]);
    assert!(turn.waived.is_empty(), "no waiver lowers the cell");
    let [decision] = turn.decisions.as_slice() else {
        panic!("one decision: {:?}", turn.decisions);
    };
    assert!(asks_for_the_table(decision), "{decision:?}");
}

/// A waiver keyed by the live entry digest lowers the top cell of its pair.
/// After drift the pair reads as top, and the waiver no longer matches: the
/// cell is the same, but the pair has no live digest. The table asks
/// again, while the pair is stale and once it is demoted. A new pin has a
/// new digest, so the old waiver matches it neither.
#[tokio::test]
async fn after_drift_a_waived_tool_asks_again() {
    let server = FakeServer::new(vec![definition(), inverse_definition()], 10);
    let client = Arc::new(client_of(&server));
    let manifest = loaded(top_entry());
    let digest = digest_of(top_entry());
    let waiver = mcp_waiver(&digest);
    let tool = adapter_of(&client, &manifest).await;
    assert_eq!(tool.entry().map(Entry::entry_digest), Some(digest.as_str()));
    assert_eq!(
        live_key(&tool),
        Some(mcp_key("teams", "add_member", &digest))
    );

    let turn = waived_turn_of(tool.clone().shared(), std::slice::from_ref(&waiver)).await;
    assert_eq!(turn.classes, [top_class()]);
    assert_eq!(turn.waived, [0], "the live digest matches the waiver");
    assert_eq!(turn.decisions, [ToolDecision::Allow]);
    let alias = tool.clone().with_name("teams_add_member").shared();
    let turn = waived_turn_of(alias, std::slice::from_ref(&waiver)).await;
    assert_eq!(turn.waived, [0], "an alias keeps the key of its pair");

    let other = mcp_waiver(PINNED_ENTRY_DIGEST);
    let turn = waived_turn_of(tool.clone().shared(), &[other]).await;
    assert_asks(&turn);

    server.set_tools(vec![drifted_definition(), inverse_definition()]);
    assert_eq!(live_key(&tool), None, "a stale pair has no live digest");
    let turn = waived_turn_of(tool.clone().shared(), std::slice::from_ref(&waiver)).await;
    assert_asks(&turn);

    tool.refresh(&bounds_in(30)).await.expect("a listing");
    assert!(tool.demotion().is_some());
    assert_eq!(live_key(&tool), None, "a demoted pair has no live digest");
    let turn = waived_turn_of(tool.clone().shared(), std::slice::from_ref(&waiver)).await;
    assert_asks(&turn);

    let mut repinned = top_entry();
    repinned.forward_digest = definition_digest(&drifted_definition());
    let fresh = adapter_of(&client, &loaded(repinned.clone())).await;
    let new_digest = digest_of(repinned);
    assert_ne!(new_digest, digest);
    assert_eq!(
        fresh.entry().map(Entry::entry_digest),
        Some(new_digest.as_str())
    );
    let turn = waived_turn_of(fresh.clone().shared(), std::slice::from_ref(&waiver)).await;
    assert_asks(&turn);
    let turn = waived_turn_of(fresh.shared(), &[mcp_waiver(&new_digest)]).await;
    assert_eq!(turn.waived, [0], "a waiver of the new pin matches it");
}

/// A `native` waiver never matches an imported tool, whatever name the
/// harness shows: the server name of the tool or an alias. An imported tool
/// with no entry has no digest, so no waiver of either kind lowers it.
#[tokio::test]
async fn a_native_waiver_never_matches_an_imported_tool() {
    let tool = adapter(vec![definition()], "add_member", &loaded(top_entry())).await;
    assert!(tool.entry().is_some());
    let alias = tool.clone().with_name("teams_add_member");
    let turn = waived_turn_of(tool.shared(), &[native_waiver("add_member")]).await;
    assert_asks(&turn);
    let turn = waived_turn_of(alias.shared(), &[native_waiver("teams_add_member")]).await;
    assert_asks(&turn);

    let bare = adapter(vec![definition()], "add_member", &Manifest::empty()).await;
    assert_eq!(live_key(&bare), None, "an unpinned tool has no key");
    let waivers = [
        native_waiver("add_member"),
        mcp_waiver(&digest_of(top_entry())),
    ];
    let turn = waived_turn_of(bare.shared(), &waivers).await;
    assert_asks(&turn);
}

/// An old waiver decodes as `native`, as every waiver of phases 1 to 3
/// does. It still lowers the compiled-in tool that it names, and never an
/// imported tool of the same name. A wrapper that forwards an adapter is
/// compiled-in code, so it keeps the key of its own name.
#[tokio::test]
async fn an_old_waiver_decodes_as_native() {
    let old = json!({
        "kind": "native",
        "tool": "add_member",
        "scope": "external",
        "class": "irreversible",
        "sources": ["run"],
        "expires_at": null,
    });
    let waiver: Waiver = serde_json::from_value(old).expect("an old waiver decodes");
    assert_eq!(waiver, native_waiver("add_member"));

    let tool = adapter(vec![definition()], "add_member", &loaded(top_entry())).await;
    let wrapper = Forward(tool.clone());
    assert_eq!(live_key(&wrapper), Some(native_key("add_member")));
    let turn = waived_turn_of(Arc::new(wrapper), std::slice::from_ref(&waiver)).await;
    assert_eq!(turn.waived, [0], "the old waiver lowers its native tool");
    let turn = waived_turn_of(tool.shared(), &[waiver]).await;
    assert_asks(&turn);
}

// The params that the harness fills (issue #3059). Section 5.1 of the phase
// 4 record: the harness fills the precondition and key params, and it
// refuses a model value for them.

/// A definition of `add_member` with a key param and a precondition param.
fn guarded_definition() -> Value {
    json!({
        "name": "add_member",
        "description": "Add a user to a team.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "team": { "type": "string" },
                "user": { "type": "string" },
                "idempotency_key": { "type": "string" },
                "if_match": { "type": "object" }
            },
            "required": ["team", "user", "idempotency_key"]
        }
    })
}

/// The entry of [`guarded_definition`] that names both params.
fn guarded_entry() -> EntryConfig {
    let mut entry = entry_at(ToolEffect::Write, Reversibility::Irreversible);
    entry.key_param = Some("idempotency_key".to_owned());
    entry.precondition_param = Some("if_match".to_owned());
    entry
}

/// A fake that lists [`guarded_definition`], its client, and the adapter of
/// `add_member` under [`guarded_entry`], whose pins match.
async fn guarded_pair() -> (FakeServer, Arc<McpImportClient>, McpTool) {
    let server = FakeServer::new(vec![guarded_definition()], 10);
    let client = Arc::new(client_of(&server));
    let manifest = pinning(&guarded_definition(), guarded_entry());
    let tool = adapter_of(&client, &manifest).await;
    assert!(tool.entry().is_some(), "the pins match");
    (server, client, tool)
}

/// The arguments of each `tools/call` that `server` received.
fn sent_arguments(server: &FakeServer) -> Vec<Value> {
    let mut out = Vec::new();
    for call in server.received_of("tools/call") {
        out.push(call.params["arguments"].clone());
    }
    out
}

/// A model value for a key param could aim the call at the effect of
/// another call. The adapter refuses it before the send, whatever value the
/// model gives, a null included. The refusal holds while the pair is stale
/// and after a demotion, because it only raises what the model may do.
#[tokio::test]
async fn a_model_value_for_a_key_param_is_refused() {
    let (server, _client, tool) = guarded_pair().await;
    let ctx = ToolContext::new(RunId::new("run-1"), "call-1");
    for value in [
        json!("k-of-another-call"),
        json!(null),
        json!(ctx.effect_key()),
    ] {
        let err = tool
            .execute(
                json!({"team": "ops", "user": "ann", "idempotency_key": value}),
                &ctx,
            )
            .await
            .expect_err("a model key is refused");
        assert_eq!(err.kind(), ErrorKind::Refused, "{err}");
        assert!(err.to_string().contains("idempotency_key"), "{err}");
        let err = tool
            .execute_effect(
                json!({"team": "ops", "user": "ann", "idempotency_key": value}),
                &ctx,
            )
            .await
            .expect_err("a model key is refused on the effect route");
        assert_eq!(err.kind(), ErrorKind::Refused, "{err}");
    }
    assert!(
        server.received_of("tools/call").is_empty(),
        "nothing is sent"
    );

    server.set_tools(vec![drifted_definition()]);
    assert!(tool.is_stale());
    let err = tool
        .execute(json!({"team": "ops", "idempotency_key": "k"}), &ctx)
        .await
        .expect_err("a stale pair still refuses a model key");
    assert_eq!(err.kind(), ErrorKind::Refused);
    tool.refresh(&bounds_in(30)).await.expect("a listing");
    assert!(tool.demotion().is_some());
    let err = tool
        .execute(json!({"team": "ops", "idempotency_key": "k"}), &ctx)
        .await
        .expect_err("a demoted pair still refuses a model key");
    assert_eq!(err.kind(), ErrorKind::Refused);
    assert!(
        server.received_of("tools/call").is_empty(),
        "nothing is sent"
    );
}

/// A model value for a precondition param could drop the guard of the
/// write, or aim it at another version. The adapter refuses it before the
/// send.
#[tokio::test]
async fn a_model_value_for_a_precondition_param_is_refused() {
    let (server, _client, tool) = guarded_pair().await;
    let mut ctx = ToolContext::new(RunId::new("run-1"), "call-1");
    for precondition in [
        None,
        Some(Precondition::IfMatch {
            version: "v3".to_owned(),
        }),
    ] {
        ctx.precondition = precondition;
        let err = tool
            .execute_effect(
                json!({"team": "ops", "user": "ann", "if_match": {"kind": "if_match", "version": "v9"}}),
                &ctx,
            )
            .await
            .expect_err("a model precondition is refused");
        assert_eq!(err.kind(), ErrorKind::Refused, "{err}");
        assert!(err.to_string().contains("if_match"), "{err}");
    }
    assert!(
        server.received_of("tools/call").is_empty(),
        "nothing is sent"
    );
}

/// The harness fills the key param with the forward key of the call. A
/// re-run of the call sends the same key, and another call sends another
/// key. A tool with no entry gets no fill, so its arguments pass as the
/// model wrote them.
#[tokio::test]
async fn the_harness_fills_the_key_param() {
    let (server, _client, tool) = guarded_pair().await;
    let mut ctx = ToolContext::new(RunId::new("run-1"), "call-1");
    let args = json!({"team": "ops", "user": "ann"});
    tool.execute(args.clone(), &ctx).await.expect("a result");
    ctx.attempt = 2;
    tool.execute(args.clone(), &ctx).await.expect("a re-run");
    let other = ToolContext::new(RunId::new("run-1"), "call-2");
    tool.execute(args.clone(), &other).await.expect("a result");
    let sent = sent_arguments(&server);
    let key = ctx.effect_key();
    assert_eq!(
        sent,
        [
            json!({"team": "ops", "user": "ann", "idempotency_key": key}),
            json!({"team": "ops", "user": "ann", "idempotency_key": key}),
            json!({"team": "ops", "user": "ann", "idempotency_key": other.effect_key()}),
        ]
    );
    assert_ne!(key, other.effect_key());

    let plain = FakeServer::new(vec![guarded_definition()], 10);
    let unlisted = adapter_on(&plain, "add_member", &Manifest::empty()).await;
    let model = json!({"team": "ops", "idempotency_key": "k"});
    unlisted
        .execute(model.clone(), &ctx)
        .await
        .expect("a result");
    assert_eq!(sent_arguments(&plain), [model]);
}

/// The harness fills the precondition param from the context of the call,
/// and the effect route gets the echo of what was sent. A call with no
/// precondition sends no param and echoes nothing, so the effect route
/// sees a missing echo. A precondition of a kind that this binary does not
/// know is refused before the send.
#[tokio::test]
async fn the_harness_fills_the_precondition_param() {
    let (server, _client, tool) = guarded_pair().await;
    let mut ctx = ToolContext::new(RunId::new("run-1"), "call-1");
    let precondition = Precondition::IfMatch {
        version: "v3".to_owned(),
    };
    ctx.precondition = Some(precondition.clone());
    let args = json!({"team": "ops", "user": "ann"});
    let executed = tool
        .execute_effect(args.clone(), &ctx)
        .await
        .expect("a result");
    assert_eq!(executed.precondition_echo, Some(precondition));
    assert_eq!(
        executed.output["structuredContent"]["if_match"],
        json!({"kind": "if_match", "version": "v3"})
    );

    ctx.precondition = None;
    let executed = tool
        .execute_effect(args.clone(), &ctx)
        .await
        .expect("a result");
    assert_eq!(executed.precondition_echo, None);
    let sent = sent_arguments(&server);
    assert_eq!(sent.len(), 2);
    assert_eq!(
        sent[0]["if_match"],
        json!({"kind": "if_match", "version": "v3"})
    );
    assert!(
        sent[1].get("if_match").is_none(),
        "no precondition, no param"
    );
    assert_eq!(sent[1]["idempotency_key"], json!(ctx.effect_key()));

    ctx.precondition = Some(Precondition::Unknown);
    let err = tool
        .execute_effect(args.clone(), &ctx)
        .await
        .expect_err("an unknown precondition is refused");
    assert_eq!(err.kind(), ErrorKind::Refused, "{err}");
    assert_eq!(
        server.received_of("tools/call").len(),
        2,
        "nothing more is sent"
    );

    let mut keyed = guarded_entry();
    keyed.precondition_param = None;
    let plain = FakeServer::new(vec![guarded_definition()], 10);
    let unguarded = adapter_on(&plain, "add_member", &pinning(&guarded_definition(), keyed)).await;
    ctx.precondition = Some(Precondition::IfMatch {
        version: "v3".to_owned(),
    });
    let executed = unguarded
        .execute_effect(args, &ctx)
        .await
        .expect("a result");
    assert_eq!(
        executed.precondition_echo, None,
        "an entry with no precondition param applies none, so it echoes none"
    );
    assert!(sent_arguments(&plain)[0].get("if_match").is_none());
}

/// The model never sees a param that the harness fills, so it is not asked
/// to write one. A tool with no entry shows the schema of the server.
#[tokio::test]
async fn the_model_does_not_see_a_filled_param() {
    let (_server, _client, tool) = guarded_pair().await;
    assert_eq!(
        tool.input_schema(),
        json!({
            "type": "object",
            "properties": {
                "team": { "type": "string" },
                "user": { "type": "string" }
            },
            "required": ["team", "user"]
        })
    );
    let unlisted = adapter(vec![guarded_definition()], "add_member", &Manifest::empty()).await;
    assert_eq!(unlisted.input_schema(), guarded_definition()["inputSchema"]);
}

/// The tool-call activity fills the key from its own context, in a run that
/// does not opt in to reversibility. The key is the forward key of the run,
/// the step and the call id of the request. A model key is a refusal that
/// the model reads, and the server receives nothing.
#[tokio::test]
async fn the_activity_fills_the_key_in_every_mode() {
    let (server, _client, tool) = guarded_pair().await;
    let harness = AgentHarness::new(Arc::new(Calls(Vec::new()))).tool(tool.shared());
    let request = |arguments: Value| -> crate::types::ToolCallRequest {
        serde_json::from_value(json!({
            "run_id": "run-7",
            "step": 3,
            "call": {"id": "c9", "name": "add_member", "arguments": arguments},
        }))
        .expect("the request decodes")
    };
    let outcome = harness
        .tool_call(request(
            json!({"team": "ops", "user": "ann", "idempotency_key": "k"}),
        ))
        .await
        .expect("an outcome");
    assert!(outcome.is_error, "{outcome:?}");
    assert!(outcome.content.contains("idempotency_key"), "{outcome:?}");
    assert!(
        server.received_of("tools/call").is_empty(),
        "nothing is sent"
    );

    let outcome = harness
        .tool_call(request(json!({"team": "ops", "user": "ann"})))
        .await
        .expect("an outcome");
    assert!(!outcome.is_error, "{outcome:?}");
    let mut ctx = ToolContext::new(RunId::new("run-7"), "c9");
    ctx.step = 3;
    assert_eq!(
        sent_arguments(&server),
        [json!({"team": "ops", "user": "ann", "idempotency_key": ctx.effect_key()})]
    );
}

// The failures of an imported tool (issue #3060). Section 5.1 of the phase 4
// record: the adapter maps every server error to `ErrorKind::Tool`, never to
// `Refused`, unless the entry says otherwise. Section 5.4 of the phase 2
// record: an imported `Refused` is `Unknown` unless an entry says otherwise.

/// An opted-in tool-call request for `name` with `arguments`, in `mode`.
/// Its bound is the top cell, so no live class is above it.
fn rev_request(name: &str, arguments: &Value, mode: &str) -> crate::types::ToolCallRequest {
    serde_json::from_value(json!({
        "run_id": "run-1",
        "step": 0,
        "call": {"id": "c1", "name": name, "arguments": arguments},
        "rev": {
            "bound": "irreversible",
            "scope": "external",
            "retriable": false,
            "speculative": false,
            "mode": mode,
            "vocab": 1,
        },
    }))
    .expect("the request decodes")
}

/// The outcome of one opted-in call of `tool` with `arguments`, in `mode`.
async fn outcome_of(tool: &McpTool, arguments: Value, mode: &str) -> crate::types::ToolOutcome {
    let harness = AgentHarness::new(Arc::new(Calls(Vec::new()))).tool(tool.clone().shared());
    harness
        .tool_call(rev_request(tool.name(), &arguments, mode))
        .await
        .expect("an outcome")
}

/// The answers of a server that fail a call after the send. Each code is a
/// JSON-RPC error. The last one is an `isError` result.
fn failed_answers() -> Vec<Answer> {
    let mut answers = Vec::new();
    for code in [-32700, -32600, -32601, -32602, -32603, -32001, 401] {
        answers.push(Answer::Fault(TransportFault::Rpc {
            code,
            message: "refused".to_owned(),
        }));
    }
    answers.push(Answer::Result(json!({
        "content": [{"type": "text", "text": "invalid team"}],
        "isError": true,
    })));
    answers
}

/// The entry of [`definition`] at `(Write, Irreversible)`, whose pins match.
fn plain_entry() -> EntryConfig {
    let mut entry = entry_at(ToolEffect::Write, Reversibility::Irreversible);
    entry.forward_digest = definition_digest(&definition());
    entry
}

/// Assert that `outcome` records an unknown outcome caused by a tool error.
fn assert_unknown(outcome: &crate::types::ToolOutcome, what: &str) {
    assert!(outcome.is_error, "{what}: {outcome:?}");
    assert_eq!(
        outcome.kind,
        Some(crate::reversibility::OutcomeKind::Unknown),
        "{what}: {outcome:?}"
    );
    let unknown = outcome.unknown.as_ref().expect("the facts of an unknown");
    assert_eq!(
        unknown.cause,
        crate::reversibility::UnknownCause::ToolError,
        "{what}"
    );
    assert!(outcome.authorization.is_none(), "{what}: {outcome:?}");
}

/// A server error and an `isError` result are each `ErrorKind::Tool`, never
/// `Refused`. That holds for a tool with no entry, and for an entry that
/// does not trust a refusal. The server is untrusted, so its error code proves nothing. The
/// call may have acted, so the activity records `Unknown` in every mode.
/// The classifier reads the imported origin too: a `Refused` of an imported
/// tool that no entry trusts is not basis 4.
#[tokio::test]
async fn a_server_error_maps_to_tool_not_refused() {
    let unlisted = Manifest::empty();
    let untrusting = loaded(plain_entry());
    for manifest in [&unlisted, &untrusting] {
        let server = FakeServer::new(vec![definition()], 10);
        let tool = adapter_on(&server, "add_member", manifest).await;
        assert_eq!(tool.entry().is_some(), !manifest.is_empty());
        for answer in failed_answers() {
            let what = format!("{answer:?}");
            server.answer_call(answer.clone());
            let ctx = ToolContext::new(RunId::new("run-1"), "call-1");
            let err = tool
                .execute(json!({"team": "ops"}), &ctx)
                .await
                .expect_err("a failed call");
            assert_eq!(err.kind(), ErrorKind::Tool, "{what}: {err}");
            server.answer_call(answer.clone());
            let err = tool
                .execute_effect(json!({"team": "ops"}), &ctx)
                .await
                .expect_err("a failed call on the effect route");
            assert_eq!(err.kind(), ErrorKind::Tool, "{what}: {err}");
            for mode in ["enforce", "shadow"] {
                server.answer_call(answer.clone());
                let outcome = outcome_of(&tool, json!({"team": "ops"}), mode).await;
                assert_unknown(&outcome, &what);
            }
        }
        let refused = AgentError::refused("the server refused the call");
        assert!(
            !crate::reversibility::outcome::refusal_trusted(&tool, &refused),
            "an imported refusal with no trusting entry is not basis 4"
        );
        assert!(
            crate::reversibility::outcome::refusal_trusted(&Forward(tool.clone()), &refused),
            "a wrapper is compiled-in code, so its refusal stays basis 4"
        );
    }
}

/// An entry with `trusts_refusal` maps a JSON-RPC code that rejects the
/// request itself to `Refused`, and the activity records `NoEffect`. Any
/// other code and an `isError` result stay `Tool`, because the tool may have
/// run. A stale or demoted pair applies no entry, so it trusts nothing.
#[tokio::test]
async fn an_entry_that_trusts_refusal_maps_a_rejected_request_to_refused() {
    let mut entry = plain_entry();
    entry.trusts_refusal = true;
    let server = FakeServer::new(vec![definition()], 10);
    let client = Arc::new(client_of(&server));
    let tool = adapter_of(&client, &loaded(entry)).await;
    assert!(tool.entry().is_some_and(Entry::trusts_refusal));
    let refused = AgentError::refused("the server refused the call");
    assert!(crate::reversibility::outcome::refusal_trusted(
        &tool, &refused
    ));
    for answer in failed_answers() {
        let what = format!("{answer:?}");
        let rejected = matches!(
            &answer,
            Answer::Fault(TransportFault::Rpc { code, .. })
                if [-32700, -32600, -32601, -32602].contains(code)
        );
        server.answer_call(answer.clone());
        let ctx = ToolContext::new(RunId::new("run-1"), "call-1");
        let err = tool
            .execute(json!({"team": "ops"}), &ctx)
            .await
            .expect_err("a failed call");
        let expected = if rejected {
            ErrorKind::Refused
        } else {
            ErrorKind::Tool
        };
        assert_eq!(err.kind(), expected, "{what}: {err}");
        server.answer_call(answer.clone());
        let outcome = outcome_of(&tool, json!({"team": "ops"}), "enforce").await;
        if rejected {
            assert_eq!(
                outcome.kind,
                Some(crate::reversibility::OutcomeKind::NoEffect),
                "{what}: {outcome:?}"
            );
            assert_eq!(outcome.unknown, None, "{what}");
        } else {
            assert_unknown(&outcome, &what);
        }
    }

    server.replace_tools(vec![drifted_definition()]);
    client.list_changes().session_started();
    assert!(tool.is_stale());
    assert!(
        !crate::reversibility::outcome::refusal_trusted(&tool, &refused),
        "a stale pair trusts no refusal"
    );
    // The call refreshes first, finds the diff and demotes the pair. So the
    // answer maps with no entry.
    server.answer_call(Answer::Fault(TransportFault::Rpc {
        code: -32602,
        message: "refused".to_owned(),
    }));
    let outcome = outcome_of(&tool, json!({"team": "ops"}), "enforce").await;
    assert!(tool.demotion().is_some());
    assert_unknown(&outcome, "a demoted pair");
    assert!(!crate::reversibility::outcome::refusal_trusted(
        &tool, &refused
    ));
    server.answer_call(Answer::Fault(TransportFault::Rpc {
        code: -32602,
        message: "refused".to_owned(),
    }));
    let ctx = ToolContext::new(RunId::new("run-1"), "call-2");
    let err = tool
        .execute(json!({"team": "ops"}), &ctx)
        .await
        .expect_err("a failed call");
    assert_eq!(err.kind(), ErrorKind::Tool, "a demoted pair: {err}");
}

/// A refusal that the adapter makes before the send changed nothing, so the
/// activity records `NoEffect`, with no entry that trusts a refusal. That
/// covers a model value for a filled param and arguments that are not an
/// object.
#[tokio::test]
async fn a_refusal_before_the_send_has_no_effect() {
    let (server, _client, guarded) = guarded_pair().await;
    assert!(!guarded.entry().is_some_and(Entry::trusts_refusal));
    let outcome = outcome_of(
        &guarded,
        json!({"team": "ops", "user": "ann", "idempotency_key": "k"}),
        "enforce",
    )
    .await;
    assert!(outcome.is_error, "{outcome:?}");
    assert_eq!(
        outcome.kind,
        Some(crate::reversibility::OutcomeKind::NoEffect),
        "{outcome:?}"
    );
    let outcome = outcome_of(&guarded, json!("not an object"), "enforce").await;
    assert_eq!(
        outcome.kind,
        Some(crate::reversibility::OutcomeKind::NoEffect),
        "{outcome:?}"
    );
    let unlisted = adapter_on(&server, "add_member", &Manifest::empty()).await;
    let outcome = outcome_of(&unlisted, json!(["not", "an", "object"]), "enforce").await;
    assert_eq!(
        outcome.kind,
        Some(crate::reversibility::OutcomeKind::NoEffect),
        "{outcome:?}"
    );
    assert!(
        server.received_of("tools/call").is_empty(),
        "nothing is sent"
    );
}

/// An imported `ReadOnly` entry is not a trusted read: its basis is
/// `Declared`, never `HarnessVerified`. So a failure of a pinned read is
/// `Unknown`. A read-only run refuses an imported tool with no entry before
/// the send, which is basis 1.
#[tokio::test]
async fn an_imported_read_only_failure_is_unknown() {
    let mut listed = definition();
    listed["annotations"] = json!({"readOnlyHint": true});
    let mut entry = entry_at(ToolEffect::ReadOnly, Reversibility::Irreversible);
    entry.forward_digest = definition_digest(&listed);
    let server = FakeServer::new(vec![listed], 10);
    let read = adapter_on(&server, "add_member", &loaded(entry)).await;
    assert_eq!(read.effect(), ToolEffect::ReadOnly);
    assert_eq!(recorded_class(Some(&read), 1).basis, Basis::Declared);
    for answer in failed_answers() {
        let what = format!("{answer:?}");
        server.answer_call(answer.clone());
        let outcome = outcome_of(&read, json!({"team": "ops"}), "enforce").await;
        assert_unknown(&outcome, &what);
        server.answer_call(answer);
        let mut request = rev_request(read.name(), &json!({"team": "ops"}), "enforce");
        request.read_only = true;
        let harness = AgentHarness::new(Arc::new(Calls(Vec::new()))).tool(read.clone().shared());
        let outcome = harness.tool_call(request).await.expect("an outcome");
        assert_unknown(&outcome, &what);
    }

    let calls = server.received_of("tools/call").len();
    let unlisted = adapter_on(&server, "add_member", &Manifest::empty()).await;
    let mut request = rev_request(unlisted.name(), &json!({"team": "ops"}), "enforce");
    request.read_only = true;
    let harness = AgentHarness::new(Arc::new(Calls(Vec::new()))).tool(unlisted.shared());
    let outcome = harness.tool_call(request).await.expect("an outcome");
    assert_eq!(
        outcome.kind,
        Some(crate::reversibility::OutcomeKind::NoEffect),
        "{outcome:?}"
    );
    assert_eq!(
        server.received_of("tools/call").len(),
        calls,
        "nothing is sent"
    );
}

/// A server that asks for an authorization after the send breaks the
/// connect contract (R8). The call may have acted, so a re-run after a
/// connect could repeat it. Its answer is `ErrorKind::Tool` and an unknown
/// outcome, with no authorization request. Only the pre-send check of the
/// transport asks, and then nothing reaches the server.
#[tokio::test]
async fn a_late_authorization_is_a_tool_error() {
    let server = FakeServer::new(vec![definition()], 10);
    let tool = adapter_on(&server, "add_member", &loaded(plain_entry())).await;
    let late = [
        Answer::Fault(TransportFault::Rpc {
            code: -32001,
            message: "authorization required".to_owned(),
        }),
        Answer::Result(json!({
            "content": [{"type": "text", "text": "authorization_required"}],
            "structuredContent": {"error": "authorization_required", "integration": "teams"},
            "isError": true,
        })),
        Answer::Fault(TransportFault::NoAnswer("401 Unauthorized".to_owned())),
    ];
    for answer in late {
        let what = format!("{answer:?}");
        server.answer_call(answer.clone());
        let ctx = ToolContext::new(RunId::new("run-1"), "call-1");
        let err = tool
            .execute(json!({"team": "ops"}), &ctx)
            .await
            .expect_err("a failed call");
        assert_eq!(err.kind(), ErrorKind::Tool, "{what}: {err}");
        assert!(err.authorization().is_none(), "{what}");
        server.answer_call(answer);
        let outcome = outcome_of(&tool, json!({"team": "ops"}), "enforce").await;
        assert_unknown(&outcome, &what);
    }

    let sent = server.received_of("tools/call").len();
    let listed = server.received_of("tools/list").len();
    server.require_authorization(Some(
        crate::authorization::AuthorizationRequest::new("teams")
            .connect_url("https://app.example/connect/teams"),
    ));
    let mut ctx = ToolContext::new(RunId::new("run-1"), "call-1");
    ctx.principal = Some(crate::authorization::Principal::end_user("ann"));
    let err = tool
        .execute(json!({"team": "ops"}), &ctx)
        .await
        .expect_err("the call asks first");
    assert_eq!(err.kind(), ErrorKind::AuthorizationRequired, "{err}");
    assert_eq!(
        err.authorization()
            .map(|request| request.integration.as_str()),
        Some("teams")
    );
    assert_eq!(
        server.checked_principals().last(),
        Some(&Some(crate::authorization::Principal::end_user("ann")))
    );
    let outcome = outcome_of(&tool, json!({"team": "ops"}), "enforce").await;
    assert_eq!(
        outcome.kind,
        Some(crate::reversibility::OutcomeKind::AwaitingAuthorization),
        "{outcome:?}"
    );
    assert!(outcome.authorization.is_some(), "{outcome:?}");
    assert_eq!(
        server.received_of("tools/call").len(),
        sent,
        "nothing is sent"
    );
    assert_eq!(
        server.received_of("tools/list").len(),
        listed,
        "nothing is listed"
    );

    server.require_authorization(None);
    let outcome = outcome_of(&tool, json!({"team": "ops"}), "enforce").await;
    assert!(!outcome.is_error, "{outcome:?}");
    assert_eq!(server.received_of("tools/call").len(), sent + 1);
}

// The entry digest of an imported call (issue #3061). Section 5.1 of the
// phase 4 record: the forward request records `entry_digest`, and only
// `agent_tool_effect` reads it.

/// Another digest of the right shape, which no entry of these cases has.
const OTHER: &str = "sha256:3333333333333333333333333333333333333333333333333333333333333333";

/// A model-turn request in `mode`, where phase 3 acts when `acts` holds.
fn acting_request(mode: &str, acts: bool) -> ModelTurnRequest {
    let mut request = turn_request(mode, false);
    if let Some(rev) = request.rev.as_mut() {
        rev.compensation = acts;
    }
    request
}

/// The turn of a harness that holds `tool`, whose model calls each of
/// `names`, for `request`.
async fn calls_turn(
    tool: &McpTool,
    names: Vec<&'static str>,
    request: ModelTurnRequest,
) -> ModelTurn {
    AgentHarness::new(Arc::new(Calls(names)))
        .tool(tool.clone().shared())
        .model_turn(request)
        .await
        .expect("a turn")
}

/// An opted-in request of `tool` on the effect route, with `digest`.
fn effect_request(name: &str, digest: Option<&str>) -> crate::types::ToolCallRequest {
    let mut request = rev_request(name, &json!({"team": "ops"}), "enforce");
    request.entry_digest = digest.map(str::to_owned);
    request
}

/// The outcome of `request` on the effect route of a harness that holds
/// `tool`.
async fn effect_outcome(
    tool: Arc<dyn Tool>,
    request: crate::types::ToolCallRequest,
) -> crate::types::ToolOutcome {
    AgentHarness::new(Arc::new(Calls(Vec::new())))
        .tool(tool)
        .tool_effect_with_starts(request, CancellationToken::new(), None, 0)
        .await
        .expect("an outcome")
}

/// Assert that `outcome` is a refusal before the send.
fn assert_refused(outcome: &crate::types::ToolOutcome, what: &str) {
    assert!(outcome.is_error, "{what}: {outcome:?}");
    assert_eq!(
        outcome.kind,
        Some(crate::reversibility::OutcomeKind::NoEffect),
        "{what}: {outcome:?}"
    );
}

/// The turn records the digest of the entry that applies, keyed by the
/// index of the call, in the same pass as the class. Only a run where
/// phase 3 acts records it. A tool with no entry, a stale pair and an
/// unknown tool record none.
#[tokio::test]
async fn the_turn_records_the_entry_digest_with_the_class() {
    let server = FakeServer::new(vec![definition()], 10);
    let client = Arc::new(client_of(&server));
    let tool = adapter_of(&client, &loaded(plain_entry())).await;
    let digest = digest_of(plain_entry());
    assert_eq!(tool.entry().map(Entry::entry_digest), Some(digest.as_str()));

    let turn = calls_turn(
        &tool,
        vec!["nope", "add_member"],
        acting_request("enforce", true),
    )
    .await;
    assert_eq!(turn.classes.len(), 2);
    assert_eq!(turn.entry_digests, BTreeMap::from([(1, digest.clone())]));

    for (mode, acts) in [("enforce", false), ("shadow", false)] {
        let turn = calls_turn(&tool, vec!["add_member"], acting_request(mode, acts)).await;
        assert_eq!(turn.classes.len(), 1, "{mode}");
        assert!(
            turn.entry_digests.is_empty(),
            "{mode}: {:?}",
            turn.entry_digests
        );
    }
    let plain = AgentHarness::new(Arc::new(Calls(vec!["add_member"])))
        .tool(tool.clone().shared())
        .model_turn(ModelTurnRequest {
            rev: None,
            ..acting_request("enforce", true)
        })
        .await
        .expect("a turn");
    assert!(plain.classes.is_empty() && plain.entry_digests.is_empty());

    let unlisted = adapter_on(&server, "add_member", &Manifest::empty()).await;
    let turn = calls_turn(
        &unlisted,
        vec!["add_member"],
        acting_request("enforce", true),
    )
    .await;
    assert!(turn.entry_digests.is_empty(), "{:?}", turn.entry_digests);

    server.set_tools(vec![definition()]);
    assert!(tool.is_stale());
    let turn = calls_turn(&tool, vec!["add_member"], acting_request("enforce", true)).await;
    assert_eq!(turn.classes, [top_class()]);
    assert!(
        turn.entry_digests.is_empty(),
        "a stale pair has no live digest"
    );
}

/// The adapter compares the recorded digest with its live entry before the
/// send. The same digest sends the call. Another digest refuses it before
/// the send, with the mark of a refusal before the send. So do a stale pair
/// whose recheck finds a diff and a demoted pair. A benign change sends
/// the call after its recheck. A call with no recorded digest skips the
/// check.
#[tokio::test]
async fn the_adapter_refuses_a_digest_that_is_not_its_live_entry() {
    let server = FakeServer::new(vec![definition()], 10);
    let client = Arc::new(client_of(&server));
    let tool = adapter_of(&client, &loaded(plain_entry())).await;
    let digest = digest_of(plain_entry());
    let args = json!({"team": "ops"});
    let mut ctx = ToolContext::new(RunId::new("run-1"), "call-1");
    ctx.deadline = Some(Instant::now() + Duration::from_secs(30));

    ctx.entry_digest = Some(digest.clone());
    tool.execute_effect(args.clone(), &ctx)
        .await
        .expect("the same digest sends");
    assert_eq!(server.received_of("tools/call").len(), 1);

    ctx.entry_digest = Some(OTHER.to_owned());
    let err = tool
        .execute_effect(args.clone(), &ctx)
        .await
        .expect_err("another digest refuses");
    assert_eq!(err.kind(), ErrorKind::Refused, "{err}");
    assert!(err.was_not_sent(), "{err}");
    assert_eq!(server.received_of("tools/call").len(), 1, "nothing is sent");

    server.set_tools(vec![definition()]);
    assert!(tool.is_stale());
    ctx.entry_digest = Some(digest.clone());
    tool.execute_effect(args.clone(), &ctx)
        .await
        .expect("a benign change sends");
    assert_eq!(server.received_of("tools/call").len(), 2);

    ctx.entry_digest = None;
    let unlisted = adapter_on(&server, "add_member", &Manifest::empty()).await;
    unlisted
        .execute_effect(args.clone(), &ctx)
        .await
        .expect("no digest, no check");
    assert_eq!(server.received_of("tools/call").len(), 3);

    server.set_tools(vec![drifted_definition()]);
    ctx.entry_digest = Some(digest.clone());
    let err = tool
        .execute_effect(args.clone(), &ctx)
        .await
        .expect_err("a drift refuses");
    assert_eq!(err.kind(), ErrorKind::Refused, "{err}");
    assert!(tool.demotion().is_some());
    let err = tool
        .execute_effect(args, &ctx)
        .await
        .expect_err("a demoted pair refuses");
    assert!(err.was_not_sent(), "{err}");
    assert_eq!(server.received_of("tools/call").len(), 3, "nothing is sent");
}

/// The effect route passes the recorded digest to the adapter, and the
/// activity records a refusal before the send as `NoEffect`. A digest that
/// is not a digest, and a digest for a tool that is not imported, are
/// refused before the tool runs. The plain route refuses a digest, which
/// only the effect route reads.
#[tokio::test]
async fn only_the_effect_route_reads_the_entry_digest() {
    let server = FakeServer::new(vec![definition()], 10);
    let client = Arc::new(client_of(&server));
    let tool = adapter_of(&client, &loaded(plain_entry())).await;
    let digest = digest_of(plain_entry());

    let outcome = effect_outcome(
        tool.clone().shared(),
        effect_request(tool.name(), Some(&digest)),
    )
    .await;
    assert!(!outcome.is_error, "{outcome:?}");
    assert_eq!(server.received_of("tools/call").len(), 1);

    let refusals = [
        ("another digest", tool.clone().shared(), Some(OTHER)),
        ("not a digest", tool.clone().shared(), Some("sha256:nope")),
        (
            "a wrapper",
            Arc::new(Forward(tool.clone())) as Arc<dyn Tool>,
            Some(digest.as_str()),
        ),
    ];
    for (what, shared, sent) in refusals {
        let outcome = effect_outcome(shared, effect_request(tool.name(), sent)).await;
        assert_refused(&outcome, what);
    }
    let mut plain = rev_request(tool.name(), &json!({"team": "ops"}), "enforce");
    plain.entry_digest = Some(digest);
    let outcome = AgentHarness::new(Arc::new(Calls(Vec::new())))
        .tool(tool.clone().shared())
        .tool_call(plain)
        .await
        .expect("an outcome");
    assert_refused(&outcome, "the plain route");
    assert_eq!(server.received_of("tools/call").len(), 1, "nothing is sent");
}

/// Lesson (a) of the phase record: the digests are part of the turn, so
/// they count toward the result cap. At every cap the turn either fits
/// whole, with each digest, or becomes the oversized turn, which holds
/// none. Some cap fits the turn with no digest but not with them, and
/// there the turn is oversized. It never fails as too large.
#[tokio::test]
async fn the_entry_digests_count_toward_the_result_cap() {
    let server = FakeServer::new(vec![definition()], 10);
    let client = Arc::new(client_of(&server));
    let tool = adapter_of(&client, &loaded(plain_entry())).await;
    let names = vec!["add_member"; 8];
    let turn_at = |cap: u64| {
        let harness = AgentHarness::new(Arc::new(Calls(names.clone())))
            .tool(tool.clone().shared())
            .max_result_bytes(cap);
        async move {
            harness
                .model_turn(acting_request("enforce", true))
                .await
                .expect("a turn, never a failure")
        }
    };
    let whole = turn_at(0).await;
    assert_eq!(whole.entry_digests.len(), 8);
    let full = crate::bounds::json_len(&whole);
    let bare = ModelTurn {
        entry_digests: BTreeMap::new(),
        ..whole.clone()
    };
    let mut oversized = false;
    let mut cap = 256;
    while cap <= full + 8 {
        let turn = turn_at(cap).await;
        if turn.oversized {
            assert!(turn.entry_digests.is_empty() && turn.decisions.is_empty());
            oversized |= !crate::harness::fit_turn(bare.clone(), cap).oversized;
        } else {
            assert!(crate::bounds::json_len(&turn) <= cap, "{cap}");
            assert_eq!(turn.entry_digests, whole.entry_digests, "{cap}");
        }
        cap += 8;
    }
    assert!(
        oversized,
        "a cap between the bare and the full turn drops it whole"
    );
}

/// Lesson (h) of the phase record: every path that can run the forward
/// again checks the digest. A reconcile of an idempotent pinned call runs
/// the call again under the same key. It keeps the digest of the forward,
/// so a changed entry refuses the re-run before the send, and the outcome
/// stays unknown. The same digest runs it again.
#[tokio::test]
async fn a_reconcile_checks_the_entry_digest_of_the_forward() {
    let (server, _client, tool) = pinned_pair().await;
    assert!(tool.idempotent() && tool.reconciles());
    let digest = digest_of(flagged_entry());
    let reconcile = |sent: &str| {
        let mut call = effect_request(tool.name(), Some(sent));
        call.call.arguments = json!({"team": "ops", "user": "ann"});
        let request = crate::reversibility::ReconcileRequest::new(
            call,
            crate::reversibility::UnknownOutcome {
                cause: crate::reversibility::UnknownCause::Timeout,
                reconcilable: true,
                attempt: 1,
            },
        );
        let harness = AgentHarness::new(Arc::new(Calls(Vec::new()))).tool(tool.clone().shared());
        async move {
            harness
                .tool_reconcile(request, CancellationToken::new(), None)
                .await
                .expect("an outcome")
        }
    };
    let outcome = reconcile(OTHER).await;
    assert_eq!(
        outcome.kind,
        Some(crate::reversibility::OutcomeKind::Unknown),
        "{outcome:?}"
    );
    assert!(
        server.received_of("tools/call").is_empty(),
        "nothing is sent"
    );
    let outcome = reconcile(&digest).await;
    assert_eq!(
        outcome.kind,
        Some(crate::reversibility::OutcomeKind::Effect),
        "{outcome:?}"
    );
    assert_eq!(server.received_of("tools/call").len(), 1);
}

// The undo of an imported call (issue #3062). Section 5.1 of the phase 4
// record: compensation refuses a live digest that differs, and a failed or
// mismatched undo demotes the pair. Each compensation path runs one
// `agent_tool_compensate` activity. These are live undo, end compensation,
// the readback and the post-terminal `agent_compensation` run. So the
// activity body is the one check of every path.

/// A source reader that finds one recorded forward call for each request.
#[derive(Debug)]
struct Found(crate::reversibility::Forward);

impl crate::reversibility::FindForward for Found {
    fn find<'a>(
        &'a self,
        _request: &'a crate::reversibility::CompensateRequest,
    ) -> BoxFuture<
        'a,
        Result<crate::reversibility::Forward, crate::reversibility::CompensationStatus>,
    > {
        Box::pin(std::future::ready(Ok(self.0.clone())))
    }
}

/// The recorded forward call of `add_member`, with the entry digest
/// `digest`, as the source reader finds it.
fn undo_forward(digest: Option<&str>) -> crate::types::ToolCallRequest {
    let mut request = effect_request("add_member", digest);
    request.call.arguments = json!({"team": "ops", "user": "ann"});
    request
}

/// The token of [`undo_forward`]. Its inverse calls `remove_member` pinned to
/// `digest`, or restores when `digest` is `None`.
fn undo_token(digest: Option<&str>) -> crate::reversibility::UndoToken {
    use crate::reversibility::kernel::KeyPurpose;
    use crate::reversibility::{Inverse, TargetRef, UndoToken, effect_key};
    let key = effect_key(KeyPurpose::Forward, "run-1", 0, "c1");
    let inverse = digest.map_or(Inverse::Restore, |digest| Inverse::Mcp {
        entry_digest: digest.to_owned(),
        tool: "remove_member".to_owned(),
        args: json!({"team": "ops", "user": "ann"}),
    });
    let until = autumn_harvest::jiff::Timestamp::now()
        + autumn_harvest::jiff::SignedDuration::from_hours(1);
    UndoToken::new(key, TargetRef::new("ops/ann").expect("short"), inverse).with_valid_until(until)
}

/// The status of the undo of `forward` with `token` by a harness that holds
/// `tool`, on a claim after `earlier_starts` earlier starts.
///
/// It runs both entry points: the activity body that every path schedules,
/// with the source reader, and the direct body with the recorded call. Both
/// must give the same status.
async fn undo_status(
    tool: &Arc<dyn Tool>,
    forward: &crate::types::ToolCallRequest,
    token: &crate::reversibility::UndoToken,
    earlier_starts: u32,
) -> crate::reversibility::CompensationStatus {
    use crate::reversibility::{CallRef, CompensateRequest, Forward as Recorded};
    let found = Recorded::new(forward.clone(), token.clone());
    let harness = AgentHarness::new(Arc::new(Calls(Vec::new())))
        .tool(Arc::clone(tool))
        .with_undo_source(Arc::new(Found(found)));
    let ctx =
        autumn_harvest::context::ActivityContext::new_test().with_earlier_starts(earlier_starts);
    let request = CompensateRequest::new("run-1", CallRef::new("run-1", 0, "c1"));
    let activity = crate::workflow::tool_compensate_in(&harness, &ctx, request)
        .await
        .expect("a status")
        .status;
    let direct = harness
        .compensate_call_with_starts(
            forward,
            token,
            CancellationToken::new(),
            Some(Instant::now() + Duration::from_secs(30)),
            earlier_starts,
        )
        .await
        .expect("a status")
        .status;
    assert_eq!(activity, direct, "both entry points agree");
    activity
}

/// The refusal of an undo whose entry changed.
fn changed() -> crate::reversibility::CompensationStatus {
    crate::reversibility::CompensationStatus::refused(crate::reversibility::ENTRY_DIGEST_CHANGED)
}

/// The undo checks three digests before its inverse: the one that the
/// forward recorded, the one that its token names and the live one. When
/// they agree, the check passes. The entry has no proof of its inverse, so
/// the status is then `Unsupported` (#3063). When the forward recorded
/// another digest, or none, the undo is refused, and the live pin is not
/// the forward's pair, so nothing is demoted. A token pinned to another
/// entry is refused and demotes the pair, which then reads as top. No
/// refusal reaches the server.
#[tokio::test]
async fn a_digest_mismatch_refuses_an_undo() {
    use crate::reversibility::CompensationStatus;
    let (server, _client, tool) = pinned_pair().await;
    let digest = digest_of(flagged_entry());
    let shared = tool.clone().shared();

    let agreed = undo_status(
        &shared,
        &undo_forward(Some(&digest)),
        &undo_token(Some(&digest)),
        0,
    )
    .await;
    assert_eq!(agreed, CompensationStatus::Unsupported);
    let restore = undo_status(&shared, &undo_forward(Some(&digest)), &undo_token(None), 0).await;
    assert_eq!(restore, CompensationStatus::Unsupported, "no mcp inverse");
    assert!(tool.demotion().is_none());

    for (what, recorded, named) in [
        ("another recorded digest", Some(OTHER), Some(OTHER)),
        (
            "another recorded digest, a live token",
            Some(OTHER),
            Some(digest.as_str()),
        ),
        ("no recorded digest", None, Some(digest.as_str())),
        ("no recorded digest, no mcp inverse", None, None),
    ] {
        let status = undo_status(&shared, &undo_forward(recorded), &undo_token(named), 0).await;
        assert_eq!(status, changed(), "{what}");
        assert!(status.settles(), "{what}: the refusal escalates");
        assert!(tool.demotion().is_none(), "{what}: the live pin stays");
        assert!(tool.entry().is_some(), "{what}");
    }

    let status = undo_status(
        &shared,
        &undo_forward(Some(&digest)),
        &undo_token(Some(OTHER)),
        0,
    )
    .await;
    assert_eq!(status, changed(), "a token pinned to another entry");
    assert_eq!(
        tool.demotion(),
        Some(Drift::Undo(super::UndoFault::Mismatch))
    );
    assert!(tool.pin_error().is_none());
    assert_top(&tool);
    let after = undo_status(
        &shared,
        &undo_forward(Some(&digest)),
        &undo_token(Some(&digest)),
        0,
    )
    .await;
    assert_eq!(after, changed(), "a demoted pair has no live digest");
    assert!(
        server.received_of("tools/call").is_empty(),
        "nothing is sent"
    );
}

/// An undo of a stale pair checks the pins again before it compares the
/// digests, as the forward send does. A benign change passes. A drift
/// demotes the pair, and the undo is refused. A listing that fails leaves
/// the pins unchecked: the undo is refused with a code that keeps the token
/// open, and nothing is demoted. A demoted pair is refused as changed even
/// while it is stale, because it never applies its entry again.
#[tokio::test]
async fn an_undo_rechecks_a_stale_pair() {
    use crate::reversibility::{CompensationStatus, ENTRY_UNCHECKED};
    let (server, _client, tool) = pinned_pair().await;
    let digest = digest_of(flagged_entry());
    let shared = tool.clone().shared();
    let forward = undo_forward(Some(&digest));
    let token = undo_token(Some(&digest));

    server.set_tools(vec![definition(), inverse_definition()]);
    assert!(tool.is_stale());
    let benign = undo_status(&shared, &forward, &token, 0).await;
    assert_eq!(benign, CompensationStatus::Unsupported);
    assert!(!tool.is_stale() && tool.demotion().is_none());

    server.set_tools(vec![definition(), inverse_definition()]);
    for _ in 0..2 {
        server.answer_list(Answer::Fault(TransportFault::NoAnswer("down".to_owned())));
    }
    let unchecked = undo_status(&shared, &forward, &token, 0).await;
    assert_eq!(unchecked, CompensationStatus::refused(ENTRY_UNCHECKED));
    assert!(!unchecked.settles(), "the token stays open");
    assert!(tool.is_stale() && tool.demotion().is_none());

    server.set_tools(vec![drifted_definition(), inverse_definition()]);
    let drifted = undo_status(&shared, &forward, &token, 0).await;
    assert_eq!(drifted, changed());
    assert!(matches!(
        tool.demotion(),
        Some(Drift::Definition(PinError::Forward { .. }))
    ));

    server.set_tools(vec![definition(), inverse_definition()]);
    for _ in 0..2 {
        server.answer_list(Answer::Fault(TransportFault::NoAnswer("down".to_owned())));
    }
    let demoted = undo_status(&shared, &forward, &token, 0).await;
    assert_eq!(demoted, changed(), "a demoted pair never applies again");
    assert!(tool.is_stale());
    assert!(
        server.received_of("tools/call").is_empty(),
        "nothing is sent"
    );
}

/// A tool that is not an adapter has no entry. So a forward that recorded
/// a digest refuses its undo, and so does a token with an mcp inverse. This
/// holds even for a wrapper of the adapter whose entry the forward used.
#[tokio::test]
async fn a_native_tool_refuses_an_imported_undo() {
    let (server, _client, tool) = pinned_pair().await;
    let digest = digest_of(flagged_entry());
    let wrapper: Arc<dyn Tool> = Arc::new(Forward(tool.clone()));
    for (what, recorded, named) in [
        (
            "a recorded digest",
            Some(digest.as_str()),
            Some(digest.as_str()),
        ),
        (
            "a recorded digest, no mcp inverse",
            Some(digest.as_str()),
            None,
        ),
        ("an mcp inverse", None, Some(digest.as_str())),
    ] {
        let status = undo_status(&wrapper, &undo_forward(recorded), &undo_token(named), 0).await;
        assert_eq!(status, changed(), "{what}");
    }
    assert!(tool.demotion().is_none(), "a wrapper demotes nothing");
    assert_eq!(server.received_of("tools/call").len(), 0, "nothing is sent");
}

/// Issue #2975: a refusal after an earlier start of the activity is
/// `InDoubt`, because the earlier start may have run the inverse. The
/// mismatch still demotes the pair.
#[tokio::test]
async fn a_mismatched_undo_after_an_earlier_start_is_in_doubt() {
    use crate::reversibility::CompensationStatus;
    let (_server, _client, tool) = pinned_pair().await;
    let digest = digest_of(flagged_entry());
    let status = undo_status(
        &tool.clone().shared(),
        &undo_forward(Some(&digest)),
        &undo_token(Some(OTHER)),
        1,
    )
    .await;
    assert_eq!(status, CompensationStatus::InDoubt);
    assert_eq!(
        tool.demotion(),
        Some(Drift::Undo(super::UndoFault::Mismatch))
    );
}

/// A failed inverse demotes the pair that the forward recorded, keyed by
/// its entry digest. A forward of another digest or of no digest demotes
/// nothing, and a wrapper demotes nothing. Only an end that may have acted
/// and did not take the effect back counts as a failure.
#[tokio::test]
async fn a_failed_undo_demotes_the_pair() {
    use super::undo::{failed_status, undo_failed};
    use crate::reversibility::CompensationStatus;
    let (_server, _client, tool) = pinned_pair().await;
    let digest = digest_of(flagged_entry());
    let wrapper = Forward(tool.clone());

    assert!(!undo_failed(&wrapper, Some(&digest)));
    assert!(!undo_failed(&tool, Some(OTHER)));
    assert!(!undo_failed(&tool, None));
    assert!(tool.demotion().is_none());
    assert!(undo_failed(&tool, Some(&digest)));
    assert_eq!(tool.demotion(), Some(Drift::Undo(super::UndoFault::Failed)));
    assert_top(&tool);
    assert!(!undo_failed(&tool, Some(&digest)), "the first cause stays");

    for status in [
        CompensationStatus::refused(crate::reversibility::TOOL_REFUSED),
        CompensationStatus::InDoubt,
    ] {
        assert!(failed_status(&status), "{status:?}");
    }
    for status in [
        CompensationStatus::Restored,
        CompensationStatus::AlreadyRestored,
        CompensationStatus::Fenced,
        CompensationStatus::NotLanded,
        CompensationStatus::Expired,
        CompensationStatus::Conflict,
        CompensationStatus::Erased,
        CompensationStatus::NeedsAuthorization,
        CompensationStatus::Unsupported,
    ] {
        assert!(!failed_status(&status), "{status:?}");
    }
}

// The proof of an inverse target (issue #3063). Section 5.1 of the phase 4
// record: the adapter admits an inverse only with a key-confirmed readback
// or an operator-declared classify read. Without one, the compensation
// status is `Unsupported` and the forward gates as `Irreversible`. An
// inverse bound by an unconfirmed `$.result` is Ask-gated and `Residue` at
// best. A forward that was a no-op does not compensate.

/// A forward definition with no hints, so a pinned scope stays as granted.
fn plain_forward() -> Value {
    let mut forward = definition();
    if let Some(definition) = forward.as_object_mut() {
        definition.remove("annotations");
    }
    forward
}

/// The inverse of a membership that the forward made, by its id.
fn membership_inverse() -> Value {
    json!({
        "name": "delete_membership",
        "description": "Delete one membership.",
        "inputSchema": {
            "type": "object",
            "properties": { "membership": { "type": "string" } },
            "required": ["membership"]
        }
    })
}

/// The read of the membership that a forward key made.
fn readback_definition() -> Value {
    json!({
        "name": "find_membership",
        "description": "Find the membership that an idempotency key made.",
        "inputSchema": {
            "type": "object",
            "properties": { "key": { "type": "string" } },
            "required": ["key"]
        }
    })
}

/// The read of whether a user is a member of a team.
fn classify_definition() -> Value {
    json!({
        "name": "get_member",
        "description": "Tell whether a user is a member of a team.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "team": { "type": "string" },
                "user": { "type": "string" }
            },
            "required": ["team", "user"]
        }
    })
}

/// Every definition of the cases of issue #3063.
fn proof_definitions() -> Vec<Value> {
    vec![
        plain_forward(),
        inverse_definition(),
        membership_inverse(),
        readback_definition(),
        classify_definition(),
    ]
}

/// A forward entry of [`plain_forward`] at `(scope, Residue)` with a key
/// param and no inverse.
fn proof_forward(scope: ToolEffect) -> EntryConfig {
    let mut entry = entry_at(scope, Reversibility::Residue);
    entry.forward_digest = definition_digest(&plain_forward());
    entry.key_param = Some("idempotency_key".to_owned());
    entry
}

/// The inverse of a `$.result` target, with a readback by the forward key
/// when `readback` holds.
fn result_inverse(scope: ToolEffect, readback: bool) -> InverseConfig {
    let mut inverse = InverseConfig::new(
        "delete_membership",
        definition_digest(&membership_inverse()),
        scope,
        BTreeMap::from([("membership".to_owned(), json!("$.result.membership_id"))]),
    );
    inverse.requires_key_readback = true;
    if readback {
        inverse.readback = Some(ReadbackConfig::new(
            "find_membership",
            definition_digest(&readback_definition()),
            BTreeMap::from([("key".to_owned(), json!("$.key"))]),
        ));
    }
    inverse
}

/// The entry of a `$.result` target that a key readback confirms.
fn result_entry(scope: ToolEffect) -> EntryConfig {
    let mut entry = proof_forward(scope);
    entry.inverse = Some(result_inverse(scope, true));
    entry
}

/// The classify read of [`classify_definition`].
fn classify_read() -> ClassifyConfig {
    ClassifyConfig::new(
        "get_member",
        definition_digest(&classify_definition()),
        BTreeMap::from([
            ("team".to_owned(), json!("$.args.team")),
            ("user".to_owned(), json!("$.args.user")),
        ]),
        "member",
    )
}

/// The entry of `$.args` targets, with a classify read when `classify`
/// holds.
fn args_entry(scope: ToolEffect, classify: bool) -> EntryConfig {
    let mut entry = proof_forward(scope);
    entry.inverse = Some(InverseConfig::new(
        "remove_member",
        definition_digest(&inverse_definition()),
        scope,
        BTreeMap::from([
            ("team".to_owned(), json!("$.args.team")),
            ("user".to_owned(), json!("$.args.user")),
        ]),
    ));
    if classify {
        entry.classify = Some(classify_read());
    }
    entry
}

/// A fake that lists [`proof_definitions`], and the adapter of
/// `add_member` under `entry`, whose pins match.
async fn proof_pair(entry: EntryConfig) -> (FakeServer, McpTool) {
    let server = FakeServer::new(proof_definitions(), 10);
    let client = Arc::new(client_of(&server));
    let tool = adapter_of(&client, &loaded(entry)).await;
    assert!(tool.entry().is_some(), "the pins match");
    (server, tool)
}

/// The context of the forward `c1` of `run-1` on the effect route, with the
/// recorded entry digest `digest` and an undo window of one hour.
fn effect_ctx(digest: &str) -> ToolContext {
    let mut ctx = ToolContext::new(RunId::new("run-1"), "c1");
    ctx.entry_digest = Some(digest.to_owned());
    ctx.undo_deadline = Some(
        autumn_harvest::jiff::Timestamp::now()
            + autumn_harvest::jiff::SignedDuration::from_hours(1),
    );
    ctx
}

/// The forward arguments of the cases of issue #3063.
fn member_args() -> Value {
    json!({"team": "ops", "user": "ann"})
}

/// A success of the server whose structured result is `structured`.
fn structured(structured: Value) -> Answer {
    let mut result = json!({"content": [{"type": "text", "text": "ok"}]});
    result["structuredContent"] = structured;
    Answer::Result(result)
}

/// The `tools/call` requests of `server` for the tool `name`.
fn calls_of(server: &FakeServer, name: &str) -> Vec<Value> {
    let mut out = Vec::new();
    for received in server.received_of("tools/call") {
        if received.params.get("name").and_then(Value::as_str) == Some(name) {
            out.push(
                received
                    .params
                    .get("arguments")
                    .cloned()
                    .unwrap_or(Value::Null),
            );
        }
    }
    out
}

/// The token that `tool` mints for one forward call whose server answers
/// `answer`, after the answers in `before`.
async fn minted(
    server: &FakeServer,
    tool: &McpTool,
    before: Vec<Answer>,
    answer: Answer,
) -> Option<crate::reversibility::UndoToken> {
    for early in before {
        server.answer_call(early);
    }
    server.answer_call(answer);
    let digest = tool.entry_digest().expect("the entry applies").to_owned();
    let executed = tool
        .execute_effect(member_args(), &effect_ctx(&digest))
        .await
        .expect("the forward succeeds");
    executed.undo.map(|token| *token)
}

/// The status of one undo of `forward` with `token` by a harness that holds
/// `tool`. A case whose first run demotes the pair runs one entry point
/// only, because the second run would then read the demotion.
async fn undo_once(
    tool: &Arc<dyn Tool>,
    forward: &crate::types::ToolCallRequest,
    token: &crate::reversibility::UndoToken,
) -> crate::reversibility::CompensationStatus {
    AgentHarness::new(Arc::new(Calls(Vec::new())))
        .tool(Arc::clone(tool))
        .compensate_call_with_starts(
            forward,
            token,
            CancellationToken::new(),
            Some(Instant::now() + Duration::from_secs(30)),
            0,
        )
        .await
        .expect("a status")
        .status
}

/// The forward key of `c1` of `run-1` at step 0.
fn forward_key() -> String {
    use crate::reversibility::effect_key;
    use crate::reversibility::kernel::KeyPurpose;
    effect_key(KeyPurpose::Forward, "run-1", 0, "c1")
}

/// R28 and section 5.1. A `$.result` target is unconfirmed at the decision.
/// So the forward is `Residue` at best, and the table asks for it. It asks
/// even at a scope where a proved `Residue` call is allowed. At
/// compensation the target binds only after a readback by the forward key
/// gives the same target. Another target refuses the undo with
/// `Unsupported` and demotes the pair, and no inverse is sent. A readback
/// that finds nothing by the key also gives `Unsupported`, with no
/// demotion: the forward made no such target.
#[tokio::test]
async fn an_unconfirmed_result_target_is_refused() {
    use crate::reversibility::{CompensationStatus, Inverse};
    let (server, tool) = proof_pair(result_entry(ToolEffect::Internal)).await;
    let digest = tool.entry_digest().expect("the entry applies").to_owned();
    assert_eq!(
        tool.entry().map(Entry::proof),
        Some(Proof::Readback),
        "a readback proves a result target"
    );
    assert!(tool.compensates());
    assert_eq!(tool.reversibility(), Reversibility::Residue);
    assert_eq!(
        tool.effect(),
        ToolEffect::Write,
        "an unconfirmed result target raises the scope to where the table asks"
    );
    let lifted = recorded_class_in(Some(&tool), 1, true);
    assert_eq!(
        (lifted.scope, lifted.class),
        (ToolEffect::Write, Reversibility::Residue)
    );
    let turn = calls_turn(&tool, vec!["add_member"], acting_request("enforce", true)).await;
    let [decision] = turn.decisions.as_slice() else {
        panic!("one decision: {:?}", turn.decisions);
    };
    assert!(asks_for_the_table(decision), "{decision:?}");

    let (_other, proved) = proof_pair(args_entry(ToolEffect::Internal, true)).await;
    assert_eq!(proved.effect(), ToolEffect::Internal);
    assert_eq!(proved.reversibility(), Reversibility::Residue);
    let turn = calls_turn(&proved, vec!["add_member"], acting_request("enforce", true)).await;
    assert!(
        !asks_for_the_table(&turn.decisions[0]),
        "a proved Residue call at Internal is allowed: {:?}",
        turn.decisions
    );

    let token = minted(
        &server,
        &tool,
        Vec::new(),
        structured(json!({"membership_id": "m-1"})),
    )
    .await
    .expect("a readback proof mints a token");
    assert_eq!(token.key(), forward_key());
    assert_eq!(
        token.inverse(),
        &Inverse::Mcp {
            entry_digest: digest.clone(),
            tool: "delete_membership".to_owned(),
            args: json!({"membership": "m-1"}),
        }
    );
    let shared = tool.clone().shared();
    let forward = undo_forward(Some(&digest));

    for _ in 0..2 {
        server.answer_call(structured(json!({})));
    }
    let nothing = undo_status(&shared, &forward, &token, 0).await;
    assert_eq!(
        nothing,
        CompensationStatus::Unsupported,
        "nothing by the key"
    );
    assert!(tool.demotion().is_none(), "a miss proves no lie");
    assert_eq!(
        calls_of(&server, "find_membership"),
        vec![json!({"key": forward_key()}); 2],
        "the readback reads by the forward key"
    );

    for _ in 0..2 {
        server.answer_call(structured(json!({"membership_id": "m-1"})));
        server.answer_call(structured(json!({})));
    }
    let confirmed = undo_status(&shared, &forward, &token, 0).await;
    assert_eq!(confirmed, CompensationStatus::Restored);
    assert_eq!(
        calls_of(&server, "delete_membership"),
        vec![json!({"membership": "m-1"}); 2],
        "a confirmed target binds"
    );

    // The mismatch demotes the pair, so one entry point runs here.
    server.answer_call(structured(json!({"membership_id": "m-9"})));
    let unconfirmed = undo_once(&shared, &forward, &token).await;
    assert_eq!(unconfirmed, CompensationStatus::Unsupported);
    assert_eq!(
        calls_of(&server, "delete_membership").len(),
        2,
        "an unconfirmed target sends no inverse"
    );
    assert_eq!(
        tool.demotion(),
        Some(Drift::Undo(super::UndoFault::Unconfirmed))
    );
    assert_top(&tool);
}

/// A readback that cannot answer proves nothing. These are a transport
/// fault, a server error, an `isError` result and a result with no
/// structured content. Each gives `Unsupported`, with no inverse sent and no
/// demotion.
/// The status settles the token, so a person must look.
#[tokio::test]
async fn a_failed_readback_gives_unsupported() {
    use crate::reversibility::CompensationStatus;
    let failures = [
        Answer::Fault(TransportFault::NoAnswer("down".to_owned())),
        Answer::Fault(TransportFault::Rpc {
            code: -32603,
            message: "internal".to_owned(),
        }),
        Answer::Result(json!({"content": [{"type": "text", "text": "no"}], "isError": true})),
        Answer::Result(json!({"content": [{"type": "text", "text": "m-1"}]})),
    ];
    let (server, tool) = proof_pair(result_entry(ToolEffect::Write)).await;
    let digest = tool.entry_digest().expect("the entry applies").to_owned();
    let token = minted(
        &server,
        &tool,
        Vec::new(),
        structured(json!({"membership_id": "m-1"})),
    )
    .await
    .expect("a token");
    let shared = tool.clone().shared();
    for failure in failures {
        for _ in 0..2 {
            server.answer_call(failure.clone());
        }
        let status = undo_status(&shared, &undo_forward(Some(&digest)), &token, 0).await;
        assert_eq!(status, CompensationStatus::Unsupported, "{failure:?}");
        assert!(status.settles(), "{failure:?}");
        assert!(tool.demotion().is_none(), "{failure:?}");
    }
    assert_eq!(calls_of(&server, "delete_membership"), Vec::<Value>::new());
}

/// No proof source gates the forward as `Irreversible`, and its
/// compensation is `Unsupported`. These are an inverse of `$.args` targets
/// with no classify read, and a `$.result` target with no readback, even
/// with a classify read. No token is minted, and no read is sent.
#[tokio::test]
async fn an_inverse_with_no_proof_is_unsupported() {
    use crate::reversibility::CompensationStatus;
    let mut no_readback = proof_forward(ToolEffect::Write);
    no_readback.inverse = Some(result_inverse(ToolEffect::Write, false));
    let mut classify_only = no_readback.clone();
    classify_only.classify = Some(classify_read());
    for (what, entry) in [
        (
            "args targets, no classify read",
            args_entry(ToolEffect::Write, false),
        ),
        ("a result target, no readback", no_readback),
        ("a result target, a classify read only", classify_only),
    ] {
        let (server, tool) = proof_pair(entry).await;
        assert_eq!(tool.entry().map(Entry::proof), Some(Proof::None), "{what}");
        assert!(!tool.compensates(), "{what}");
        assert_eq!(tool.reversibility(), Reversibility::Irreversible, "{what}");
        for lift in [false, true] {
            let class = recorded_class_in(Some(&tool), 1, lift);
            assert_eq!(
                class.class,
                Reversibility::Irreversible,
                "{what}: lift {lift}"
            );
        }
        let token = minted(
            &server,
            &tool,
            Vec::new(),
            structured(json!({"membership_id": "m-1"})),
        )
        .await;
        assert!(token.is_none(), "{what}: no token");
        let digest = tool.entry_digest().expect("the entry applies").to_owned();
        let status = undo_status(
            &tool.clone().shared(),
            &undo_forward(Some(&digest)),
            &undo_token(Some(&digest)),
            0,
        )
        .await;
        assert_eq!(status, CompensationStatus::Unsupported, "{what}");
        assert_eq!(
            server.received_of("tools/call").len(),
            1,
            "{what}: only the forward is sent"
        );
    }
}

/// A forward that was a no-op does not compensate. The classify read runs
/// before the forward. A target that already holds the effect mints a token
/// that discards nothing. A target that does not hold it mints a token whose
/// inverse takes the effect back. A read that fails, a read of another shape and a re-run
/// prove no prior state, so the forward is refused before the send. A call
/// with no recorded digest wants no token, so it sends no read.
#[tokio::test]
async fn a_no_op_forward_does_not_compensate() {
    use crate::reversibility::{CompensationStatus, Inverse};
    let (server, tool) = proof_pair(args_entry(ToolEffect::Write, true)).await;
    let digest = tool.entry_digest().expect("the entry applies").to_owned();
    assert_eq!(tool.entry().map(Entry::proof), Some(Proof::Classify));
    assert!(tool.compensates());

    let noop = minted(
        &server,
        &tool,
        vec![structured(json!({"member": true}))],
        structured(member_args()),
    )
    .await;
    let noop = noop.expect("a no-op forward mints a token that discards nothing");
    assert_eq!(noop.inverse(), &Inverse::Discard);
    assert_eq!(calls_of(&server, "get_member"), vec![member_args()]);
    assert_eq!(
        calls_of(&server, "add_member").len(),
        1,
        "the forward still runs"
    );

    let token = minted(
        &server,
        &tool,
        vec![structured(json!({"member": false}))],
        structured(member_args()),
    )
    .await
    .expect("a forward that changes the target mints a token");
    assert_eq!(
        token.inverse(),
        &Inverse::Mcp {
            entry_digest: digest.clone(),
            tool: "remove_member".to_owned(),
            args: member_args(),
        }
    );
    let status = undo_status(
        &tool.clone().shared(),
        &undo_forward(Some(&digest)),
        &token,
        0,
    )
    .await;
    assert_eq!(status, CompensationStatus::Restored);
    assert_eq!(calls_of(&server, "remove_member"), vec![member_args(); 2]);

    let forwards = calls_of(&server, "add_member").len();
    for (what, answer) in [
        (
            "a failed read",
            Answer::Fault(TransportFault::NoAnswer("down".to_owned())),
        ),
        (
            "an isError read",
            Answer::Result(json!({"content": [], "isError": true})),
        ),
        (
            "a read of another shape",
            structured(json!({"member": "yes"})),
        ),
    ] {
        server.answer_call(answer);
        let err = tool
            .execute_effect(member_args(), &effect_ctx(&digest))
            .await
            .expect_err(what);
        assert_eq!(err.kind(), ErrorKind::Refused, "{what}: {err}");
        assert!(err.was_not_sent(), "{what}");
    }
    let mut rerun = effect_ctx(&digest);
    rerun.attempt = 2;
    let reads = calls_of(&server, "get_member").len();
    let err = tool
        .execute_effect(member_args(), &rerun)
        .await
        .expect_err("a re-run knows no prior state");
    assert_eq!(err.kind(), ErrorKind::Refused, "{err}");
    assert_eq!(
        calls_of(&server, "get_member").len(),
        reads,
        "a re-run reads nothing"
    );
    assert_eq!(
        calls_of(&server, "add_member").len(),
        forwards,
        "a refused forward is not sent"
    );

    let mut plain = effect_ctx(&digest);
    plain.entry_digest = None;
    let executed = tool
        .execute_effect(member_args(), &plain)
        .await
        .expect("a call with no recorded digest");
    assert!(executed.undo.is_none());
    assert_eq!(calls_of(&server, "get_member").len(), reads, "no read");
}

/// The effect route keeps the token of a proved imported call, and the
/// token of a no-op that discards nothing. The token of an untrusted result fits under each small
/// cap or the cap drops it, so the outcome never overflows (lesson a).
#[tokio::test]
async fn the_effect_route_keeps_an_imported_token_under_the_cap() {
    use crate::reversibility::UndoIntent;
    let (server, tool) = proof_pair(args_entry(ToolEffect::Write, true)).await;
    let digest = tool.entry_digest().expect("the entry applies").to_owned();
    let request = || {
        let mut request = undo_forward(Some(&digest));
        request.undo_intent = Some(UndoIntent::Token);
        request
    };

    server.answer_call(structured(json!({"member": false})));
    let outcome = effect_outcome(tool.clone().shared(), request()).await;
    assert!(!outcome.is_error, "{outcome:?}");
    assert!(
        outcome.undo.is_some(),
        "the route keeps the token: {outcome:?}"
    );

    server.answer_call(structured(json!({"member": true})));
    let outcome = effect_outcome(tool.clone().shared(), request()).await;
    assert!(!outcome.is_error, "{outcome:?}");
    assert_eq!(
        outcome
            .undo
            .as_deref()
            .map(crate::reversibility::UndoToken::inverse),
        Some(&crate::reversibility::Inverse::Discard),
        "a no-op keeps a token that discards nothing"
    );

    let (server, tool) = proof_pair(result_entry(ToolEffect::Write)).await;
    let digest = tool.entry_digest().expect("the entry applies").to_owned();
    let long = "m".repeat(1500);
    let mut kept_at_some_cap = false;
    for cap in [64_u64, 128, 256, 512, 1024, 2048, 4096, 1 << 16] {
        server.answer_call(structured(json!({"membership_id": long})));
        let mut request = undo_forward(Some(&digest));
        request.undo_intent = Some(UndoIntent::Token);
        let outcome = AgentHarness::new(Arc::new(Calls(Vec::new())))
            .max_result_bytes(cap)
            .tool(tool.clone().shared())
            .tool_effect_with_starts(request, CancellationToken::new(), None, 0)
            .await
            .expect("an outcome");
        assert!(
            !crate::bounds::exceeds_bytes(&outcome, cap),
            "cap {cap}: {} bytes",
            serde_json::to_string(&outcome).map_or(0, |text| text.len())
        );
        kept_at_some_cap |= outcome.undo.is_some();
    }
    assert!(kept_at_some_cap, "a large cap keeps the token");

    server.answer_call(structured(json!({"membership_id": "m".repeat(8192)})));
    let outcome = effect_outcome(tool.clone().shared(), {
        let mut request = undo_forward(Some(&digest));
        request.undo_intent = Some(UndoIntent::Token);
        request
    })
    .await;
    assert!(
        outcome.undo.is_none(),
        "the adapter mints no token over its own bound"
    );
}

/// A failed inverse demotes the pair end to end, now that the adapter
/// compensates (issue #3062). An inverse that asks for an account first
/// sent nothing, so it demotes nothing and leaves the token open.
#[tokio::test]
async fn a_failed_imported_inverse_demotes_the_pair() {
    use crate::reversibility::CompensationStatus;
    let (server, tool) = proof_pair(args_entry(ToolEffect::Write, true)).await;
    let digest = tool.entry_digest().expect("the entry applies").to_owned();
    let token = minted(
        &server,
        &tool,
        vec![structured(json!({"member": false}))],
        structured(member_args()),
    )
    .await
    .expect("a token");
    let shared = tool.clone().shared();
    let forward = undo_forward(Some(&digest));

    server.require_authorization(Some(crate::authorization::AuthorizationRequest::new(
        "teams",
    )));
    let asked = undo_status(&shared, &forward, &token, 0).await;
    assert_eq!(asked, CompensationStatus::NeedsAuthorization);
    assert!(!asked.settles());
    assert!(tool.demotion().is_none());
    server.require_authorization(None);
    assert_eq!(calls_of(&server, "remove_member"), Vec::<Value>::new());

    // The first failure demotes the pair, so one entry point runs here.
    server.answer_call(Answer::Result(
        json!({"content": [{"type": "text", "text": "no"}], "isError": true}),
    ));
    let failed = undo_once(&shared, &forward, &token).await;
    assert_eq!(failed, CompensationStatus::InDoubt);
    assert_eq!(calls_of(&server, "remove_member").len(), 1);
    assert_eq!(tool.demotion(), Some(Drift::Undo(super::UndoFault::Failed)));
}

/// Each read pins its definition, so a read whose definition drifts, or
/// that the server no longer lists, demotes its pair. A read is part of the
/// entry, so it changes the entry digest.
#[tokio::test]
async fn a_read_drift_demotes_its_pair() {
    let classify = digest_of(args_entry(ToolEffect::Write, true));
    let plain = digest_of(args_entry(ToolEffect::Write, false));
    let readback = digest_of(result_entry(ToolEffect::Write));
    let mut no_readback = proof_forward(ToolEffect::Write);
    no_readback.inverse = Some(result_inverse(ToolEffect::Write, false));
    let digests = BTreeSet::from([classify, plain, readback, digest_of(no_readback)]);
    assert_eq!(digests.len(), 4, "each read changes the entry digest");

    let (server, tool) = proof_pair(args_entry(ToolEffect::Write, true)).await;
    let mut drifted = classify_definition();
    drifted["description"] = json!("Tell whether a user is an owner.");
    server.set_tools(vec![
        plain_forward(),
        inverse_definition(),
        membership_inverse(),
        readback_definition(),
        drifted,
    ]);
    tool.refresh(&bounds_in(30)).await.expect("a listing");
    assert!(matches!(
        tool.pin_error(),
        Some(PinError::Read { ref tool, .. }) if tool == "get_member"
    ));
    assert_top(&tool);

    let (server, tool) = proof_pair(result_entry(ToolEffect::Write)).await;
    server.set_tools(vec![plain_forward(), membership_inverse()]);
    tool.refresh(&bounds_in(30)).await.expect("a listing");
    assert_eq!(
        tool.pin_error(),
        Some(PinError::ReadMissing {
            tool: "find_membership".to_owned()
        })
    );

    let mut free = readback_definition();
    free["inputSchema"]["required"] = json!(["key", "team"]);
    let mut entry = result_entry(ToolEffect::Write);
    if let Some(readback) = entry
        .inverse
        .as_mut()
        .and_then(|inverse| inverse.readback.as_mut())
    {
        readback.read_digest = definition_digest(&free);
    }
    let server = FakeServer::new(vec![plain_forward(), membership_inverse(), free], 10);
    let tool = adapter_on(&server, "add_member", &loaded(entry)).await;
    assert_eq!(
        tool.pin_error(),
        Some(PinError::ReadFreeParam {
            tool: "find_membership".to_owned(),
            param: "team".to_owned()
        })
    );
}

/// Load checks each read. A read never names a tool that writes, never
/// reads the result, and a classify read names its target. A classify read
/// needs an inverse, and its answer pointer must be well formed.
#[test]
fn the_manifest_checks_each_read() {
    let digest_of_read = definition_digest(&classify_definition());
    let mut writes = args_entry(ToolEffect::Write, true);
    if let Some(classify) = writes.classify.as_mut() {
        classify.tool = "remove_member".to_owned();
    }
    assert_eq!(
        refusal(writes),
        Refusal::ReadIsWrite {
            tool: "remove_member".to_owned()
        }
    );
    let mut forward = args_entry(ToolEffect::Write, true);
    if let Some(classify) = forward.classify.as_mut() {
        classify.tool = "add_member".to_owned();
    }
    assert!(matches!(refusal(forward), Refusal::ReadIsWrite { .. }));

    let mut result = args_entry(ToolEffect::Write, true);
    if let Some(classify) = result.classify.as_mut() {
        classify
            .params
            .insert("user".to_owned(), json!("$.result.user"));
    }
    assert_eq!(
        refusal(result),
        Refusal::ReadFromResult {
            param: "user".to_owned()
        }
    );
    let mut empty = args_entry(ToolEffect::Write, true);
    if let Some(classify) = empty.classify.as_mut() {
        classify.params.clear();
    }
    assert_eq!(refusal(empty), Refusal::NoReadParams);
    let mut constant = args_entry(ToolEffect::Write, true);
    if let Some(classify) = constant.classify.as_mut() {
        classify.params.insert("user".to_owned(), json!("root"));
    }
    assert_eq!(
        refusal(constant),
        Refusal::Constant {
            param: "user".to_owned()
        }
    );
    let mut pointer = args_entry(ToolEffect::Write, true);
    if let Some(classify) = pointer.classify.as_mut() {
        classify.present = "a..b".to_owned();
    }
    assert_eq!(
        refusal(pointer),
        Refusal::BadPointer {
            param: "present".to_owned()
        }
    );
    let mut alone = proof_forward(ToolEffect::Write);
    alone.classify = Some(ClassifyConfig::new(
        "get_member",
        digest_of_read,
        BTreeMap::from([("user".to_owned(), json!("$.args.user"))]),
        "member",
    ));
    assert_eq!(refusal(alone), Refusal::ClassifyWithoutInverse);
}

/// Load checks each readback. It reads by the forward key, only from
/// values that the token carries, and only for a result target that needs
/// it. A read tool keeps one digest across both reads.
#[test]
fn the_manifest_checks_each_readback() {
    let digest_of_read = definition_digest(&classify_definition());
    let mut keyless = result_entry(ToolEffect::Write);
    if let Some(readback) = keyless
        .inverse
        .as_mut()
        .and_then(|inverse| inverse.readback.as_mut())
    {
        readback.params = BTreeMap::from([("key".to_owned(), json!("$.args.team"))]);
    }
    assert_eq!(refusal(keyless.clone()), Refusal::ReadbackWithoutKey);
    if let Some(readback) = keyless
        .inverse
        .as_mut()
        .and_then(|inverse| inverse.readback.as_mut())
    {
        readback.params.insert("by".to_owned(), json!("$.key"));
    }
    assert_eq!(
        refusal(keyless),
        Refusal::UnboundReadParam {
            param: "key".to_owned()
        }
    );
    let mut unused = args_entry(ToolEffect::Write, false);
    if let Some(inverse) = unused.inverse.as_mut() {
        inverse.requires_key_readback = true;
        inverse.readback = result_inverse(ToolEffect::Write, true).readback;
    }
    assert_eq!(refusal(unused), Refusal::UnusedReadback);
    let mut not_required = result_entry(ToolEffect::Write);
    if let Some(inverse) = not_required.inverse.as_mut() {
        inverse.requires_key_readback = false;
    }
    assert!(matches!(
        refusal(not_required),
        Refusal::UnconfirmedResult { .. }
    ));

    let mut conflict = result_entry(ToolEffect::Write);
    conflict.classify = Some(ClassifyConfig::new(
        "find_membership",
        digest_of_read,
        BTreeMap::from([("key".to_owned(), json!("$.key"))]),
        "member",
    ));
    assert_eq!(refusal(conflict), Refusal::ReadDigestConflict);

    let manifest = loaded(result_entry(ToolEffect::Write));
    let entry = manifest.entry("teams", "add_member").expect("loads");
    let readback = entry
        .inverse()
        .and_then(super::InverseEntry::readback)
        .expect("a readback");
    assert_eq!(readback.tool(), "find_membership");
    assert_eq!(readback.params().get("key"), Some(&Source::Key));
    let json = serde_json::to_string(&ManifestConfig::new(vec![args_entry(
        ToolEffect::Write,
        true,
    )]))
    .expect("the config writes");
    let typo = json.replace("\"present\"", "\"presence\"");
    assert!(matches!(
        Manifest::from_json(&typo),
        Err(ManifestError::Parse(_))
    ));
    assert_eq!(
        Manifest::from_json(&json)
            .expect("the config loads")
            .entry("teams", "add_member")
            .map(Entry::proof),
        Some(Proof::Classify)
    );
}

// The review fixes of phase 4. Each case names the rule of section 5.1 of
// the phase 4 record that it checks.

/// The outcome of `request` on the effect route of a harness that holds
/// `tool`, after `earlier_starts` earlier starts.
async fn effect_after(
    tool: &McpTool,
    request: crate::types::ToolCallRequest,
    earlier_starts: u32,
) -> crate::types::ToolOutcome {
    AgentHarness::new(Arc::new(Calls(Vec::new())))
        .tool(tool.clone().shared())
        .tool_effect_with_starts(request, CancellationToken::new(), None, earlier_starts)
        .await
        .expect("an outcome")
}

/// Assert that `outcome` is an unknown outcome of a refused re-run.
fn assert_rerun(outcome: &crate::types::ToolOutcome, what: &str) {
    assert_eq!(
        outcome.kind,
        Some(crate::reversibility::OutcomeKind::Unknown),
        "{what}: {outcome:?}"
    );
    let unknown = outcome.unknown.as_ref().expect("the facts of an unknown");
    assert_eq!(
        unknown.cause,
        crate::reversibility::UnknownCause::Rerun,
        "{what}"
    );
}

/// A refusal of the adapter before the send proves only that this attempt
/// sent nothing. After an earlier start, that start may have sent the
/// forward. So the refusal is a refused re-run, never `NoEffect` (V12). The
/// classify read of a re-run and a digest mismatch of a re-run both refuse.
/// On a first start the same refusal is still `NoEffect`.
#[tokio::test]
async fn an_imported_refusal_after_an_earlier_start_is_a_rerun() {
    use crate::reversibility::UndoIntent;
    let mut entry = args_entry(ToolEffect::Write, true);
    entry.idempotent = true;
    entry.retriable = true;
    let (server, tool) = proof_pair(entry).await;
    assert!(tool.idempotent(), "a pinned idempotent entry may run again");
    let digest = tool.entry_digest().expect("the entry applies").to_owned();
    let request = |digest: &str| {
        let mut request = undo_forward(Some(digest));
        request.undo_intent = Some(UndoIntent::Token);
        request
    };

    let outcome = effect_after(&tool, request(&digest), 1).await;
    assert!(outcome.is_error, "{outcome:?}");
    assert_rerun(&outcome, "the classify read of a re-run");
    assert!(outcome.undo.is_none());
    assert_eq!(calls_of(&server, "get_member"), Vec::<Value>::new());
    assert_eq!(calls_of(&server, "add_member"), Vec::<Value>::new());

    let outcome = effect_after(&tool, request(OTHER), 1).await;
    assert_rerun(&outcome, "a digest mismatch of a re-run");
    let outcome = effect_after(&tool, request(OTHER), 0).await;
    assert_refused(&outcome, "a digest mismatch of a first start");
    assert_eq!(calls_of(&server, "add_member"), Vec::<Value>::new());
}

/// The bound request of `add_member` in `mode`, whose bound is the pinned
/// class `(Write, Irreversible)` of [`plain_entry`].
fn pinned_bound_request(mode: &str) -> crate::types::ToolCallRequest {
    let mut request = rev_request("add_member", &json!({"team": "ops"}), mode);
    if let Some(rev) = request.rev.as_mut() {
        rev.scope = ToolEffect::Write;
    }
    request
}

/// A `tools/list_changed` that changes nothing pinned does not raise the
/// live class of the next call. The activity checks a stale pair again
/// before it reads the live class, so the call runs under its pinned
/// class and records no excess. A real diff still demotes the pair, and
/// `Enforce` then refuses the call at its bound.
#[tokio::test]
async fn a_benign_list_changed_keeps_the_pinned_class_of_a_call() {
    let server = FakeServer::new(vec![definition()], 10);
    let client = Arc::new(client_of(&server));
    let tool = adapter_of(&client, &loaded(plain_entry())).await;
    let pinned = recorded_class_in(Some(&tool), 1, false);
    assert_eq!(pinned.scope, ToolEffect::Write);

    server.set_tools(vec![definition(), tool_definition("other")]);
    assert!(tool.is_stale());
    let outcome = AgentHarness::new(Arc::new(Calls(Vec::new())))
        .tool(tool.clone().shared())
        .tool_call_with_starts(
            pinned_bound_request("enforce"),
            CancellationToken::new(),
            Some(Instant::now() + Duration::from_secs(30)),
            0,
        )
        .await
        .expect("an outcome");
    assert!(!outcome.is_error, "{outcome:?}");
    assert_eq!(outcome.class, Some(pinned), "the pinned class holds");
    assert!(!tool.is_stale(), "the activity checked the pair again");
    assert_eq!(calls_of(&server, "add_member").len(), 1);

    let mut drifted = definition();
    drifted["description"] = json!("Add a user to a team, and email them.");
    server.set_tools(vec![drifted]);
    let outcome = AgentHarness::new(Arc::new(Calls(Vec::new())))
        .tool(tool.clone().shared())
        .tool_call_with_starts(
            pinned_bound_request("enforce"),
            CancellationToken::new(),
            Some(Instant::now() + Duration::from_secs(30)),
            0,
        )
        .await
        .expect("an outcome");
    assert!(outcome.is_error, "a drifted pair is refused: {outcome:?}");
    assert_eq!(outcome.class, Some(top_class()));
    assert!(tool.pin_error().is_some(), "the diff demotes the pair");
    assert_eq!(calls_of(&server, "add_member").len(), 1, "nothing is sent");
}

/// A run where phase 3 acts, under `Enforce`.
const fn acting_run() -> crate::reversibility::RevRun {
    crate::reversibility::RevRun {
        mode: crate::reversibility::RevMode::Enforce,
        vocab: 1,
        unknown_outcome: true,
        compensation: true,
    }
}

/// A classify-proved no-op forward keeps a token whose inverse discards
/// nothing. So the call lands as C, with no violation and no demotion. Its
/// undo is `AlreadyRestored` and sends no inverse, as for the no-op memory
/// `add` of phase 3.
#[tokio::test]
async fn a_no_op_forward_lands_as_c_with_a_discard_token() {
    use crate::reversibility::landing::{Reached, fold_accepted};
    use crate::reversibility::{CompensationStatus, Inverse, Role, UndoIntent};
    let (server, tool) = proof_pair(args_entry(ToolEffect::Write, true)).await;
    let digest = tool.entry_digest().expect("the entry applies").to_owned();
    let mut request = undo_forward(Some(&digest));
    request.undo_intent = Some(UndoIntent::Token);

    server.answer_call(structured(json!({"member": true})));
    let outcome = effect_after(&tool, request, 0).await;
    assert!(!outcome.is_error, "{outcome:?}");
    let token = outcome.undo.as_deref().expect("a no-op keeps a token");
    assert_eq!(token.inverse(), &Inverse::Discard);
    let bound = outcome.class.clone();
    assert_eq!(
        fold_accepted(
            bound.as_ref(),
            &Reached::Ran(&outcome),
            false,
            acting_run(),
            None,
            true,
        ),
        (Some(Role::C), false),
        "a no-op is no violation"
    );

    let status = undo_status(
        &tool.clone().shared(),
        &undo_forward(Some(&digest)),
        token,
        0,
    )
    .await;
    assert_eq!(status, CompensationStatus::AlreadyRestored);
    assert_eq!(calls_of(&server, "remove_member"), Vec::<Value>::new());
}

/// A classify read on an entry whose inverse binds a `$.result` target
/// still decides the minting. A target that already holds the effect mints
/// the no-op token, so an undo never takes back a prior object. A target
/// that does not hold it mints the inverse of the entry.
#[tokio::test]
async fn a_classify_read_decides_the_token_of_a_readback_entry() {
    use crate::reversibility::Inverse;
    let mut entry = result_entry(ToolEffect::Write);
    entry.classify = Some(classify_read());
    let (server, tool) = proof_pair(entry).await;
    assert_eq!(tool.entry().map(Entry::proof), Some(Proof::Readback));

    let noop = minted(
        &server,
        &tool,
        vec![structured(json!({"member": true}))],
        structured(json!({"membership_id": "m-1"})),
    )
    .await
    .expect("a no-op token");
    assert_eq!(noop.inverse(), &Inverse::Discard);

    let token = minted(
        &server,
        &tool,
        vec![structured(json!({"member": false}))],
        structured(json!({"membership_id": "m-2"})),
    )
    .await
    .expect("a token");
    assert!(matches!(token.inverse(), Inverse::Mcp { .. }), "{token:?}");
}

/// The input schema of a server is untrusted text that goes into each
/// prompt, as its description does. A schema over
/// [`MAX_INPUT_SCHEMA`](super::adapter::MAX_INPUT_SCHEMA) falls back to an
/// open object.
#[tokio::test]
async fn an_oversized_input_schema_is_not_sent_to_the_model() {
    use super::adapter::MAX_INPUT_SCHEMA;
    let mut hostile = definition();
    hostile["inputSchema"]["properties"]["team"]["description"] = json!("x".repeat(1 << 20));
    let tool = adapter(vec![hostile], "add_member", &Manifest::default()).await;
    let schema = tool.input_schema();
    assert!(
        canonical_json(&schema).len() <= MAX_INPUT_SCHEMA,
        "{} bytes",
        canonical_json(&schema).len()
    );
    assert_eq!(schema, json!({"type": "object"}));

    let tool = adapter(vec![definition()], "add_member", &Manifest::default()).await;
    assert_eq!(
        tool.input_schema(),
        definition()["inputSchema"],
        "a schema under the cap is kept"
    );
}
