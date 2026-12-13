//! Tests of the operator MCP manifest (issue #3054).
//!
//! Sections 3, 5.1 and 6 of `docs/design/DESIGN-2972-4-mcp.md` hold the
//! rules that these cases check.

use serde_json::{Value, json};

use super::canonical::{canonical_json, definition_digest};
use super::{
    EntryConfig, InverseConfig, Manifest, ManifestConfig, ManifestError, PinError, Refusal, Source,
};
use crate::reversibility::Reversibility;
use crate::tool::ToolEffect;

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
