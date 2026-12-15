//! Tests of the write ledger record and its OCSF shape (issue #3071).

use serde_json::{Value, json};

use super::{
    LedgerCallRef, LedgerClass, LedgerCode, LedgerCodes, LedgerId, LedgerStamp, LedgerStep,
    LedgerTag, LedgerTags, LedgerUnknown, MAX_LEDGER_CODE_BYTES, MAX_LEDGER_ID_BYTES,
    MAX_LEDGER_TAGS, OCSF_ACTIVITY_OTHER, OCSF_CLASS_API_ACTIVITY, OCSF_PROFILE_AI_OPERATION,
    OUTCOME_AWAITING_AUTHORIZATION, OUTCOME_EFFECT, OUTCOME_NO_EFFECT, OUTCOME_UNKNOWN,
    WRITE_LEDGER_EXTENSION, WRITE_LEDGER_STREAM, WriteLedgerEntry, WriteLedgerError,
    WriteLedgerRecord,
};
use crate::ledger_digest::{DigestRole, LedgerDigest, LedgerKey};
use crate::time::Timestamp;
use crate::types::{ActivityExecId, ExecutionId};

const SECRET_ARGS: &[u8] = br#"{"to":"alice@example.com","amount":4200}"#;
const SECRET_RESULT: &[u8] = br#"{"sent":"alice@example.com"}"#;

fn code(text: &str) -> LedgerCode {
    LedgerCode::new(text).unwrap()
}

fn at() -> Timestamp {
    "2026-12-14T16:30:00.123Z".parse().unwrap()
}

fn stamp() -> LedgerStamp {
    LedgerStamp::new(code(WRITE_LEDGER_STREAM), 0, 7, [1; 32], [2; 32])
}

/// A call entry with every field set, digests included.
fn full_entry(key: &LedgerKey) -> WriteLedgerEntry {
    let execution = ExecutionId::new();
    let mut entry = WriteLedgerEntry::new(
        execution,
        ActivityExecId::new(),
        code("agent_tool_effect"),
        2,
        LedgerStep::Call,
        at(),
    );
    entry.call = Some(LedgerCallRef::new(
        execution,
        3,
        LedgerId::new("toolu_01ABC").unwrap(),
    ));
    entry.tool = Some(LedgerId::new("send_email").unwrap());
    entry.outcome = Some(code(OUTCOME_UNKNOWN));
    entry.unknown = Some(LedgerUnknown::new(code("timeout"), true, 2));
    let mut class = LedgerClass::new(code("external"), code("residue"), code("declared"));
    class.declared = Some(code("clean"));
    class.retriable = false;
    class.confined = false;
    entry.class = Some(class);
    entry.residue = LedgerTags::new(vec![
        LedgerTag::new(code("observation"), Some(code("mail.read"))),
        LedgerTag::new(code("unknown"), None),
    ])
    .unwrap();
    entry.irreversible =
        LedgerTags::new(vec![LedgerTag::new(code("delivered"), Some(code("smtp")))]).unwrap();
    entry.violations = LedgerCodes::new(vec![code("precondition_echo")]).unwrap();
    entry.waiver = Some(code("native"));
    entry.input_digest = Some(key.digest(DigestRole::new("tool_args").unwrap(), SECRET_ARGS));
    entry.output_digest = Some(key.digest(DigestRole::new("tool_result").unwrap(), SECRET_RESULT));
    entry
}

/// Every key path of `value`, with arrays read through their elements.
fn key_paths(value: &Value, prefix: &str, out: &mut Vec<String>) {
    match value {
        Value::Object(map) => {
            for (key, inner) in map {
                let path = format!("{prefix}/{key}");
                out.push(path.clone());
                key_paths(inner, &path, out);
            }
        }
        Value::Array(items) => {
            for item in items {
                key_paths(item, prefix, out);
            }
        }
        _ => {}
    }
}

#[test]
fn a_ledger_record_serializes_with_no_payload_field() {
    let key = LedgerKey::generate();
    let record = WriteLedgerRecord::new(full_entry(&key), stamp()).unwrap();
    let text = serde_json::to_string(&record).unwrap();

    // No payload text and no plain SHA-256 of a payload reaches the wire.
    for secret in [SECRET_ARGS, SECRET_RESULT] {
        let plain = std::str::from_utf8(secret).unwrap();
        assert!(!text.contains(plain), "payload on the wire: {text}");
        let sha = sha256_hex(secret);
        assert!(!text.contains(&sha), "plain digest on the wire: {text}");
    }
    assert!(!text.contains("alice"), "{text}");

    // No key names a payload field.
    let value: Value = serde_json::from_str(&text).unwrap();
    let mut paths = Vec::new();
    key_paths(&value, "", &mut paths);
    for path in &paths {
        let leaf = path.rsplit('/').next().unwrap();
        for banned in [
            "input",
            "output",
            "args",
            "arguments",
            "result",
            "content",
            "payload",
            "message",
            "evidence",
            "proven_at",
            "canary_id",
        ] {
            assert_ne!(leaf, banned, "payload-shaped field {path}");
        }
    }

    // The digests are keyed: the key recomputes them, and the hex is 64 chars.
    let ext = &value[WRITE_LEDGER_EXTENSION]["entry"];
    let input = ext["input_digest"].as_str().unwrap();
    assert_eq!(input.len(), 64);
    let parsed = LedgerDigest::from_hex(input).unwrap();
    assert!(key.matches(DigestRole::new("tool_args").unwrap(), SECRET_ARGS, &parsed));
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::Digest as _;
    use std::fmt::Write as _;
    let digest = sha2::Sha256::digest(bytes);
    let mut text = String::new();
    for byte in digest {
        write!(text, "{byte:02x}").unwrap();
    }
    text
}

#[test]
fn the_record_follows_the_ocsf_api_activity_class_with_the_ai_operation_profile() {
    let key = LedgerKey::generate();
    let entry = full_entry(&key);
    let execution = entry.execution_id;
    let record = WriteLedgerRecord::new(entry, stamp()).unwrap();
    let value = serde_json::to_value(&record).unwrap();

    assert_eq!(value["class_uid"], json!(OCSF_CLASS_API_ACTIVITY));
    assert_eq!(value["class_uid"], json!(6003));
    assert_eq!(value["category_uid"], json!(6));
    assert_eq!(value["activity_id"], json!(OCSF_ACTIVITY_OTHER));
    assert_eq!(value["type_uid"], json!(600_399));
    assert_eq!(value["activity_name"], json!("call"));
    assert_eq!(value["severity_id"], json!(1));
    assert_eq!(value["time"], json!(at().as_millisecond()));
    assert_eq!(value["status_id"], json!(0), "an unknown outcome");
    assert_eq!(value["status_code"], json!("unknown"));
    assert_eq!(
        value["metadata"]["profiles"],
        json!([OCSF_PROFILE_AI_OPERATION])
    );
    assert_eq!(value["metadata"]["version"], json!("1.10.0"));
    assert_eq!(
        value["metadata"]["extensions"][0]["name"],
        json!(WRITE_LEDGER_EXTENSION)
    );
    assert_eq!(value["metadata"]["sequence"], json!(7));
    assert_eq!(
        value["metadata"]["correlation_uid"],
        json!(execution.to_string())
    );
    assert_eq!(value["api"]["operation"], json!("send_email"));
    assert_eq!(value["api"]["service"]["name"], json!("agent_tool_effect"));
    assert_eq!(value["ai_agent"]["uid"], json!(execution.to_string()));
    assert_eq!(value["ai_capability"]["name"], json!("send_email"));
    assert_eq!(value["ai_capability"]["type"], json!("tool"));
    // Class, residue and waiver sit in the extension.
    let ext = &value[WRITE_LEDGER_EXTENSION];
    assert_eq!(ext["entry"]["class"]["class"], json!("residue"));
    assert_eq!(ext["entry"]["class"]["basis"], json!("declared"));
    assert_eq!(ext["entry"]["class"]["declared"], json!("clean"));
    assert_eq!(
        ext["entry"]["residue"],
        json!([{"kind": "observation", "code": "mail.read"}, {"kind": "unknown", "code": null}])
    );
    assert_eq!(ext["entry"]["waiver"], json!("native"));
    assert_eq!(ext["stream"]["stream_id"], json!(WRITE_LEDGER_STREAM));
    assert_eq!(ext["stream"]["seq"], json!(7));
    assert_eq!(ext["stream"]["chain_prev"], json!("01".repeat(32)));
    assert_eq!(ext["stream"]["chain_hash"], json!("02".repeat(32)));
}

#[test]
fn each_outcome_code_maps_to_one_ocsf_status() {
    let cases = [
        (Some(OUTCOME_EFFECT), 1, "Success"),
        (Some(OUTCOME_NO_EFFECT), 2, "Failure"),
        (Some(OUTCOME_UNKNOWN), 0, "Unknown"),
        (Some(OUTCOME_AWAITING_AUTHORIZATION), 99, "Other"),
        (Some("a_later_kind"), 99, "Other"),
        (None, 0, "Unknown"),
    ];
    for (outcome, id, name) in cases {
        let mut entry = WriteLedgerEntry::new(
            ExecutionId::new(),
            ActivityExecId::new(),
            code("agent_tool_call"),
            1,
            LedgerStep::Call,
            at(),
        );
        entry.outcome = outcome.map(code);
        let value = serde_json::to_value(WriteLedgerRecord::new(entry, stamp()).unwrap()).unwrap();
        assert_eq!(value["status_id"], json!(id), "{outcome:?}");
        assert_eq!(value["status"], json!(name), "{outcome:?}");
    }
}

#[test]
fn unset_fields_serialize_as_null() {
    let entry = WriteLedgerEntry::new(
        ExecutionId::new(),
        ActivityExecId::new(),
        code("agent_tool_call"),
        1,
        LedgerStep::Timeout,
        at(),
    );
    let value = serde_json::to_value(WriteLedgerRecord::new(entry, stamp()).unwrap()).unwrap();
    let inner = &value[WRITE_LEDGER_EXTENSION]["entry"];
    for key in [
        "call",
        "tool",
        "outcome",
        "unknown",
        "class",
        "waiver",
        "compensation",
        "input_digest",
        "output_digest",
    ] {
        assert!(
            inner.as_object().unwrap().contains_key(key),
            "{key} is omitted"
        );
        assert_eq!(inner[key], Value::Null, "{key}");
    }
    for key in ["residue", "irreversible", "violations"] {
        assert_eq!(inner[key], json!([]), "{key}");
    }
    for key in ["status_code", "ai_capability", "ai_model", "src_endpoint"] {
        assert!(value.as_object().unwrap().contains_key(key), "{key}");
        assert_eq!(value[key], Value::Null, "{key}");
    }
    assert_eq!(value["api"]["operation"], json!("agent_tool_call"));
    assert_eq!(value["activity_name"], json!("timeout"));
    let mut class = LedgerClass::new(code("write"), code("clean"), code("declared"));
    class.declared = None;
    let class = serde_json::to_value(class).unwrap();
    assert_eq!(class["declared"], Value::Null);
}

#[test]
fn a_record_round_trips_every_field() {
    let key = LedgerKey::generate();
    let mut entry = full_entry(&key);
    entry.truncated = true;
    let record = WriteLedgerRecord::new(entry.clone(), stamp()).unwrap();
    let text = serde_json::to_vec(&record).unwrap();
    let back: WriteLedgerRecord = serde_json::from_slice(&text).unwrap();
    back.check().unwrap();
    assert_eq!(back, record);
    assert_eq!(back.entry(), &entry);
    assert_eq!(back.stamp(), &stamp());
    // The encode is deterministic, so a redrive is byte-identical.
    assert_eq!(serde_json::to_vec(&back).unwrap(), text);
}

#[test]
fn a_record_whose_ocsf_fields_disagree_with_its_extension_fails_the_check() {
    let key = LedgerKey::generate();
    let record = WriteLedgerRecord::new(full_entry(&key), stamp()).unwrap();
    let mut value = serde_json::to_value(&record).unwrap();
    value["status_id"] = json!(1);
    let forged: WriteLedgerRecord = serde_json::from_value(value).unwrap();
    assert_eq!(forged.check(), Err(WriteLedgerError::Projection));
}

#[test]
fn a_code_outside_the_charset_or_the_cap_is_refused() {
    for bad in ["", "Upper", "white space", "new\nline", "quote\"", "é"] {
        assert!(LedgerCode::new(bad).is_err(), "{bad:?}");
    }
    assert!(LedgerCode::new(&"a".repeat(MAX_LEDGER_CODE_BYTES)).is_ok());
    assert!(LedgerCode::new(&"a".repeat(MAX_LEDGER_CODE_BYTES + 1)).is_err());
    for good in ["swarm.lease", "a-b", "x:y", "tool_args", "0"] {
        assert!(LedgerCode::new(good).is_ok(), "{good:?}");
    }
    for bad in ["", "white space", "a@example.com", "tab\t", "{}"] {
        assert!(LedgerId::new(bad).is_err(), "{bad:?}");
    }
    assert!(LedgerId::new(&"A".repeat(MAX_LEDGER_ID_BYTES)).is_ok());
    assert!(LedgerId::new(&"A".repeat(MAX_LEDGER_ID_BYTES + 1)).is_err());
    for good in ["toolu_01ABC", "call-9", "github.create_issue", "srv/tool:1"] {
        assert!(LedgerId::new(good).is_ok(), "{good:?}");
    }
    // The decode runs the same check, so a receiver never acts on a bad code.
    assert!(serde_json::from_value::<LedgerCode>(json!("Bad Code")).is_err());
    assert!(serde_json::from_value::<LedgerId>(json!("a b")).is_err());
}

#[test]
fn a_static_code_matches_its_checked_twin() {
    const RESIDUE: LedgerCode = LedgerCode::from_static("residue");
    assert_eq!(RESIDUE, code("residue"));
    assert_eq!(serde_json::to_value(&RESIDUE).unwrap(), json!("residue"));
    let decoded: LedgerCode = serde_json::from_value(json!("residue")).unwrap();
    assert_eq!(decoded, RESIDUE);
}

#[test]
#[should_panic(expected = "not a ledger code")]
fn a_static_code_outside_the_charset_panics() {
    let text: &'static str = Box::leak(String::from("Not A Code").into_boxed_str());
    let _ = LedgerCode::from_static(text);
}

#[test]
fn a_list_over_the_cap_is_refused() {
    let tags = vec![LedgerTag::new(code("capture"), None); MAX_LEDGER_TAGS + 1];
    assert_eq!(
        LedgerTags::new(tags.clone()),
        Err(WriteLedgerError::TooMany(MAX_LEDGER_TAGS + 1))
    );
    assert!(LedgerTags::new(tags[..MAX_LEDGER_TAGS].to_vec()).is_ok());
    let codes = vec![code("late_expiry"); MAX_LEDGER_TAGS + 1];
    assert!(LedgerCodes::new(codes).is_err());
    let wire = json!(vec![
        json!({"kind": "capture", "code": null});
        MAX_LEDGER_TAGS + 1
    ]);
    assert!(serde_json::from_value::<LedgerTags>(wire).is_err());
}

#[test]
fn only_a_call_step_carries_a_digest() {
    let key = LedgerKey::generate();
    let digest = key.digest(DigestRole::new("tool_args").unwrap(), SECRET_ARGS);
    for step in [
        LedgerStep::Compensation,
        LedgerStep::Timeout,
        LedgerStep::Cancel,
    ] {
        for which in [0, 1] {
            let mut entry = WriteLedgerEntry::new(
                ExecutionId::new(),
                ActivityExecId::new(),
                code("agent_tool_call"),
                1,
                step,
                at(),
            );
            if which == 0 {
                entry.input_digest = Some(digest);
            } else {
                entry.output_digest = Some(digest);
            }
            assert_eq!(
                entry.check(),
                Err(WriteLedgerError::DigestOnCodeOnlyStep),
                "{step:?}"
            );
            assert!(WriteLedgerRecord::new(entry, stamp()).is_err());
        }
    }
    let mut call = WriteLedgerEntry::new(
        ExecutionId::new(),
        ActivityExecId::new(),
        code("agent_tool_call"),
        1,
        LedgerStep::Call,
        at(),
    );
    call.input_digest = Some(digest);
    assert_eq!(call.check(), Ok(()));
}

#[test]
fn a_compensation_step_holds_refs_and_codes_only() {
    let original = ExecutionId::new();
    let mut entry = WriteLedgerEntry::new(
        ExecutionId::new(),
        ActivityExecId::new(),
        code("agent_tool_compensate"),
        1,
        LedgerStep::Compensation,
        at(),
    );
    entry.call = Some(LedgerCallRef::new(
        original,
        4,
        LedgerId::new("toolu_9").unwrap(),
    ));
    entry.compensation = Some(LedgerTag::new(code("refused"), Some(code("durable_agent"))));
    let record = WriteLedgerRecord::new(entry, stamp()).unwrap();
    let value = serde_json::to_value(&record).unwrap();
    assert_eq!(value["activity_name"], json!("compensation"));
    let inner = &value[WRITE_LEDGER_EXTENSION]["entry"];
    assert_eq!(
        inner["call"],
        json!({"execution_id": original.to_string(), "step": 4, "call_id": "toolu_9"})
    );
    assert_eq!(
        inner["compensation"],
        json!({"kind": "refused", "code": "durable_agent"})
    );
    assert_eq!(inner["input_digest"], Value::Null);
    assert_eq!(inner["output_digest"], Value::Null);
}

#[test]
fn a_digest_decodes_from_lowercase_hex_only() {
    let key = LedgerKey::generate();
    let digest = key.digest(DigestRole::new("tool_args").unwrap(), b"x");
    let hex = digest.to_hex();
    assert_eq!(LedgerDigest::from_hex(&hex).unwrap(), digest);
    assert!(LedgerDigest::from_hex(&hex.to_uppercase()).is_err());
    assert!(LedgerDigest::from_hex(&hex[..62]).is_err());
    assert!(LedgerDigest::from_hex(&format!("{}zz", &hex[..62])).is_err());
    let wire = serde_json::to_value(digest).unwrap();
    assert_eq!(wire, json!(hex));
    assert_eq!(
        serde_json::from_value::<LedgerDigest>(wire).unwrap(),
        digest
    );
}

#[test]
fn the_stamp_refuses_a_negative_seq_and_bad_chain_hex() {
    let mut value = serde_json::to_value(stamp()).unwrap();
    value["chain_prev"] = json!("zz".repeat(32));
    assert!(serde_json::from_value::<LedgerStamp>(value).is_err());
    let mut value = serde_json::to_value(stamp()).unwrap();
    value["chain_hash"] = json!("AB".repeat(32));
    assert!(serde_json::from_value::<LedgerStamp>(value).is_err());
    let negative = LedgerStamp::new(code(WRITE_LEDGER_STREAM), 0, -1, [0; 32], [0; 32]);
    let key = LedgerKey::generate();
    assert_eq!(
        WriteLedgerRecord::new(full_entry(&key), negative),
        Err(WriteLedgerError::Seq(-1))
    );
}

#[test]
fn the_debug_output_holds_no_key_material() {
    let key = LedgerKey::generate();
    let record = WriteLedgerRecord::new(full_entry(&key), stamp()).unwrap();
    let text = format!("{record:?}");
    assert!(!text.contains("alice"), "{text}");
}
