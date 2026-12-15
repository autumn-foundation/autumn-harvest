//! Tests of the stored row form of a ledger entry (issue #3072).

use super::{
    FLAG_CONFINED, FLAG_RECONCILABLE, FLAG_RETRIABLE, FLAG_TRUNCATED, LedgerCallRef, LedgerClass,
    LedgerCode, LedgerCodes, LedgerId, LedgerRow, LedgerRowStamp, LedgerStep, LedgerTag,
    LedgerTags, LedgerUnknown, MAX_LEDGER_ENTRIES_PER_ATTEMPT, StoredLedgerKey, WriteLedgerEntry,
    WriteLedgerError, rows_of_attempt, step_name,
};
use crate::ledger_digest::{DigestRole, LedgerKey, LedgerRoot};
use crate::time::Timestamp;
use crate::types::{ActivityExecId, ExecutionId};

fn code(text: &str) -> LedgerCode {
    LedgerCode::new(text).unwrap()
}

fn at() -> Timestamp {
    "2026-12-14T17:21:14.123456Z".parse().unwrap()
}

fn full_call(key: &LedgerKey) -> WriteLedgerEntry {
    let execution = ExecutionId::new();
    let mut entry = WriteLedgerEntry::new(
        execution,
        ActivityExecId::new(),
        code("agent_tool_effect"),
        u32::MAX,
        LedgerStep::Call,
        at(),
    );
    entry.call = Some(LedgerCallRef::new(
        execution,
        u32::MAX,
        LedgerId::new("toolu_01/ABC:x").unwrap(),
    ));
    entry.tool = Some(LedgerId::new("Send.Email").unwrap());
    entry.outcome = Some(code("unknown"));
    entry.unknown = Some(LedgerUnknown::new(code("timeout"), true, 7));
    let mut class = LedgerClass::new(code("external"), code("residue"), code("declared"));
    class.declared = Some(code("clean"));
    class.retriable = true;
    class.confined = true;
    entry.class = Some(class);
    entry.residue = LedgerTags::new(vec![
        LedgerTag::new(code("observation"), Some(code("mail.read:v1"))),
        LedgerTag::new(code("unknown"), None),
    ])
    .unwrap();
    entry.irreversible = LedgerTags::new(vec![LedgerTag::new(code("notification"), None)]).unwrap();
    entry.violations =
        LedgerCodes::new(vec![code("undeclared_effect"), code("late-result")]).unwrap();
    entry.waiver = Some(code("native"));
    entry.compensation = None;
    entry.truncated = true;
    entry.input_digest = Some(key.digest(DigestRole::new("tool_args").unwrap(), b"{\"a\":1}"));
    entry.output_digest = Some(key.digest(DigestRole::new("tool_result").unwrap(), b"ok"));
    entry
}

fn round_trip(entry: &WriteLedgerEntry, index: usize) -> WriteLedgerEntry {
    let row = LedgerRow::from_entry(entry, index).unwrap();
    let stored = row.into_stored(LedgerRowStamp::default()).unwrap();
    assert_eq!(stored.entry_index as usize, index);
    assert!(stored.export.is_none());
    stored.entry
}

#[test]
fn every_field_of_a_call_round_trips() {
    let key = LedgerKey::generate();
    let entry = full_call(&key);
    assert_eq!(round_trip(&entry, 0), entry);
    let row = LedgerRow::from_entry(&entry, 3).unwrap();
    assert_eq!(
        row.flags,
        FLAG_RETRIABLE | FLAG_CONFINED | FLAG_RECONCILABLE | FLAG_TRUNCATED
    );
    assert_eq!(row.residue, "observation=mail.read:v1 unknown");
    assert_eq!(row.irreversible, "notification");
    assert_eq!(row.violations, "undeclared_effect late-result");
    assert_eq!(row.entry_index, 3);
    assert_eq!(row.step, "call");
}

#[test]
fn each_step_round_trips_with_its_codes_only() {
    for step in LedgerStep::ALL {
        let mut entry = WriteLedgerEntry::new(
            ExecutionId::new(),
            ActivityExecId::new(),
            code("agent_tool_effect"),
            0,
            step,
            at(),
        );
        if step == LedgerStep::Compensation {
            entry.compensation = Some(LedgerTag::new(code("restored"), Some(code("undo.v1"))));
        }
        let row = LedgerRow::from_entry(&entry, 0).unwrap();
        assert_eq!(row.residue, "");
        assert_eq!(row.flags, 0);
        assert_eq!(round_trip(&entry, 0), entry, "{step:?}");
        assert_eq!(step_name(step.as_str()).unwrap(), step.as_str());
    }
    assert_eq!(step_name("other"), Err(WriteLedgerError::Row("step")));
}

#[test]
fn a_finer_time_keeps_its_microseconds() {
    let mut entry = full_call(&LedgerKey::generate());
    entry.occurred_at = "2026-12-14T17:21:14.123456789Z".parse().unwrap();
    let back = round_trip(&entry, 0);
    assert_eq!(back.occurred_at, at());
}

#[test]
fn the_row_refuses_a_bad_batch_before_any_column() {
    let key = LedgerKey::generate();
    let mut digested = full_call(&key);
    digested.step = LedgerStep::Timeout;
    assert_eq!(
        LedgerRow::from_entry(&digested, 0),
        Err(WriteLedgerError::DigestOnCodeOnlyStep)
    );
    let entry = full_call(&key);
    assert_eq!(
        LedgerRow::from_entry(&entry, MAX_LEDGER_ENTRIES_PER_ATTEMPT),
        Err(WriteLedgerError::Row("entry_index"))
    );

    let rows = rows_of_attempt(&[entry.clone(), entry.clone()]).unwrap();
    assert_eq!(rows[1].entry_index, 1);
    let mut other = entry.clone();
    other.attempt = 1;
    assert_eq!(
        rows_of_attempt(&[entry.clone(), other]),
        Err(WriteLedgerError::Row("one_attempt"))
    );
    let many = vec![entry; MAX_LEDGER_ENTRIES_PER_ATTEMPT + 1];
    assert_eq!(
        rows_of_attempt(&many),
        Err(WriteLedgerError::Row("entries_per_attempt"))
    );
    assert_eq!(rows_of_attempt(&[]), Ok(Vec::new()));
}

/// One change of a column of a valid row.
type Change = Box<dyn Fn(&mut LedgerRow)>;

/// A valid row, then one change of a column, then the rule that it breaks.
#[test]
fn the_decode_refuses_each_broken_rule() {
    let base = LedgerRow::from_entry(&full_call(&LedgerKey::generate()), 0).unwrap();
    let cases: Vec<(&str, Change)> = vec![
        ("flags", Box::new(|r| r.flags = 16)),
        ("step", Box::new(|r| r.step = "commit")),
        (
            "activity_type",
            Box::new(|r| r.activity_type = "Effect".into()),
        ),
        ("call", Box::new(|r| r.call_id = None)),
        ("tool", Box::new(|r| r.tool = Some("send email".into()))),
        (
            "outcome",
            Box::new(|r| r.outcome = Some("{\"to\":\"alice@example.com\"}".into())),
        ),
        ("unknown", Box::new(|r| r.unknown_attempt = None)),
        ("attempt", Box::new(|r| r.attempt = -1)),
        ("call_step", Box::new(|r| r.call_step = Some(1 << 40))),
        ("class", Box::new(|r| r.class_basis = None)),
        ("residue", Box::new(|r| r.residue = "a  b".into())),
        ("residue", Box::new(|r| r.residue = "a=b=c".into())),
        ("residue", Box::new(|r| r.residue = " a".into())),
        ("violations", Box::new(|r| r.violations = "a=b".into())),
        (
            "violations",
            Box::new(|r| r.violations = vec!["x"; 17].join(" ")),
        ),
        (
            "compensation",
            Box::new(|r| r.compensation = Some("=x".into())),
        ),
        (
            "input_digest",
            Box::new(|r| r.input_digest = Some(vec![0; 31])),
        ),
        ("entry_index", Box::new(|r| r.entry_index = 64)),
        ("entry_index", Box::new(|r| r.entry_index = -1)),
    ];
    for (rule, change) in cases {
        let mut row = base.clone();
        change(&mut row);
        assert_eq!(
            row.into_stored(LedgerRowStamp::default()),
            Err(WriteLedgerError::Row(rule)),
            "{rule}"
        );
    }

    let mut no_unknown = base.clone();
    no_unknown.unknown_cause = None;
    no_unknown.unknown_attempt = None;
    assert_eq!(
        no_unknown.into_stored(LedgerRowStamp::default()),
        Err(WriteLedgerError::Row("unknown")),
        "the reconcilable bit needs an unknown outcome"
    );
    let mut no_class = base.clone();
    no_class.class_scope = None;
    no_class.class_code = None;
    no_class.class_basis = None;
    no_class.class_declared = None;
    no_class.flags &= !(FLAG_RETRIABLE | FLAG_CONFINED);
    let mut declared_only = no_class.clone();
    declared_only.class_declared = Some("clean".into());
    assert_eq!(
        declared_only.into_stored(LedgerRowStamp::default()),
        Err(WriteLedgerError::Row("class"))
    );
    no_class.flags |= FLAG_CONFINED;
    assert_eq!(
        no_class.into_stored(LedgerRowStamp::default()),
        Err(WriteLedgerError::Row("class")),
        "a class bit needs a class"
    );
    let mut digest_on_cancel = base;
    digest_on_cancel.step = "cancel";
    assert_eq!(
        digest_on_cancel.into_stored(LedgerRowStamp::default()),
        Err(WriteLedgerError::DigestOnCodeOnlyStep)
    );
}

#[test]
fn the_stamp_is_all_or_nothing() {
    let row = LedgerRow::from_entry(&full_call(&LedgerKey::generate()), 0).unwrap();
    let full = LedgerRowStamp {
        export_seq: Some(9),
        chain_prev: Some(vec![1; 32]),
        chain_hash: Some(vec![2; 32]),
    };
    let export = row
        .clone()
        .into_stored(full.clone())
        .unwrap()
        .export
        .unwrap();
    assert_eq!(
        (export.seq, export.chain_prev, export.chain_hash),
        (9, [1; 32], [2; 32])
    );
    let broken = [
        LedgerRowStamp {
            export_seq: Some(9),
            ..LedgerRowStamp::default()
        },
        LedgerRowStamp {
            export_seq: Some(0),
            ..full.clone()
        },
        LedgerRowStamp {
            chain_hash: Some(vec![2; 31]),
            ..full.clone()
        },
        LedgerRowStamp {
            chain_prev: None,
            ..full
        },
    ];
    for stamp in broken {
        assert!(matches!(
            row.clone().into_stored(stamp),
            Err(WriteLedgerError::Row("stamp" | "chain_hash"))
        ));
    }
}

#[test]
fn a_key_row_is_live_or_destroyed() {
    let root = LedgerRoot::generate();
    let execution = ExecutionId::new();
    let sealed = LedgerKey::generate().seal(&root, execution);
    let live =
        StoredLedgerKey::from_columns(Some("root-1".into()), Some(sealed.as_bytes().to_vec()))
            .unwrap();
    assert_eq!(
        live,
        StoredLedgerKey::Live {
            root_id: code("root-1"),
            sealed
        }
    );
    assert!(!format!("{live:?}").contains(&format!("{:?}", sealed.as_bytes())));
    assert_eq!(
        StoredLedgerKey::from_columns(None, None),
        Ok(StoredLedgerKey::Destroyed)
    );
    assert_eq!(
        StoredLedgerKey::from_columns(Some("root-1".into()), None),
        Err(WriteLedgerError::Row("key_marker"))
    );
    assert_eq!(
        StoredLedgerKey::from_columns(Some("Root 1".into()), Some(vec![0; 32])),
        Err(WriteLedgerError::Row("root_id"))
    );
    assert_eq!(
        StoredLedgerKey::from_columns(Some("root-1".into()), Some(vec![0; 31])),
        Err(WriteLedgerError::Row("sealed_key"))
    );
}
