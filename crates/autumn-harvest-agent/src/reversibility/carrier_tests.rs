//! The reversibility fields on the task, the profile, the state, the report
//! and the model-turn request (issue #2989).
//!
//! An old payload decodes and encodes to the same value, and each new field
//! is omitted when it is unset. Each payload decodes through the public
//! decoder of its type, so the hand-written `AgentTask` decoder runs.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use super::{
    Demotion, RevCounters, RevMode, RevTurn, Reversibility, SeedPhase, UnitSeed, Waiver,
    WaiverSource,
};
use crate::agent::{AgentProfile, AgentState};
use crate::tool::ToolEffect;
use crate::types::{AgentReport, AgentTask, ModelTurnRequest};

/// Recorded `agent_loop` histories of earlier releases. No fixture changes
/// here.
const LOOP_FIXTURES: [&str; 3] = [
    include_str!("../../tests/fixtures/full_round_2456_history.json"),
    include_str!("../../tests/fixtures/pre_draw_history.json"),
    include_str!("../../tests/fixtures/pre_2481_history.json"),
];

/// A recorded history of a durable agent and of an `agent_loop` run.
const AGENT_FIXTURE: &str = include_str!("../../tests/fixtures/pre_notice_history.json");

fn decode<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).expect("the value decodes")
}

fn encode<T: serde::Serialize>(value: &T) -> Value {
    serde_json::to_value(value).expect("the value encodes")
}

/// Decode `old` as `T`, encode it again, and require the same value.
fn same_value<T: serde::Serialize + serde::de::DeserializeOwned>(old: &Value) {
    let decoded: T = decode(old.clone());
    assert_eq!(&encode(&decoded), old);
}

/// Decode `old` as `T`, encode it again, and require the same bytes.
fn same_bytes<T: serde::Serialize + serde::de::DeserializeOwned>(old: &str) {
    let decoded: T = serde_json::from_str(old).expect("the old payload decodes");
    let again = serde_json::to_string(&decoded).expect("the payload encodes");
    assert_eq!(again, old);
}

/// The counts of the payloads that [`check_history`] checked.
#[derive(Default)]
struct Seen {
    tasks: u32,
    reports: u32,
    turns: u32,
    states: u32,
    profiles: u32,
}

/// Check each task, report, model-turn request, state and profile of one
/// recorded history.
fn check_history(history: &Value, seen: &mut Seen) {
    let events = history["events"]
        .as_array()
        .expect("the history has events");
    let durable = history["workflow_id"].is_string();
    let mut names = BTreeMap::new();
    for event in events {
        let data = &event["data"];
        match event["type"].as_str() {
            Some("WorkflowStarted") if !durable => {
                same_value::<AgentTask>(&data["input"]);
                seen.tasks += 1;
            }
            Some("WorkflowCompleted") if durable => {
                same_value::<AgentState>(&data["output"]);
                seen.states += 1;
            }
            Some("WorkflowCompleted") => {
                same_value::<AgentReport>(&data["output"]);
                seen.reports += 1;
            }
            Some("SideEffectRecorded") if data["kind"] == "EntityState" => {
                same_value::<AgentState>(&data["value"]["state"]);
                seen.states += 1;
            }
            Some("ActivityScheduled") => {
                let name = data["name"].as_str().expect("an activity has a name");
                names.insert(data["activity_id"].to_string(), name);
                if name == "agent_model_turn" {
                    same_value::<ModelTurnRequest>(&data["input"]);
                    seen.turns += 1;
                }
            }
            Some("ActivityCompleted")
                if names.get(&data["activity_id"].to_string()) == Some(&"agent_profile") =>
            {
                same_value::<AgentProfile>(&data["output"]);
                seen.profiles += 1;
            }
            _ => {}
        }
    }
}

fn sample_waiver() -> Waiver {
    Waiver::Native {
        tool: "swarm_post".to_owned(),
        scope: ToolEffect::Write,
        class: Reversibility::Irreversible,
        sources: BTreeSet::from([WaiverSource::Run]),
        expires_at: None,
    }
}

fn sample_counters() -> RevCounters {
    RevCounters {
        units: 2,
        shadow_starts: 1,
        ..RevCounters::default()
    }
}

#[test]
fn old_task_and_state_payloads_decode_and_reencode_unchanged() {
    let mut seen = Seen::default();
    for fixture in LOOP_FIXTURES {
        let history: Value = serde_json::from_str(fixture).expect("the fixture parses");
        check_history(&history, &mut seen);
    }
    let both: Value = serde_json::from_str(AGENT_FIXTURE).expect("the fixture parses");
    check_history(&both["agent"], &mut seen);
    check_history(&both["agent_loop"], &mut seen);
    let counts = [
        seen.tasks,
        seen.reports,
        seen.turns,
        seen.states,
        seen.profiles,
    ];
    assert!(counts.iter().all(|count| *count > 0), "{counts:?}");

    // The bytes that a release before the fields wrote for an old task.
    same_bytes::<AgentTask>(concat!(
        r#"{"input":"hi","system":null,"history":[],"session_id":null,"max_steps":2,"#,
        r#""max_total_tokens":null,"max_output_tokens":null,"approval_timeout_secs":5,"#,
        r#""max_request_bytes":null,"deliver":false,"memory_scope":null,"followups":null,"#,
        r#""loop_guard":{"warn_after":4294967295,"stop_after":4294967295,"window":0},"#,
        r#""read_only":false,"unattended":false,"unattended_memory_writes":false,"#,
        r#""run_id_source":"workflow_id"}"#,
    ));
    let task: AgentTask =
        decode(json!({"input": "hi", "max_steps": 2, "approval_timeout_secs": 5}));
    assert!(!task.attended);
    assert_eq!(task.reversibility, None);
    assert!(task.waivers.is_empty());

    let profile: AgentProfile = decode(json!({"kind": "support"}));
    assert_eq!(profile.reversibility, None);
    assert_eq!(profile.waivers, Vec::new());
    // The bytes that a release before the fields wrote for a new profile.
    same_bytes::<AgentProfile>(concat!(
        r#"{"kind":"support","max_steps":8,"approval_timeout_secs":3600,"#,
        r#""read_only":false,"deliver":false,"memory":"none","#,
        r#""loop_guard":{"warn_after":3,"stop_after":5,"window":30},"window":200}"#,
    ));

    let state: AgentState = decode(json!({}));
    assert_eq!(state.followup_unit, None);
    assert!(state.demoted.is_empty());
    assert_eq!(state.violations, 0);
    assert_eq!(state.reversibility, None);

    let report: AgentReport = decode(json!({
        "stop": "completed",
        "text": "done",
        "steps_used": 1,
        "tool_calls": 0,
        "usage": {"input_tokens": 1, "output_tokens": 2},
        "messages": [],
    }));
    assert_eq!(report.reversibility, None);
}

#[test]
fn new_task_and_state_fields_are_omitted_when_unset() {
    let task = AgentTask::new("hi");
    let wire = encode(&task);
    for key in ["attended", "reversibility", "waivers"] {
        assert!(wire.get(key).is_none(), "the task writes {key}: {wire}");
    }
    let set = AgentTask {
        attended: true,
        reversibility: Some(RevMode::Shadow),
        waivers: Box::new([sample_waiver()]),
        ..task
    };
    let wire = encode(&set);
    assert_eq!(wire["attended"], json!(true));
    assert_eq!(wire["reversibility"], json!("shadow"));
    assert_eq!(wire["waivers"][0]["kind"], json!("native"));
    assert_eq!(decode::<AgentTask>(wire), set);

    let profile = AgentProfile::new("support");
    let wire = encode(&profile);
    for key in ["reversibility", "waivers"] {
        assert!(wire.get(key).is_none(), "the profile writes {key}: {wire}");
    }
    let set = AgentProfile {
        reversibility: Some(RevMode::Enforce),
        waivers: vec![sample_waiver()],
        ..profile
    };
    let wire = encode(&set);
    assert_eq!(wire["reversibility"], json!("enforce"));
    assert_eq!(decode::<AgentProfile>(wire), set);

    let state = AgentState::default();
    let wire = encode(&state);
    for key in ["followup_unit", "demoted", "violations", "reversibility"] {
        assert!(wire.get(key).is_none(), "the state writes {key}: {wire}");
    }
    let mut set = AgentState {
        followup_unit: Some(UnitSeed {
            seq: 3,
            phase: SeedPhase::Committed,
        }),
        demoted: BTreeMap::from([(
            "native:swarm_post".to_owned(),
            Demotion {
                violations: 1,
                cleared: 0,
            },
        )]),
        violations: 1,
        reversibility: Some(Box::new(sample_counters())),
        ..AgentState::default()
    };
    let wire = encode(&set);
    assert_eq!(
        wire["followup_unit"],
        json!({"seq": 3, "phase": "committed"})
    );
    assert_eq!(
        wire["demoted"],
        json!({"native:swarm_post": {"violations": 1}})
    );
    assert_eq!(wire["violations"], json!(1));
    assert_eq!(
        wire["reversibility"],
        json!({"units": 2, "shadow_starts": 1})
    );
    assert_eq!(decode::<AgentState>(wire), set);
    // An empty set of counters is still written, as an empty object.
    set.reversibility = Some(Box::default());
    assert_eq!(encode(&set)["reversibility"], json!({}));

    let report: AgentReport = decode(json!({
        "stop": "completed",
        "text": "done",
        "steps_used": 1,
        "tool_calls": 0,
        "usage": {"input_tokens": 1, "output_tokens": 2},
        "messages": [],
    }));
    assert!(encode(&report).get("reversibility").is_none());
    let set = AgentReport {
        reversibility: Some(Box::new(sample_counters())),
        ..report
    };
    let wire = encode(&set);
    assert_eq!(
        wire["reversibility"],
        json!({"units": 2, "shadow_starts": 1})
    );
    assert_eq!(decode::<AgentReport>(wire), set);
}

#[test]
fn a_model_turn_request_omits_an_unset_turn_input() {
    let old = json!({
        "run_id": "r1",
        "steps_used": 0,
        "max_steps": 4,
        "usage": {"input_tokens": 0, "output_tokens": 0},
        "messages": [],
    });
    let request: ModelTurnRequest = decode(old);
    assert_eq!(request.rev, None);
    assert!(encode(&request).get("rev").is_none());
    let set = ModelTurnRequest {
        rev: Some(RevTurn {
            mode: RevMode::Shadow,
            vocab: 1,
            attended: true,
            waivers: Box::new([sample_waiver()]),
            speculative: false,
            compensation: false,
        }),
        ..request
    };
    let wire = encode(&set);
    assert_eq!(wire["rev"]["mode"], json!("shadow"));
    assert_eq!(wire["rev"]["waivers"][0]["tool"], json!("swarm_post"));
    assert_eq!(decode::<ModelTurnRequest>(wire), set);
}

#[test]
fn unknown_carrier_values_decode_to_their_catch_all() {
    let task: AgentTask = decode(json!({
        "input": "hi",
        "max_steps": 2,
        "approval_timeout_secs": 5,
        "reversibility": "future_mode",
        "waivers": [{"kind": "future_kind", "window": 1}],
    }));
    assert_eq!(task.reversibility, Some(RevMode::Unknown));
    assert_eq!(&*task.waivers, [Waiver::Unknown]);

    let profile: AgentProfile = decode(json!({
        "kind": "support",
        "reversibility": "future_mode",
        "waivers": [{"kind": "future_kind"}],
    }));
    assert_eq!(profile.reversibility, Some(RevMode::Unknown));
    assert_eq!(profile.waivers, [Waiver::Unknown]);

    let state: AgentState = decode(json!({
        "followup_unit": {"seq": 1, "phase": "future_phase"},
        "demoted": {"native:t": {"violations": 2, "future_field": 1}},
    }));
    let seed = state.followup_unit.expect("the seed decodes");
    assert_eq!(seed.phase, SeedPhase::Unknown);
    assert_eq!(
        state.demoted["native:t"],
        Demotion {
            violations: 2,
            cleared: 0
        }
    );

    // `null` is not an empty list. One encoding of none keeps the bytes.
    let null = json!({
        "input": "hi",
        "max_steps": 2,
        "approval_timeout_secs": 5,
        "waivers": null,
    });
    assert!(serde_json::from_value::<AgentTask>(null).is_err());
    // A typo inside a known waiver fails the whole task.
    let typo = json!({
        "input": "hi",
        "max_steps": 2,
        "approval_timeout_secs": 5,
        "waivers": [{
            "kind": "native",
            "tool": "t",
            "scope": "write",
            "class": "irreversible",
            "sources": ["run"],
            "expires_at": null,
            "expire_at": null,
        }],
    });
    assert!(serde_json::from_value::<AgentTask>(typo).is_err());
}

#[test]
fn the_carriers_and_their_values_hold_eq() {
    fn eq<T: Eq>() {}
    eq::<Waiver>();
    eq::<WaiverSource>();
    eq::<RevTurn>();
    eq::<RevCounters>();
    eq::<UnitSeed>();
    eq::<SeedPhase>();
    eq::<Demotion>();
    eq::<AgentProfile>();
}
