//! Deterministic instruction/allocation profiling harness for the side-effect
//! replay match (`HistoryMatcher::match_side_effect_event`, and
//! `match_side_effect` for the named path).
//!
//! Every deterministic `WorkflowContext` primitive (`system_now`, `new_uuid`,
//! `random_*`, `side_effect`) matches through this method on each replay.
//!
//! # Workload
//!
//! A history of `N` recorded side effects replays in command order. The kinds
//! rotate through `now`, `uuid`, `random` and a named `side_effect`.
//! `SIDE_EFFECT_PROFILE_N` (default 1000) sets the count.
//! `SIDE_EFFECT_PROFILE_REPS` (default 1) repeats the replay.
//!
//! # Running
//!
//! ```text
//! BIN=$(cargo bench -p autumn-harvest --no-default-features --features testing \
//!   --bench side_effect_match_profile --no-run --message-format=json 2>/dev/null \
//!   | jq -r 'select(.reason=="compiler-artifact" and .target.name=="side_effect_match_profile") | .executable')
//! valgrind --tool=callgrind --callgrind-out-file=cg.out "$BIN"
//! valgrind --tool=dhat --dhat-out-file=dhat.out "$BIN"
//! ```

use autumn_harvest::event::{SideEffectKind, WorkflowEvent};
use autumn_harvest::replay::{HistoryMatch, HistoryMatcher};
use serde_json::json;

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key).map_or(default, |value| {
        value
            .parse()
            .unwrap_or_else(|_| panic!("{key} must be an unsigned integer, got {value:?}"))
    })
}

fn kind_at(i: usize) -> (SideEffectKind, Option<String>) {
    match i % 4 {
        0 => (SideEffectKind::Now, None),
        1 => (SideEffectKind::Uuid, None),
        2 => (SideEffectKind::Random, None),
        _ => (SideEffectKind::Custom, Some(format!("effect-{i}"))),
    }
}

fn history(n: usize) -> Vec<WorkflowEvent> {
    (0..n)
        .map(|i| {
            let (kind, name) = kind_at(i);
            WorkflowEvent::SideEffectRecorded {
                kind,
                name,
                value: json!(i),
            }
        })
        .collect()
}

fn main() {
    let n = env_usize("SIDE_EFFECT_PROFILE_N", 1000);
    let reps = env_usize("SIDE_EFFECT_PROFILE_REPS", 1);
    let mut hits = 0usize;
    for _ in 0..reps {
        let mut matcher = HistoryMatcher::new(history(n));
        for i in 0..n {
            let (kind, name) = kind_at(i);
            match matcher.match_side_effect_event(kind, name.as_deref()) {
                HistoryMatch::Matched { output } => {
                    std::hint::black_box(&output);
                    hits += 1;
                }
                other => panic!("expected Matched, got {other:?}"),
            }
        }
    }
    println!("side_effect_match_profile: n={n} reps={reps} matched={hits}");
}
