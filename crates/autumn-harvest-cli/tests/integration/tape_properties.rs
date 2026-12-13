//! Property tests for the shed, breaker and debounce tapes (issue #2862).
//!
//! Each property encodes one oracle of the Snag report in issue #2862.
//! Each generator mixes near offsets with far ones, up to `Duration::MAX`.

use std::time::Duration;

use autumn_harvest::debounce::{DEBOUNCE_KEY_MAX_BYTES, DebouncePolicy};
use autumn_harvest::load_shed::LoadShedPolicy;
use autumn_harvest::policy::CircuitBreakerPolicy;
use autumn_harvest_cli::breaker_tape::{self, Outage, Verdict};
use autumn_harvest_cli::debounce_tape::{self, Trigger};
use autumn_harvest_cli::shed_tape::{self, EpisodeEnd, Sample};
use autumn_harvest_cli::tape_clock::TAPE_HORIZON;
use proptest::prelude::*;
use serde_json::json;

/// An offset that is near most of the time and far now and then.
fn offset() -> impl Strategy<Value = Duration> {
    prop_oneof![
        8 => (0_u64..300).prop_map(Duration::from_secs),
        1 => Just(Duration::MAX),
        1 => (0_u64..3).prop_map(|n| TAPE_HORIZON.saturating_sub(Duration::from_secs(n))),
        1 => (1_u64..3).prop_map(|n| TAPE_HORIZON.saturating_add(Duration::from_secs(n))),
    ]
}

/// A near offset, so that sums of policy durations stay below the horizon.
fn near() -> impl Strategy<Value = Duration> {
    (0_u64..300).prop_map(Duration::from_secs)
}

fn secs(range: std::ops::Range<u64>) -> impl Strategy<Value = Duration> {
    range.prop_map(Duration::from_secs)
}

fn shed_policy() -> impl Strategy<Value = LoadShedPolicy> {
    (2_u64..100)
        .prop_flat_map(|trip| (Just(trip), 1..trip))
        .prop_map(|(trip, clear)| {
            LoadShedPolicy::new(
                Duration::from_secs(trip),
                Duration::from_secs(clear),
                Duration::from_secs(5),
            )
            .expect("0 < clear < trip")
        })
}

fn samples(at: impl Strategy<Value = Duration>) -> impl Strategy<Value = Vec<Sample>> {
    prop::collection::vec(
        (at, secs(0..150)).prop_map(|(at, age)| Sample::new(at, age)),
        0..40,
    )
}

proptest! {
    #[test]
    fn shed_starts_are_shed_only_inside_an_episode(
        policy in shed_policy(),
        interval in secs(1..10),
        samples in samples(offset()),
        starts in prop::collection::vec(offset(), 0..40),
    ) {
        let report = shed_tape::replay(policy, interval, &samples, &starts);
        prop_assert_eq!(report.shed() + report.admitted(), starts.len());
        for step in &report.starts {
            prop_assert!(step.at <= TAPE_HORIZON);
            prop_assert!(!(step.shed && step.leaked));
            if step.shed {
                let inside = report.episodes.iter().any(|e| {
                    e.tripped_at <= step.at && e.ended_at.is_none_or(|end| step.at <= end)
                });
                prop_assert!(inside, "shed start {:?} is outside every episode", step.at);
            }
        }
        for pair in report.episodes.windows(2) {
            let end = pair[0].ended_at;
            prop_assert!(end.is_some_and(|end| end <= pair[1].tripped_at));
        }
        for (i, episode) in report.episodes.iter().enumerate() {
            prop_assert!(episode.tripped_at <= TAPE_HORIZON);
            prop_assert!(episode.ended_at.is_none_or(|end| episode.tripped_at <= end));
            prop_assert_eq!(episode.ended_at.is_none(), episode.end == EpisodeEnd::Open);
            prop_assert!(episode.end != EpisodeEnd::Open || i + 1 == report.episodes.len());
        }
    }

    #[test]
    fn shed_input_order_does_not_matter_when_offsets_differ(
        policy in shed_policy(),
        interval in secs(1..10),
        samples in samples(offset()),
        starts in prop::collection::vec(offset(), 0..40),
    ) {
        // Far samples saturate to one offset. Their raw order still decides.
        let mut samples = samples;
        samples.sort_by_key(|sample| sample.at);
        samples.dedup_by_key(|sample| sample.at);
        let forward = shed_tape::replay(policy, interval, &samples, &starts);
        samples.reverse();
        let mut reversed_starts = starts;
        reversed_starts.reverse();
        let backward = shed_tape::replay(policy, interval, &samples, &reversed_starts);
        prop_assert_eq!(forward, backward);
    }

    #[test]
    fn shed_samples_at_one_offset_keep_their_tape_order(
        policy in shed_policy(),
        samples in samples(secs(0..4)),
        starts in prop::collection::vec(secs(0..6), 0..10),
    ) {
        let mut sorted = samples.clone();
        sorted.sort_by_key(|sample| sample.at);
        let interval = Duration::from_secs(1);
        prop_assert_eq!(
            shed_tape::replay(policy, interval, &samples, &starts),
            shed_tape::replay(policy, interval, &sorted, &starts)
        );
    }

    #[test]
    fn breaker_scores_conserve_the_calls(
        threshold in 1_u32..5,
        window in secs(1..30),
        cooldown in secs(1..30),
        calls in prop::collection::vec(offset(), 0..60),
        bounds in prop::collection::vec((offset(), offset()), 0..4),
    ) {
        let outages: Vec<Outage> = bounds
            .iter()
            .map(|&(a, b)| Outage::new(a.min(b), a.max(b)))
            .collect();
        let policy = CircuitBreakerPolicy::new(threshold, window, cooldown);
        let report = breaker_tape::replay(policy, &calls, &outages);
        prop_assert_eq!(report.steps.len(), calls.len());
        for step in &report.steps {
            prop_assert!(step.at <= TAPE_HORIZON);
            let healthy = !report.outages.iter().any(|score| score.outage.contains(step.at));
            let flag = match step.verdict {
                Verdict::Dispatched { healthy, .. } | Verdict::ShortCircuited { healthy } => healthy,
            };
            prop_assert_eq!(flag, healthy);
        }
        for score in &report.outages {
            prop_assert!(score.outage.start <= TAPE_HORIZON);
            let inside = report
                .steps
                .iter()
                .filter(|step| score.outage.contains(step.at))
                .count();
            prop_assert_eq!(score.wasted + score.shielded, inside);
            let length = score.outage.end.saturating_sub(score.outage.start);
            prop_assert!(score.detection_lag.is_none_or(|lag| lag <= length));
        }
    }

    #[test]
    fn breaker_call_order_does_not_matter(
        calls in prop::collection::vec(offset(), 0..60),
        start in offset(),
        end in offset(),
    ) {
        let policy = CircuitBreakerPolicy::new(2, Duration::from_secs(20), Duration::from_secs(5));
        let outages = [Outage::new(start.min(end), start.max(end))];
        let forward = breaker_tape::replay(policy, &calls, &outages);
        let mut reversed = calls;
        reversed.reverse();
        prop_assert_eq!(forward, breaker_tape::replay(policy, &reversed, &outages));
    }

    #[test]
    fn debounce_runs_account_for_every_trigger(
        window in secs(0..60),
        max_wait in prop::option::of(secs(0..120)),
        lag in secs(0..10),
        tape in prop::collection::vec((near(), key()), 0..60),
    ) {
        let tape: Vec<Trigger> = tape.into_iter().map(|(at, input)| Trigger::new(at, input)).collect();
        let policy = DebouncePolicy { key_expr: "input.k", window, max_wait };
        let report = debounce_tape::replay_with_lag(&policy, lag, &tape);
        let joined: usize = report.runs.iter().map(|run| run.triggers).sum();
        prop_assert_eq!(joined + report.rejected, tape.len());
        let too_long = tape
            .iter()
            .filter(|t| t.input["k"].as_str().is_some_and(|k| k.len() > DEBOUNCE_KEY_MAX_BYTES))
            .count();
        prop_assert_eq!(report.rejected, too_long);
        prop_assert_eq!(report.collapsed(), joined - report.runs.len());
        for run in &report.runs {
            prop_assert!(run.first_seen <= run.last_seen);
            prop_assert!(run.last_seen <= run.fires_at);
            prop_assert!(run.key.as_ref().is_none_or(|k| k.len() <= DEBOUNCE_KEY_MAX_BYTES));
            if run.key.is_none() {
                prop_assert_eq!(run.fires_at, run.last_seen);
                continue;
            }
            prop_assert!(run.fires_at <= run.last_seen + window + lag);
            prop_assert!(run.delay() <= report.max_wait + lag);
            prop_assert_eq!(run.capped, run.fires_at.saturating_sub(lag) < run.last_seen + window);
        }
        let mut keyed: Vec<_> = report.runs.iter().filter(|run| run.key.is_some()).collect();
        keyed.sort_by_key(|run| (run.key.clone(), run.first_seen));
        for pair in keyed.windows(2) {
            if pair[0].key == pair[1].key {
                prop_assert!(pair[0].fires_at <= pair[1].first_seen);
            }
        }
        let exact = debounce_tape::replay(&policy, &tape);
        prop_assert_eq!(&debounce_tape::replay_with_lag(&policy, Duration::ZERO, &tape), &exact);
    }

    #[test]
    fn debounce_far_offsets_never_precede_their_trigger(
        window in secs(0..60),
        lag in secs(0..10),
        tape in prop::collection::vec((offset(), key()), 0..30),
    ) {
        let tape: Vec<Trigger> = tape.into_iter().map(|(at, input)| Trigger::new(at, input)).collect();
        let policy = DebouncePolicy { key_expr: "input.k", window, max_wait: None };
        let report = debounce_tape::replay_with_lag(&policy, lag, &tape);
        for run in &report.runs {
            prop_assert!(run.first_seen <= run.last_seen);
            prop_assert!(run.last_seen <= run.fires_at);
            prop_assert!(run.fires_at <= TAPE_HORIZON);
            // A run at the horizon saturates its deadline and its trailing edge alike.
            prop_assert!(run.last_seen < TAPE_HORIZON || !run.capped);
        }
    }
}

/// A workflow input whose key is short, missing or too long.
fn key() -> impl Strategy<Value = serde_json::Value> {
    prop_oneof![
        6 => prop::sample::select(vec!["a", "b", "c"]).prop_map(|k| json!({ "k": k })),
        1 => Just(json!({ "k": null })),
        1 => Just(json!({ "k": "x".repeat(DEBOUNCE_KEY_MAX_BYTES + 1) })),
    ]
}
