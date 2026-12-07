//! Deterministic instruction and allocation profile of the append-row encode
//! (issue #2804).
//!
//! The append path turns each borrowed event into the `jsonb` bytes of its
//! row. Two forms exist. This harness measures each form on the workload of
//! `payload_codec_profile`, which shares its history builder.
//!
//! - `value`: `PayloadCodecs::encode_event`, then the `jsonb` bind writes the
//!   `Value` as text. `encode_event` clones the event, so each payload tree
//!   is copied, built and freed. This was the append path before #2804.
//! - `text`: `PayloadCodecs::encode_event_json` writes the borrowed event
//!   straight to text, then the bind copies the text. No payload tree is
//!   copied. This is the append path after #2804.
//!
//! Wall-clock timing is not admissible evidence on this shared-vCPU machine.
//! Use the instruction count of `valgrind --tool=callgrind` and the
//! allocation count of `valgrind --tool=dhat`.
//!
//! # Running
//!
//! ```text
//! BIN=$(cargo bench -p autumn-harvest --no-default-features --features testing \
//!   --bench event_row_encode_profile --no-run --message-format=json 2>/dev/null \
//!   | jq -r 'select(.reason=="compiler-artifact" and .target.name=="event_row_encode_profile") | .executable')
//! EVENT_ROW_ENCODE=value valgrind --tool=callgrind --branch-sim=no --cache-sim=no "$BIN"
//! EVENT_ROW_ENCODE=text valgrind --tool=callgrind --branch-sim=no --cache-sim=no "$BIN"
//! ```
//!
//! `EVENT_ROW_ENCODE_REPS` (default `200`, minimum `20`) sets how many times
//! the history is encoded. `EVENT_ROW_ENCODE_REPS=0` builds the history and
//! encodes nothing, so its count is the setup cost to subtract.
//! `PAYLOAD_CODEC_PROFILE_N` sets the history size, as in
//! `payload_codec_profile`.

use autumn_harvest::PayloadCodecs;

#[path = "payload_codec_profile_support.rs"]
mod support;

use support::{build_history, env_usize};

/// The `jsonb` binary format starts with this version byte.
const JSONB_VERSION: u8 = 1;

fn main() {
    let n = env_usize("PAYLOAD_CODEC_PROFILE_N", 500);
    let reps = env_usize("EVENT_ROW_ENCODE_REPS", 200);
    assert!(
        reps == 0 || reps >= 20,
        "EVENT_ROW_ENCODE_REPS must be 0 or at least 20, got {reps}"
    );
    let mode = std::env::var("EVENT_ROW_ENCODE").unwrap_or_else(|_| "text".to_string());
    assert!(
        mode == "value" || mode == "text",
        "EVENT_ROW_ENCODE must be `value` or `text`, got {mode:?}"
    );

    let history = build_history(n);
    let codecs = PayloadCodecs::default();

    // Both forms must bind the same JSON. Check once, unmeasured.
    for event in &history {
        let value = codecs.encode_event(event).expect("value encode");
        let text = codecs.encode_event_json(event).expect("text encode");
        let parsed: serde_json::Value = serde_json::from_slice(&text).expect("text is JSON");
        assert_eq!(parsed, value, "fixture bug: the two forms differ");
    }

    // The bind buffer. Diesel reuses one per statement, so this reuses one.
    let mut bind: Vec<u8> = Vec::new();
    let mut total_bytes: u64 = 0;
    for _ in 0..reps {
        for event in std::hint::black_box(&history) {
            bind.clear();
            bind.push(JSONB_VERSION);
            if mode == "value" {
                let value = codecs.encode_event(event).expect("encode");
                serde_json::to_writer(&mut bind, &value).expect("write");
            } else {
                let text = codecs.encode_event_json(event).expect("encode");
                bind.extend_from_slice(&text);
            }
            std::hint::black_box(&bind);
            total_bytes += bind.len() as u64;
        }
    }

    println!(
        "event_row_encode_profile: mode={mode} n={n} reps={reps} history_len={} bound_bytes={total_bytes}",
        history.len(),
    );
}
