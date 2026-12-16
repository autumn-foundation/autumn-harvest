# Append rows bind encoded JSON text, not a cloned `Value`

Issue #2804 profiled the codec round trip after issue #2499. It found that
the clone in the borrowed `PayloadCodecs::encode_event` was the remaining
cost. `store.rs` calls the borrowed form on each append, and the callers
keep their events after the append. So an owned call was not an option
without a change to each caller.

This note records a different fix. The append path does not need a `Value`
at all. It needs the `jsonb` bytes of each row.

Every number below is a deterministic instruction count
(`valgrind --tool=callgrind`) or allocation count (`valgrind --tool=dhat`).
Wall-clock timing is not admissible evidence on this shared-vCPU machine.

## The cost

Before this change, each appended event went through these steps:

1. `encode_event(&event)` cloned the event. That copied each payload tree.
2. `encode_event_owned` wrote the small event to a `Value` and moved each
   payload into it.
3. The `jsonb` bind wrote that `Value` as text.
4. The row dropped the `Value`, which freed each tree node.

Steps 1 and 4 exist only because the result was a `Value`.

## The change

- **`PayloadCodecs::encode_event_json(&WorkflowEvent) -> Vec<u8>`** is new
  and public. It gives the text of `encode_event`, from a borrowed event.
- Its fast path writes the event straight to text with `serde_json`. It
  runs only when the encode cannot change the event. The active codec must
  be the identity codec, and no node may be shaped like an envelope.
- The text proves the second condition. Each envelope shape needs an object
  key equal to `CODEC_ENVELOPE_KEY`. Serde writes that key verbatim, because
  it holds no character that JSON escapes. So text without the quoted key
  holds no envelope shape at any depth. A `memchr::memmem` scan checks this.
  `the_envelope_key_serializes_verbatim` pins the verbatim claim.
- A string value equal to the key is a false alarm. It sends the event to
  the slow path, which writes the text of `encode_event`. A real codec and
  an envelope-shaped payload take the slow path too, so they behave as
  before.
- **`models::EventInsertRow`** is a crate-private copy of
  `NewHarvestEvent`. Its `event_data` is an `EventJson`, which holds text
  or a `Value` and binds either one as `jsonb`.
- **`append_events_with_codecs`**, `append_decision_boundary` and the
  un-offloaded batch path of `append_new_execution_started_events_batch`
  bind text. The offload and patch paths edit a `Value`, so they keep it and
  move it into the row. They do no extra work.
- **`events_to_insert_rows_from_with_codecs`** and `NewHarvestEvent` do not
  change. No public signature changes.

The stored value does not change. Postgres parses the text into `jsonb`,
so key order and spacing in the text do not matter. Each test below
compares the parsed value with `encode_event`:

- `assert_encodes_like_a_rebuild` now also checks the text. It runs for
  every payload-bearing variant, each edge case, and three registries:
  identity, a default XOR codec and a keyed codec. With the `fuzzing`
  feature it also runs on the arbitrary sweep over every variant.
- `the_text_append_stores_what_encode_event_gives` appends a plain event, a
  nested envelope shape and the key in a string, under the identity and a
  keyed registry. It reads the raw rows back from Postgres and compares them
  with `encode_event`. Then it loads the history and compares the events.

## Measurement

`benches/event_row_encode_profile.rs` is new. It uses the 2,270-event
history of `payload_codec_profile`, which now lives in
`benches/payload_codec_profile_support.rs`. Each event goes through the
encode and into a reused bind buffer, as the `jsonb` bind does.

- `EVENT_ROW_ENCODE=value` is `encode_event` and a `Value` write. That is
  the trunk-dev append path. `encode_event` did not change, so this mode
  measures trunk-dev.
- `EVENT_ROW_ENCODE=text` is `encode_event_json` and a copy of the text.

`EVENT_ROW_ENCODE_REPS=0` measures the setup, which is subtracted. The
measured runs use `EVENT_ROW_ENCODE_REPS=20`, so 45,400 encodes.

| Metric (encode only) | `value` (trunk-dev) | `text` (this change) | Change |
|---|---|---|---|
| Instructions | 849,287,922 | 331,083,860 | **-61.0%** |
| Instructions per event | 18,707 | 7,293 | -61.0% |
| Allocation blocks | 1,542,408 | 114,622 | **-92.6%** |
| Allocation blocks per event | 34.0 | 2.5 | -92.6% |
| Bytes allocated | 181,164,721 | 32,405,182 | -82.1% |

Both modes bind 15,906,540 bytes, and the harness checks that both forms
parse to the same value for each event.

The issue #2804 workload, `payload_codec_profile` with
`PAYLOAD_CODEC_PROFILE_REPS=20`, does not call the append path. It gives
848,471,627 instructions on trunk-dev `c368ecb` and 847,550,575 on this
branch. That is -0.1%, inside the 0.1-0.2% spread that its random UUIDs
cause. So `encode_event` and `decode_event` did not regress.

## What this does and does not buy

The saving is worker CPU and allocator traffic per appended event. An
append also waits on a Postgres round trip, which this change does not
touch. So the gain shows as less CPU per decision on a busy worker, not as
a shorter append.

## What is left

- The text profile is now mostly `serde_json` string escaping (27%), which
  any text form needs. The envelope scan is 2.3% of the run.
- The 2.5 blocks per event are the growth of the text buffer. A capacity
  hint could remove most of them. That needs a size estimate, so it is not
  part of this change.
- A real codec still takes the `Value` path, with its clone. Its cost is
  mostly the codec itself.
- The offload paths still clone. The offloader edits a `Value`, so a text
  form there needs an offloader that works on text.

## Reproduce

```bash
BIN=$(cargo bench -p autumn-harvest --no-default-features --features testing \
  --bench event_row_encode_profile --no-run --message-format=json 2>/dev/null \
  | jq -r 'select(.reason=="compiler-artifact" and .target.name=="event_row_encode_profile") | .executable')
for mode in value text; do
  for reps in 0 20; do
    EVENT_ROW_ENCODE=$mode EVENT_ROW_ENCODE_REPS=$reps \
      valgrind --tool=callgrind --branch-sim=no --cache-sim=no "$BIN"
    EVENT_ROW_ENCODE=$mode EVENT_ROW_ENCODE_REPS=$reps valgrind --tool=dhat "$BIN"
  done
done
```

Artifacts are in `docs/perf-artifacts/event-row-encode-text/`. The raw
totals are in `summary.txt`. The flat profiles of the measured runs are
`before-value-callgrind-flat.txt` and `after-text-callgrind-flat.txt`.
