## Performance — append rows bind encoded JSON text (issue #2804)

The append path no longer clones each event to build a `Value`. The new
public `PayloadCodecs::encode_event_json` writes a borrowed event straight to
JSON text when the identity codec is active and no node is shaped like a codec
envelope. Otherwise it writes the text of `encode_event`. The stored `jsonb`
value does not change. `append_events_with_codecs`, the decision boundary and
the un-offloaded child batch path bind the text through a crate-private
`EventInsertRow`. No public signature changes, and no migration or event
variant is added.

The new `event_row_encode_profile` harness measures the row encode on a
2,270-event history: 61.0% fewer instructions and 92.6% fewer allocation
blocks (`docs/performance-event-row-encode-text.md`). Unit tests check the
text against `encode_event` for every variant, edge case and codec kind. A
Postgres test reads the raw rows back and compares them with `encode_event`.
