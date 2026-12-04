## The telemetry module splits into files (issue #2883)

`crates/autumn-harvest/src/telemetry.rs` held 6,988 lines. It is now the
directory `crates/autumn-harvest/src/telemetry/`. The span attribute names,
the metric names, the label keys, the label values, the trace context, the
`MetricsRecorder` trait, the emit helpers, the user metrics and the
`TelemetryConfig` bundle each have their own file. The metric names fill
three files: `names_core.rs`, `names_lifecycle.rs` and `names_control.rs`.
The trailing test module moves verbatim to `telemetry/tests.rs`. Each file
starts with a short `//!` summary.

`recorder.rs` stays about 1,850 lines. A trait cannot span files, and each
default method of `MetricsRecorder` documents its metric.

The split is structural only. Code moves verbatim, and no behavior, name or
signature changes. Every `autumn_harvest::telemetry::*` path stays the same.
The other edits are visibility, imports and doc links:

- A `pub(crate)` function is `pub` in its private file, and `mod.rs`
  re-exports it as `pub(crate)`. The re-export of `recorder_key` needs the
  `db` feature, as the function does.
- Each file lists its imports.
- A doc link to an item of a sibling file names its target through
  `super::`, so the link resolves without an unused import.

The guards that read the telemetry surface as text follow the code. The
dashboard pack, alert pack and both semantic-convention guards read
`docs_guard_support::telemetry_source()`. It joins each file of
`telemetry/` except `tests.rs`. The model rows of `harvest-verify` cite
`telemetry/user_metrics.rs`. ADR 0001, the architecture module table and
the telemetry, dashboard and semantic-convention pages name the directory.

No coverage floor moves. The telemetry module has no row in the coverage
baseline.
