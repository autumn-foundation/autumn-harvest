## Phase X.Y — SQLite parity: fork, rerun and the remaining routes (issue #2019)

Part of epic #2019. The plan is `docs/design/DESIGN-2019.md`.

**Fork and rerun on SQLite (issue #2939).** `SqliteRuntime::fork` forks a
run with the Postgres request, result and refusals. A recorded fork serves
each activity from its source record, and fails a cycle that asks for an
effect that the record cannot serve. Retention keeps each run that an open
recorded fork reads. `SqliteRuntime::rerun` starts a new run from the
recorded start parameters of a finished run, and seals the source when the
new run takes its key. The new pure module `autumn_harvest::rerun_plan`
holds the rerun gates and texts of both backends. The plugin serves
`POST /workflows/{id}/fork` and `POST /workflows/{id}/rerun` with the
Postgres bodies, status codes and audit rows. The describe body of a run on
SQLite gains `start_source` and `start_source_ref`.

**Quiet live forks do not pin retention.** A `live_quiet` fork runs each
activity for real and reads no source. The retention pin of both backends
treated it as recorded, so it kept the source lineage. The pin now skips
`live` and `live_quiet`. A fork with no marker, or a marker with no
`effects` key, still fails safe as recorded. Tests:
`retention_does_not_keep_the_source_of_a_quiet_live_fork` on Postgres and
on SQLite, and a unit test on each backend that ties the skipped labels to
`ForkEffects::is_live`.

**SQLite retention moves past pinned fork sources (issue #3135).** A
bounded SQLite purge call started at the oldest expired run each time.
When open recorded forks read enough of the oldest runs to fill a call,
each call read only those runs and removed nothing. The plugin driver then
never left its purge loop. A call now returns `PurgeReport::next_cursor`,
and `PurgePolicy::resume_from` starts the next call there. The plugin
driver keeps the cursor between steps, as the Postgres tick keeps its scan
cursor, and clears it when a pass reaches its end. Tests:
`retention_moves_past_more_pinned_sources_than_one_tick_reads` on Postgres,
`retention_moves_past_more_pinned_sources_than_one_call_reads` on SQLite
and `a_retention_pass_moves_past_pinned_runs` in the plugin driver.

**Fork payload depth.** A fork refuses an input or an activity override
output that nests past `MAX_PAYLOAD_DEPTH` (100) with `InvalidOverride`,
on both backends. Before this fix, a deep value from an embedder overflowed
the stack in the schema check or the serializer, and the process aborted.
A stored value past the cap also makes each later load of the history fail.
The shared check `fork_plan::refuse_deep_payloads` walks and drops the
value without recursion. On Postgres, a fork payload nested 101 to 125
levels was stored before and is now refused. Postgres still has no depth
cap on a start input. Tests: `a_fork_refuses_a_payload_nested_past_the_depth_cap`
on Postgres and on SQLite, and four unit tests in `fork_plan::request`.

**Rerun payload depth.** A rerun refuses an input override that nests past
`MAX_PAYLOAD_DEPTH` (100) before it clones or checks the value. SQLite
returns `PayloadTooDeep`. Postgres returns `HarvestError::PayloadTooDeep`
with the workflow type, and the Postgres plugin maps it to `400`, as the
SQLite plugin does. Before this fix, a Postgres rerun stored an override
nested 101 to 125 levels, and a very deep value overflowed the stack on
both backends. The shared `payload_depth::within_cap` checks and drops the
value without recursion. Tests: `a_rerun_refuses_an_input_nested_past_the_depth_cap`
on Postgres and on SQLite, `rerun_input_override_nested_past_the_depth_cap_is_rejected`
on both plugins, and three unit tests of `within_cap`.

**Circuit and rate-limit routes on SQLite (issue #2941).** The SQLite
plugin serves the circuit list, get, force-open and force-close routes,
the rate-limit list, the permanent baseline route and the TTL'd pacing
override routes. Each answers the Postgres body, status codes and audit
row. A force holds the next claim of the activity. The claim applies a
pacing override at once, and accrues piecewise when the override ends
mid-interval. The pure pacing rules move to `autumn_harvest::rate_pacing`,
so both backends share them. An old Harvest file gains the bucket columns
on open. The queue, worker and priority routes now name #2948 in the gap
list, and `/admin/status` names #2949. Tests: `circuit_rate_parity` in the
SQLite plugin suite, and the operator pacing tests in `dispatch_rate_limit`
and `dispatch_circuit_breaker`.

**Activity routes on SQLite (issue #2941).** The SQLite plugin serves the
activity list and get routes, the external token complete, fail and
heartbeat routes, the handoff list and get routes, and the retry-now and
fail-now routes. Each answers the Postgres body, status codes and audit
row. `SqliteRuntime` gains `retry_activity_now` and `fail_activity_now`.
A drain finalizes a result only while its claim is current, so a forced
task gets no second terminal event. The plugin driver runs one body at a
time, so a fail-now waits for a body in flight. A drive hands a `RUNNING`
row with no body back to the claim, so a fail-now finds one in practice
only in a paused run. Tests:
`activity_ops_parity` in the SQLite plugin suite and `activity_ops` in the
SQLite suite.

**Handler routes and update-with-start on SQLite (issue #2941).** The
SQLite plugin serves the by-id query `GET` and `POST`, the by-id cancel,
`GET /workflows/{id}/queries`, `GET /workflows/types/{workflow_name}/handlers`,
`GET /workflows/{id}/update/{update_id}/result` and
`POST /workflows/{workflow_name}/update-with-start`. Each answers the
Postgres body and status codes. The by-id cancel needs harvest admin, and
a failed resolution writes the Postgres audit row. The result route
searches the retry chain deepest first, as on Postgres.
`SqliteRuntime::update_with_start` starts a run or attaches to the live
one and admits one update. A fresh start and its update commit together,
so a refused update starts no run. A keyed retry answers its first
admission. A fresh start of a throttled or batched workflow is refused, as
a debounced one is. The update result answer and the handler list move to
pure functions that both plugins call. `SqliteRuntime::query_names` lists
the query handlers of a run. Tests: `handler_parity` in the SQLite plugin
suite and `update_with_start` in the SQLite suite.

**An empty update-with-start key dedups on SQLite.** The route derives the
update id from every key it gets, the empty key too. The SQLite runtime
skipped the replay lookup for an empty key. So a retry admitted the same
update id again, and a `reject_duplicate` retry answered `409`. Each
provided key now finds its first admission, as on Postgres. Tests:
`an_empty_idempotency_key_replays_the_first_admission` in the SQLite suite,
`an_empty_key_update_with_start_retry_answers_the_first_admission` in the
SQLite plugin suite and its Postgres twin
`uws_empty_idempotency_key_replays_the_first_admission`.

**A dropped update-with-start rolls back on SQLite.** A fresh start holds a
savepoint while the update handler runs. A caller that dropped the call at
that await left the savepoint open, and each later transaction failed. A
scope now holds the savepoint. If the scope drops while it is open, it
rolls the start back and closes the savepoint. A failed release keeps the
scope open, so its drop closes the savepoint too. Tests:
`a_cancelled_fresh_start_rolls_back_and_frees_the_connection` in the SQLite
suite and `a_failed_end_still_closes_the_savepoint` in its unit tests.

**Tenant routes read their path by name.** With `sqlite_per_tenant`, each
route also serves under `/tenants/{tenant}`, so axum hands a handler two
path parameters. The activity get, external token, handoff get, calendar
get, replace and delete, and schedule backfill, preview and history routes
read one bare `Path` value. So each answered `500` on a tenant before its
handler ran. Each now reads a named struct that ignores the tenant segment.
The Postgres routes have no tenant segment. Tests:
`the_activity_routes_read_their_path_on_a_tenant`,
`the_calendar_routes_read_their_path_on_a_tenant` and
`the_schedule_routes_read_their_path_on_a_tenant` in `sqlite_plugin_fleet`.

**Admission gates on SQLite (issue #2941).** The SQLite runtime stores
operator admission gates in `harvest_admission_gates` of the Harvest
file. `SqliteRuntime` gains `create_admission_gate`,
`lift_admission_gate` and `admission_gates`, with the Postgres cap and
reason check. Each start producer reads the active gates in its start
transaction and matches them with the Postgres `check_admission`: the
start paths, signal-with-start, update-with-start, batch start, rerun,
fork, the schedule tick and drain, the manual trigger, the backfill, the
DAG trigger and the debounce, batch and throttle admissions. A blocked
start returns `SqliteError::AdmissionBlocked` and writes no run. An
attach to a live run passes, except on the with-start routes, as on
Postgres. A throttle fire under a gate holds its row 5 s and drops
nothing. The outbox relay is exempt. The SQLite plugin serves
`GET`, `POST /admin/gates` and `DELETE /admin/gates/{id}` with the
Postgres bodies and audit rows, and answers a blocked start with the
Postgres `503` body. Tests: `gate_parity` in the SQLite plugin suite and
`admission::gates` in the SQLite suite.

**A pacing change wakes a gated retry on SQLite.** A SQLite claim moves a
task with no rate limit token to its next token time. A pacing change woke
only first attempts, so a gated retry kept that time after a raised rate. A
claim and the breaker admission now mark such a row `rate_deferred`, and a
pacing change wakes each marked row. A claim and each other move of
`run_at` clear the mark, so a retry in its backoff keeps its time, as on
Postgres. An old file gets the column on open. Tests:
`an_override_wakes_a_retry_the_rate_limit_holds`,
`a_new_baseline_wakes_a_retry_the_rate_limit_holds` and
`a_pacing_change_leaves_a_retry_in_its_backoff` in `circuit_rate_parity`,
with the Postgres twins in `pacing_override_integration`.

**Each SQLite entry point refuses a very deep payload without recursion.**
A `serde_json::Value` drops, clones, checks and serializes by recursion, so
an embedder value of 100,000 levels aborted the process. Each public
`SqliteRuntime` entry point now checks the depth cap first and drops a
refused value without recursion: the start paths with their memo and search
attributes, the signal paths, signal-with-start and update-with-start,
also on an attach or a keyed retry, update, query args, the DAG conf, an
external completion, a batch start item, a batch job filter and a schedule
override input. An activity or local activity result past the cap becomes
the `PayloadTooDeep` failure as soon as the body returns, as on Postgres.
The depth error now comes before the other refusals of a call. The shared
helpers are `capped`, `capped_pair` and `capped_start` in
`runtime/checks.rs`. On Postgres, `complete_externally` refused such an
output and then dropped it by recursion. It now drops the output without
recursion too. Tests: `ingress_depth` in the SQLite suite, and
`a_very_deep_external_completion_drops_without_recursion` in
`payload_depth_tests`.

**DAG overrides, triage tags and legal holds on SQLite (issue #2941).**
`SqliteRuntime` gains `set_dag_override`, `clear_dag_override` and
`set_dag_paused`. A DAG override merges with the shared
`ScheduleOverridePatch` rule, so an explicit `null` returns one field to
its code value. A trigger and a restart keep it. The SQLite plugin serves
`PATCH /dags/{dag_name}` with the Postgres body, answers and audit rows,
and a DAG schedule lists with `kind: "dag"`. `harvest_executions` gains
the Postgres triage and legal hold columns, and `migrate()` adds them to
an older file. `annotate_workflow`, `set_legal_hold` and
`release_legal_hold` follow the Postgres rules and append no event. The
plugin serves `PATCH /workflows/{id}/triage`,
`POST /workflows/{id}/legal-hold` and its release. Describe shows the tags
and the hold, and the list filters on `owner`, `severity` and
`legal_hold`. Retention keeps a run under an active hold. The triage patch
and the DAG override patch move to backend-neutral core modules, so both
backends share one rule. Tests: `dag_parity` and `triage_parity` in the
SQLite plugin suite, and `legal_hold` in the SQLite suite.

**Admin read models and replay diagnosis on SQLite (issue #2941).** The
SQLite plugin serves `GET /openapi.json`, `GET /admin/config`,
`GET /admin/overrides`, `GET /admin/preflight`, `GET /admin/usage`,
`GET /admin/version-gates/usage`, `GET /admin/version-gates/retirement-check`,
`GET /admin/workflow-types/reachability` and
`POST /workflows/{id}/replay-diagnosis`. Each body comes from the pure step
of its Postgres route, fed by new `SqliteReader` reads. The config view is
captured from the builder at startup, and `HarvestBuilder` gains the
resolved usage limits and the payload caps view, so both backends report
the same values. The diagnosis replays the stored history on the core
`WorkflowReplayer` with the history policy and app state of the drive, and
writes nothing. The SQLite worker now records an `ActivityStarted` for each
attempt that it runs, as Postgres does. So the usage report counts each
activity attempt, and a DAG retry sees which bodies ran. One gap remains:
the preflight report runs a subset of the Postgres checks. Tests:
`admin_read_parity` and `version_read_parity` in the SQLite plugin suite.

**Payload codec envelopes on SQLite (issue #2945).** `SqliteRuntime`
encodes the payload fields of each event on append and decodes them on
replay, with the `PayloadCodecs` that `set_payload_codecs` installs. The
default identity codec wraps a payload that has the shape of an envelope,
as on Postgres. A runtime without the codec of an envelope refuses the
history and names the codec. `SqliteReader` decodes its replay loads and
keeps each envelope in its operator reads, and `stored_replay_input` gives
the stored form. A fork with a new input encodes that input. The SQLite
plugin now accepts `decode_payloads_on_read()`. Describe, the history page,
the full history export and the replay diagnosis decode under the Postgres
gate and write a `payload.decode_read` audit row. The run columns still
hold plain values. Tests: `payload_codec` in the SQLite suite and
`payload_codec_parity` in the SQLite plugin suite.

**Payload store and the fan-out result writer on SQLite (issue #2945).**
`SqliteRuntime::set_payload_offloader` installs the `PayloadStore` of the
app, and the SQLite plugin passes the store of the builder. A fan-out with
`with_result_writer(true)` stores each result in the store under the
payload codecs, and history records a reference with one
`harvest_payload_refs` row, as on Postgres. A purge removes the reference
rows and deletes each blob that no run still names. A fork and a reset
share the blobs that their copied history names. The orphan sweep runs on
the shared core body, and the plugin accepts
`RetentionConfig::payload_orphan_grace_secs`. One gap remains: SQLite does
not move an over-threshold payload out of line, so the offload threshold
has no effect. Tests: `payload_store` and `payload_orphans` in the SQLite
suite, and the driver tests of the SQLite plugin.

**History caps count encoded bytes on SQLite.** Under a payload codec, the
SQLite byte cap counted the plain JSON of an update, an external result
and an ingested signal, while the file stored the encoded text. An
expanding codec could then commit a history past the cap, and a
compressing codec could refuse a history that fit. Each cap check now sums
the stored rows with SQL inside the transaction of the write, after its
appends. The new `store::stored_tail` reads only the rows after the stored
history, through the primary key. The history cache, the caps, the quota
and the usage report share one stored-size expression. A decision still
counts its ingested rows and not its own command events, as the Postgres
worker does. Identity-codec runs measure the same bytes as before. Tests:
`history_cap_codec` in the SQLite suite (an expanding and a compressing
codec for an update, an update-with-start, an external result and a
signal), `stored_tail_sums_only_the_encoded_rows_in_its_range` and
`the_cache_and_the_stored_mark_read_one_byte_measure`.

**A shared SQLite payload store keeps the blobs of every file.** With
`sqlite_per_tenant`, the control file and each tenant file share one
payload store. The orphan sweep and the purge release checked only their
own file, so one tenant could delete the live results of another. A
delete now checks the control file and the Harvest file of each tenant
database on disk, open or closed, as Postgres checks each shard. A file
that cannot be read deletes nothing. A fleet with ownership cannot read
the files of other hosts, so it deletes no blob and logs it once. A
fleet with `restore_missing` replication does the same, because a tenant
can exist only in its replica until its next open. The new
`PayloadRefScope` of a runtime names the sharing files, and the control
file runs the orphan sweep for the whole fleet. A recorded fork now also
takes its own reference to each stored result that its record serves, in
the transaction of the outcome. A served blob that no run references
fails the activity with `ForkEffectUnavailable`, as on Postgres. The
failure event now lives in `fork_plan`, so both backends build it. Tests:
`payload_orphans` and `payload_store` in the SQLite suite, and
`sqlite::payload_scope::tests` in the plugin.

**Sanctioned guard and PII erasure on SQLite (issue #2945).** The SQLite
append-only guard now keeps the Postgres rules. Only `event_json` changes,
and only while a sanctioned writer holds a row in
`harvest_event_rewrite_sanction`. The `type` key and every other column
stay fixed, and an update that changes nothing passes. Each open deletes a
sanction row that a crash left. `SqliteRuntime::erase_workflow_payloads`
erases a terminal run and its terminal children with the Postgres gate,
texts and `EraseOutcome`. A legal hold refuses the target and skips a held
child. The shared `EraseGate` in the core holds the gate decision. The
SQLite plugin serves `POST /workflows/{id}/erase-payloads`. Tests:
`append_only_guard` and `erasure` in the SQLite suite, and `erase_parity`
in the SQLite plugin suite.

**Codec key rotation on SQLite (issue #2945).**
`SqliteRuntime::sweep_codec_reencryption_once` runs the lazy re-encryption
sweep with the Postgres rules. It moves each stored envelope under another
key onto the active key, under the `codec_rotation` sanction of the guard.
A compare-and-swap makes it lose to an erasure. The new
`harvest_codec_rotation_cursor` table holds the progress of a pass, and a
census confirms its completion. The sweep also converts the entity
snapshot column. `codec_rotation_progress` reports the rows under each key
id. The SQLite plugin driver runs one batch per tick with
`WorkerConfig::codec_rotation_batch_size`, and the plugin serves
`GET /admin/codec/rotation` with the Postgres body. Both routes build that
body with one shared function. Key activation and retirement with the key
state table stay a gap. Tests: `codec_rotation` in the SQLite suite,
`codec_rotation_parity` in the SQLite plugin suite, and the two driver
sweep tests.

**Workflow SLA on SQLite (issue #2946).** The SQLite runtime honors
`#[workflow(sla)]`, which it used to accept and drop. A start stores the
budget, clamped to the execution timeout, and its deadline. A successor, a
child, a retry and a reset re-anchor the deadline, and a pause moves it, as
on Postgres. Each drive pass ends with a breach scan that flags a late run
once and records `harvest.workflow.sla_breached`. The scan ends no run and
appends no event. `next_wake_at` wakes a closed tenant for it. An old
Harvest file gains the SLA columns and the index of the scan on open.
Tests: `sla_breach` in the SQLite suite, and
`an_unbreached_sla_is_a_deadline` in `next_wake_at`.

**SQLite erasure of external inputs and heartbeat checkpoints.** A SQLite
erasure now tombstones the input of each external activity handoff of the
run, in every state, in the erase transaction. `list_external_handoffs` and
`GET /admin/external-handoffs` then serve the tombstone. The erasure also
tombstones the last heartbeat checkpoint of each task row. A task that sent
no heartbeat keeps its empty checkpoint. Tests:
`an_erasure_tombstones_the_input_of_a_settled_external_activity`,
`an_erasure_tombstones_the_input_of_a_terminated_external_activity`,
`an_erasure_keeps_the_external_input_of_another_run` and
`an_erasure_tombstones_the_heartbeat_checkpoint_of_a_task` in the SQLite
`erasure` suite.

**Postgres purge release checks every shard.** The retention purge of a run
now deletes a blob of that run only when no database of the pool set
references it, as the orphan sweep does. A failed check deletes no blob.
Before, the purge checked only its own shard, so it could delete a key of
a shared content-addressed store that another shard still read. The
Postgres purge and the SQLite release share one release rule,
`payload_orphans::release_unreferenced_blobs`. Tests:
`a_purge_release_keeps_a_key_that_another_shard_references` and
`a_failed_shard_check_releases_no_blob_of_a_purge` in
`payload_orphan_sweep_tests`, and the two `payload_orphans` unit tests.

**Engine metrics, the metrics scrape and `GET /admin/metrics` on SQLite
(issue #2946).** The SQLite runtime records the engine catalogue on its
metrics recorder, as Postgres does. A run records its start once, its
duration and its terminal status. Each activity attempt, each timer, each
schedule run and each retention pass records too. The plugin used to drop
every engine sample. Now `HarvestPlugin::with_metrics_scrape()` works on
SQLite, and `/actuator/prometheus` renders the samples of the driver. The
scrape recorder now also renders `harvest_workflow_sla_breached_total` on
both backends. `GET /admin/metrics` serves the four queue gauges with the
Postgres formatter. Describe returns `sla`, `sla_deadline_at`,
`sla_breached` and `sla_breached_at`, and the list takes
`?sla_breached=true`. A new partial index holds the live tasks of each
queue, so a scrape never reads the finished tasks. Tests: `engine_metrics`
in the SQLite suite, and `observability_parity` in the SQLite plugin
suite.

**The retention summary tier on SQLite (issue #2946).** The SQLite plugin
used to refuse `RetentionConfig::summary`. Now a purge with a summary policy
demotes each removed run into a `harvest_execution_summaries` row, in the
transaction of the delete, with the core payload caps. Each pass then
removes the rows past the summary age and records
`harvest.retention.summary_deleted`. `GET /admin/retention` reports
`summarized_count`, and `GET /workflows/summaries` serves the rows with the
Postgres filters, order and keyset cursor. An erasure of a summarized run
tombstones its summary, and the cascade reaches a summarized child. An old
Harvest file gains the table on open. Tests: `retention_summary` in the
SQLite suite, and `summary_parity` in the SQLite plugin suite.

**The run tenant on the SQLite runtime (issue #2947).** A SQLite run keeps
a verified tenant in the new `harvest_executions.tenant` column, as a
Postgres run does. `StartOptions::tenant`, `SignalWithStart::tenant` and
`UpdateWithStart::tenant` set it, and `validate_tenant` checks it. A start
with a tenant refuses a run of its key that has another tenant, with
`SqliteError::TenantConflict`, before any write. A start with no tenant
attaches as trusted code. A tenant start that a debounce, a batch or a
throttle would hold is refused. Children, continue-as-new successors,
retries, resets, forks and reruns copy the tenant. `ActivityContext::run_tenant`
reads it on SQLite, and history never holds it. An old Harvest file gains
the column on open. The tenant binding of the plugin reads this column.
Tests: `run_tenant` in the SQLite suite.

**Tenant retention on the SQLite plugin (issue #2947).** The SQLite plugin
used to refuse `RetentionConfig::tenant_overrides`. Now each tenant age runs
its own purge pass, and it wins over a type age and over the global age, as
on Postgres. The type and global passes leave the runs of such a tenant
alone. A tenant age alone turns retention on. `PurgePolicy::tenant_age` sets
one on the runtime. Tests: `retention_policy` in the SQLite suite, and
`ops_parity` in the SQLite plugin suite.

**Tenant binding on the SQLite plugin (issue #2947).** The SQLite plugin
used to refuse a token mint with a tenant (`400`) and each request of a
verified tenant (`501`). Now it binds the tenant as Postgres does. A start
stamps the verified tenant on the run, and a start that meets a run of
another tenant is `409`. A run of another tenant is `404`, and a route
outside the tenant scope is `403`, each with one audit row. With
`sqlite_per_tenant`, a tenant run lives in the fleet file of its tenant,
and a control route of a bound caller serves that file. `GET` of a run now
returns its `tenant`. Tests: `tenant_parity` and `auth_parity` in the SQLite
plugin suite, and the tenant token tests in `sqlite_plugin_fleet`.

**SQLite start metric on every start path.** A SQLite run now records
`harvest.workflow.started` once, on every start path. Before, a fork, a
reset, an update-with-start and an update before the first drive recorded
no start, because their first drive loads more than one event. A reopen of
the file also counted a waiting run again. Each start now writes the new
`harvest_executions.start_pending` marker, and the first drive clears it
before the body runs. A cancel in the retry backoff and a passed deadline
can end a run before its first drive, and that end records the start too.
The upgrade of an older file sets the marker on each open run whose history
holds one event. A fork or a reset whose carried history holds scheduled
work records its start once on SQLite.
Tests: `an_update_with_start_records_its_start_once`,
`an_update_before_the_first_drive_records_its_start_once`,
`a_fork_records_its_start_once`, `a_reset_records_its_start_once`,
`a_reopened_runtime_does_not_count_a_counted_run_again`,
`a_reopened_runtime_counts_a_run_that_never_ran`,
`a_canary_run_records_no_start`,
`a_retry_successor_cancelled_in_its_backoff_records_its_start_once`,
`a_run_first_driven_after_its_deadline_records_its_start_once` and the
start path guards in the SQLite `engine_metrics` suite, and
`an_old_file_gains_the_start_marker`.

**Postgres start metric of a fork or a reset.** The Postgres worker now
records `harvest.workflow.started` once for a fork or a reset whose carried
history holds scheduled work. Before, it recorded no start for that run, but
it recorded its terminal. The scheduling check now reads only the events
after the last `WorkflowForked` or `WorkflowResetFork` marker. So a fork or
a reset records its start once, as a fresh start does.

A dead-letter redrive now records no second start either. The redrive
enqueues a new workflow task, and its claim is a first attempt. Before, a
run that scheduled no work before its dead letter recorded its start again.
The check now counts the `WorkflowRedriven` event after the last marker as
an earlier dispatch. The SQLite runtime keeps the start marker of the run
row through a redrive, so both backends count a redrive start once.
Tests: `a_fork_records_its_start_once`, `a_reset_records_its_start_once`,
`a_reset_of_a_fork_records_its_start_once`,
`a_plain_start_records_its_start_once` and
`a_redrive_of_a_dead_lettered_first_task_records_no_second_start` in the
Postgres `fork_start_metric_tests` suite, the `telemetry::start_rule` unit
tests, and `a_reset_of_a_fork_records_its_start_once` and
`a_redrive_of_a_dead_lettered_first_drive_records_no_second_start` in the
SQLite `engine_metrics` suite.

**Postgres erasure of task queue rows.** A Postgres erasure now tombstones
`harvest_task_queue.input`, `heartbeat_details` and `output` of the run and
of each erased child, in the erase transaction. The output holds the
activity result, and the workflow task holds a copy of the run output. A
NULL checkpoint or output stays NULL. A second erasure writes no row.
Before, the three columns kept the payload until the terminal-task sweep
deleted the row, and for good when that sweep was off. The SQLite erasure
already tombstoned the task input, the checkpoint and the activity result.
A second SQLite erasure now writes no task row or attempt row either.
Tests: `an_erasure_tombstones_the_task_queue_rows_of_the_run` in
`erasure_task_queue_db_tests`, and
`an_erasure_keeps_the_task_rows_of_another_run` and
`an_erasure_tombstones_the_task_rows_of_an_erased_child_once` in the SQLite
`erasure` suite.

**The write ledger key on SQLite erasure.** A SQLite erasure now destroys
the write ledger digest key of each run that it erases, each child
included, and leaves a marker, as the Postgres erasure does. An erasure of
a run that only a summary keeps deletes a stray key and leaves no marker.
No ledger row changes, so the keyed chain still verifies. Tests:
`an_erasure_destroys_the_digest_key_of_the_run` and
`a_summary_erasure_deletes_a_stray_key_and_leaves_no_marker` in the SQLite
`write_ledger_export` suite.

**Cost hold and stop audit rows on SQLite (issue #2947).** The SQLite plugin
used to refuse `cost_deferrable_activities` and `WorkerConfig::with_cost_hold`.
Now `SqliteRuntime::set_cost_hold` holds the named activity types while the
cost signal is high, as on Postgres. A held task stays `PENDING` and spends
no attempt, and the `harvest_cost_hold` gauge follows each change. A held
task wakes the driver at the recheck time of the hold. The build refuses a
local activity in the hold, as `try_build` does. Cancel and terminate now
write the Postgres audit rows: one succeeded row on the stopped run, and one
failed row for a malformed id or an unknown run. Tests: `cost_hold` in the
SQLite suite, and `audit_parity` and the cost hold tests in the SQLite plugin
suite.

**Start and signal audit rows on SQLite (issue #2947).** A start, a signal,
a by-id signal, a signal-with-start and an update-with-start on the SQLite
plugin wrote no audit row. Now each writes the Postgres row, with the same
action, status, target, route, summary, shard and key. A succeeded start
names its run, or the business id of a held start. A by-id signal writes the
row of the execution route, and a key with no run a failed row on the by-id
route. A DAG on a workflow start route now answers the Postgres `400` and
writes its failed row. Tests: `audit_parity` and
`a_workflow_route_refuses_a_dag_and_audits_it` in the SQLite plugin suite.

**Agent profile and sampling policy routes on SQLite (issue #2947).** The
SQLite plugin used to refuse `agent_overlay_store` and answer `501` on the
agent profile, refine policy and sampling policy routes. Now its control
router serves them with the Postgres handlers. The sampling policy lives in
the control Harvest file. Each route writes its audit row through the auth
store, so the row lands in the Harvest file on SQLite and in the default
shard on Postgres. No `/tenants/{key}/..` route serves them. Tests:
`agent_routes_parity` in the SQLite plugin suite.

**A keyed with-start retry of another tenant is refused (issue #1977).** A
keyed signal-with-start or update-with-start retry replayed its first
outcome before any tenant check. A caller with a tenant could so get the
run, and the recorded update result, of another tenant that used the same
key. Both backends now check the replayed run before they return it. A run
of another tenant, or a run with no tenant, gives `TenantConflict`. A
caller with no tenant is trusted code and still replays. The new
`autumn_harvest::tenant::crosses_tenant` holds the rule for both backends,
and the Postgres start conflict check calls it too.
`UpdateDedupeRow` gains the `tenant` of the run. Tests:
`a_keyed_retry_of_another_tenant_is_a_tenant_conflict_on_both_routes` in
the Postgres `with_start_shared_tests`, the two
`a_keyed_*retry_of_another_tenant_is_a_tenant_conflict` tests in the SQLite
`update_with_start` and `signal_with_start` suites, and the
`crosses_tenant` unit tests.

**The agent with a Harvest per tenant on SQLite (issue #2947).** The SQLite
plugin used to refuse `agent` with `sqlite_per_tenant()`, because each tenant
driver shares one harness. Now `AgentHarness::scope_stores` takes a
`StoreScope`, and the plugin passes one that names the fleet database of the
running driver. The memory, episode, transcript, workspace and response cache
keys of a tenant run go to the namespace of its tenant. A control run keeps
its keys. A store call off every driver is refused. Tests:
`two_tenants_with_one_agent_id_keep_their_own_memory` in `sqlite_plugin_fleet`,
and the `store_scope` unit tests of the agent crate.

**Dead letters on SQLite (issue #2949).** A SQLite run that reached a history
cap used to fail with no dead letter, and the quota dead letter stock was
always zero. Now the seal writes one row to `harvest_dead_letters`, in the
Postgres shape. Each Harvest file holds the dead letters of its own runs.
`SqliteRuntime` lists, counts and aggregates them, and replays, discards and
redrives them, as the Postgres routes do. A redrive appends
`WorkflowRedriven` and reopens the `FAILED` run. The quota check and
`GET /admin/quotas` count the dead letters of each key, and a purge deletes
the dead letters of a run. The pure dead letter model moves to
`autumn_harvest::dlq_model`, so it builds without the `db` feature. The
SQLite plugin now serves `GET /dead-letters`, `/dead-letters/aggregate`, the
bulk replay and discard, the single replay and `POST /dlq/redrive`, with the
Postgres bodies, status codes and audit rows. A tenant route reads and
changes the file of its tenant only. `GET /admin/preflight` runs the
Postgres `dlq_read_access` check. A retention purge now keeps the source of
a `FAILED` recorded fork with a dead letter, as on Postgres. Tests:
`dead_letters`, `admission::quota` and `fork::retention_` in the SQLite
suite, and `admission_parity`, `dlq_parity` and
`preflight_reports_the_dead_letter_check` in the SQLite plugin suite.

**A fleet Harvest file fences each commit (issue #2949).** ADR 0025 records
how SQLite shards run on the fleet. A host that lost the slot of a tenant
could still commit to its Harvest file until the fleet closed the tenant.
Now `SqliteRuntime::open_fenced` installs a commit hook before the first
write, so the schema step, the migration and the open reclaim pass through
it. A closed fence rolls the whole transaction back and answers
`SqliteError::Fenced`. The first refusal is final. A fenced open refuses a
file that records a newer epoch, and records its own epoch, with or without
a replica. The plugin opens each tenant file behind the fleet ownership. A
fenced driver stops, its callers get `421`, and the plugin closes the
tenant. The boot warns when ownership is on and the tenant files have no
replica. Tests: `write_fence` in the SQLite suite, the writer census in
`fence.rs`, and the fence tests of `sqlite_plugin_fleet`.

**An activity deadline that passes during the result upload times out on
SQLite.** The SQLite worker checked the start-to-close and schedule-to-close
deadlines after the body. The upload of a result-writer output came after
those checks. So a slow upload that ended past a deadline still recorded
`ActivityCompleted`. Now the worker reads the clock again after the upload
and runs the same checks. The upload time counts toward start-to-close. A
deadline that passed ends the activity `ActivityTimedOut`, as the Postgres
timeout scanner does for a `RUNNING` row. A lost claim still writes nothing.
The blob is left for the orphan sweep. Tests:
`a_schedule_to_close_deadline_that_passes_during_the_upload_times_out` and
`a_start_to_close_budget_that_the_upload_overruns_times_out` in the SQLite
`payload_store` suite.

**The audit export runs on SQLite (issue #2947).** The `audit_export_*`
options of the builder used to be accepted and ignored on SQLite, and the
four audit export routes answered `501`. Now the token and audit store of
the control file keeps a cursor and a purge watermark, and stamps each row
once with its seq and its chain links. A trigger refuses each other change.
The plugin runs an exporter at the driver tick. It sends the Postgres
batch, signature and chain, and its retention purge keeps each row that a
live export still owes. `GET /admin/audit-export` and the redrive,
decommission and reactivate routes keep the Postgres bodies, status codes
and audit rows. `HarvestBuilder::audit_export` and
`HarvestPlugin::audit_export` set the options on both backends. A bad
webhook, a webhook with no secret and a short chain key fail the SQLite
build too. The delivery and the chain fold move to backend-neutral core
modules, so both backends share them. Tests: `audit_export` in the SQLite
suite and `audit_export_parity` in the SQLite plugin suite.

**A run cancelled while it waits replays on both backends.** A cancel seals
a run while its body waits on a signal, a timer or an activity. Neither
backend records an event for the wait, so the history ends with
`WorkflowCancelled` after the last command. The core `WorkflowReplayer`
reported such a history as drift on both backends. A strict or canary replay
now hides that seal, as it hides the tail of a failed run. A park at the seal
replays with `ReplaySucceeded`. A divergence or a park before the seal still
reports. Tests: `cancelled_wait_replay_db_tests` on Postgres and its twins in
the SQLite `cancel_terminate` suite. The tenant binding test of the SQLite
plugin replays its cancelled run again.
