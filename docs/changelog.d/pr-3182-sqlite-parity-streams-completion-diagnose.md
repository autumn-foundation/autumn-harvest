## SQLite parity: progress streams, completion triggers and diagnose (issue #2941)

**The SQLite runtime stores durable progress chunks.** It dropped each
`ctx.publish_durable_progress` chunk before. Each cycle now writes its
chunks to `harvest_stream_chunks` in the cycle transaction, with the
shared `plan_stream_append` rules and the Postgres cap. A failed write
fails the cycle. A terminal or erased run takes no chunk, but the terminal
cycle keeps the chunks that it published before its outcome. A purge
removes the chunks with the run, and an erasure deletes them and reports
`stream_chunks_deleted`. `SqliteRuntime::stream_chunks_after` and
`SqliteReader::stream_chunks_after` read them. Tests: `durable_stream` in
the SQLite integration suite, and the `bookkeeping` conformance scenario,
which now compares the stored chunks of each run.

**The SQLite runtime delivers ephemeral progress.** It dropped each
`ctx.publish_progress` chunk and each activity chunk before. The runtime
now gives the chunks of a committed cycle to a `ProgressSink`, under the
Postgres cap per cycle, and wakes the durable stream once per cycle with
a durable chunk. A rolled-back cycle delivers nothing. The plugin feeds an
in-process stream hub from each driver. `HarvestSqlite::subscribe_progress`
and `subscribe_durable` read it. The streams never leave the process.
Tests: `publish_progress` in the SQLite integration suite and
`sqlite::stream_hub` in the plugin.

**The SQLite plugin serves the progress streams.** `GET
/workflows/{id}/stream` and `GET /workflows/{id}/stream/durable` answered
`501` on SQLite before. They now send the Postgres frames with the Postgres
status codes, through the producer loops that both backends share. The
stream hub of the file stands in for `LISTEN`. So neither route needs a
notification URL, and neither answers the Postgres `503` for a missing one.
A stopped driver ends each open stream with `listen_connection_closed`. A
negative `Last-Event-ID` answers `400` on both backends. Tests:
`stream_parity` and `tenant_parity` in the SQLite plugin suite, and
`progress_stream_integration` on Postgres.

**The SQLite plugin serves the execution event stream.** `GET
/executions/{exec_id}/events/stream` answered `501` on SQLite before. It
now sends the Postgres frames, status codes and audit rows, through the
`run_event_stream` loop that both backends share. The runtime records a
change note for each committed event, triage change and search attribute
upsert, and `SqliteRuntime::take_change_notes` drains them. The driver
gives them to the stream hub, which stands in for the events channel.
`SqliteReader::events_after` reads the backfill with no page cap. On both
backends a negative `Last-Event-ID` now answers `400`, and a wake for
another run no longer resolves the shard of the stream. Tests:
`stream_parity` in the SQLite plugin suite, `change_notes` in the SQLite
integration suite, `stream_core`, and `read_path_decode_integration` on
Postgres.

**The SQLite plugin serves the workflow change stream.** `GET
/workflows/changes/stream` answered `501` on SQLite before. It now sends
the Postgres `changed` and `stream-error` frames through the
`run_change_stream` loop that both backends share. The stream hub counts
the change notes of the runtime, one notification for each run of a
drain, as Postgres sends one `NOTIFY` for each run of a transaction. The
route is admin-gated, needs no notification URL and never answers `503`.
A stopped driver ends each open stream with `listener_closed`. In slot
mode the route reads the control file until the slot fan-out. Tests:
`stream_parity` and `route_parity` in the SQLite plugin suite, and
`sqlite::stream_hub` in the plugin.

**Core shares the completion trigger and callback rules.** The trigger
request decode, the fire plan of one trigger, the delivery plan of a
terminal run, the redrive plan, the callback dead letter and the per-run
target check are now pure functions in `completion_trigger` and
`completion_callback`. Postgres calls them, and its behaviour does not
change. `CallbackRuntimeConfig` builds without the `db` feature, and
`resolve_callback_runtime_config` resolves it from the builder config.
`HarvestBuilder::registered_completion_triggers` and
`HarvestBuilder::completion_callback_config` read the settings before the
build. The SQLite schema gains the four completion tables and
`harvest_executions.completion_callbacks`, which an open adds to an older
file. That step writes nothing to them. Tests: `plan_tests` and `neutral_plan_tests` in core, the
completion property tests, and `schema_checks` in the SQLite integration
suite.

**Completion triggers fire on SQLite.** SQLite accepted
`HarvestBuilder::completion_triggers` and ignored it before. Each open of
the SQLite plugin now syncs the code triggers into the Harvest file as
static rows, and a failed sync fails the start. The build refuses a
trigger with an unknown workflow, as on Postgres.
`HarvestPlugin::completion_triggers` sets them on both backends. The
terminal transaction of a source run evaluates its triggers with the
shared fire plan. It writes the fires row and starts the target, with its
run defaults, the fleet ceilings and the tenant of the source. A
complete, a failure, a cancel, a terminate, a timeout and a parent-close
cascade fire. A retry, a continue-as-new, a replaced prior, a reset source
and a recorded or quiet fork do not. Tests: `completion_trigger` in
the SQLite integration suite, `completion_trigger_parity` in the SQLite
plugin suite, and the driver tests of the plugin.

**Completion trigger starts take the gate and the quota outbox on
SQLite.** An active admission gate on the target now drops the start and
records `admission_blocked`, as on Postgres. A full quota at the target
defers the start to an outbox row with the encoded input and the tenant,
and each drive pass relays the due rows with the Postgres batch, retry
slots and 5 s backoff. A target start that supersedes a run counts
`harvest.concurrency.superseded` after the commit, and a rollback counts
nothing. Each latest-wins start on SQLite now counts it. `next_wake_at`
reports a due outbox row, and the codec rotation sweep converts its input.
Tests: `completion_trigger::admission` and `completion_trigger::outbox`
in the SQLite integration suite, and `next_wake_at`.

**The SQLite plugin serves the completion trigger routes.** `GET` and
`POST /admin/completion-triggers` answered `501` on SQLite before. They
now list and store the triggers of the Harvest file with the Postgres
checks, status codes and body. On both backends a `POST` with the id of
a static trigger now answers `409` and changes nothing, because the
builder sync owns that row. On both backends stored terminal states that
do not decode now skip the trigger with a warning and the
`terminal_states_invalid` skip metric. Before, they matched no state and
nothing was logged. Tests: `completion_trigger_parity` and `route_parity`
in the SQLite plugin suite, `completion_trigger` in the SQLite
integration suite, and `completion_triggers_integration` on Postgres.

**SQLite runs take completion callbacks.** The SQLite start route refused
`completion_callbacks` before. It now checks them with the Postgres codes
and audit rows, and the terminal transaction writes one delivery row for
each matching target. Each runtime keeps its own callback config, set from
the new `HarvestPlugin::completion_callbacks` option. A retry, a
continue-as-new, a reset, a fork and a rerun keep the targets, and a live
fork and a rerun check them again. On both backends a stored value that
does not decode now logs a warning. Before, Postgres sent no per-run
callback and logged nothing. Tests:
`completion_callback` in the SQLite integration suite,
`completion_callback_parity` in the SQLite plugin suite, and
`completion_callback_tests` on Postgres.

**An erasure drops the waiting trigger starts of its run.** A full quota
at a trigger target keeps the start in the outbox, with a copy of the
source output. Before, an erasure of the source left that row on both
backends, and a later relay started the target from the erased output.
Now `erase_workflow_payloads` deletes each outbox row of the erased run in
its own transaction, on Postgres and on SQLite. The summary-only path does
the same. The fires row of the pair records the new resolved outcome
`source_erased`, so a re-evaluation starts nothing and backup verify
reports no lost relay. `EraseOutcome` reports the new count
`trigger_outbox_rows_deleted`. A static start that waits when its source
is erased now never starts, because the row does not record its mapping.
The next paragraph covers a target that started before the erasure.
Tests: `completion_trigger::outbox` in the SQLite integration suite, and
`erasure_dead_letter_db_tests` on Postgres.

**An erasure reaches the trigger targets of its run.** Before, an inline
target and a relayed target kept their copy of the source output after an
erasure of the source, on both backends. Now `erase_workflow_payloads`
also erases each run of the key `completion-trigger-{trigger}-{source}`
that a started fire names, in the tenant of the source. A target takes the
gates and the cascade of a child, and the cascade follows a chain of
triggers and stops on a cycle. `EraseOutcome` gains two lists:
`trigger_targets` holds each erased target with its trigger and its own
outcome, and `skipped_trigger_targets` holds each target that is live or
held. The source erasure still succeeds then. A target whose erasure
fails rolls back to its own savepoint and joins `failures`. Postgres
reaches a target on another shard through the sharded pool. On SQLite,
the plugin erases a target that a fires row places in another slot file
in that file. A call that cannot reach the target lists a failure that
names the source. The agent erase report of the CLI counts the targets
too. Tests: `erasure_trigger_target_db_tests` and the trigger target tests
of `cross_shard_children_tests` on Postgres, `completion_trigger::erasure`
in the SQLite integration suite, and the trigger target tests of
`sqlite_plugin_slots`, `sqlite_plugin_fleet`, `erase_parity` and
`erase_payloads_integration` in the plugin.

**The erasure cascade reaches three more trigger targets.** A relay can
commit its target and fail before it deletes the outbox row. The erasure
then deleted that stale row, marked its fire `source_erased` and skipped
the target. Now the cascade probes the key of each `source_erased` fire
too, so a retry also reaches it. A fires row from before the target
columns takes the type of its trigger row, and a fire with no type at all
is a failure. A summary-only source with no run of the key linked to it
was a silent success. Now a failure names the source and the key, and no
run of the key changes. Both backends apply the same rules. Tests: the
five new tests of `erasure_trigger_target_db_tests` on Postgres and their
twins in `completion_trigger::erasure` of the SQLite integration suite.

**SQLite sends completion callbacks.** A delivery pump now sends the
delivery rows of each SQLite file, with the Postgres claim, lease, retry,
SSRF re-check and `CALLBACK` dead letter. The claim and the apply run on
the driver, and the posts run on a task of their own, so a slow target
never holds the writer. A closed fleet tenant wakes when a delivery is
due. An embedded app calls `fire_due_completion_deliveries`. Tests:
`completion_callback` in the SQLite integration suite,
`completion_callback_parity` in the SQLite plugin suite, and
`a_closed_tenant_wakes_to_send_a_due_callback` in the fleet wake suite.

**SQLite retention, erasure and codec rotation cover completion data.**
Before, the SQLite purge deleted every dead letter and kept every
delivery of a purged run. So a failed callback left the dead letter list,
and a delivered row stayed for ever. The erasure counted no delivery,
and the codec rotation skipped the delivery payload. Now the purge keeps a
`CALLBACK` dead letter and a delivery that is not `DELIVERED`, and deletes
a `DELIVERED` delivery with its run. Each real pass deletes each
`DELIVERED` delivery whose run is gone, and
`PurgeReport::reclaimed_deliveries` counts them. An erasure tombstones the
payload of each delivery and keeps its schedule, also after a purge. The
codec rotation sweeps the delivery payload and the dead letter input, and
loses to an erasure. Tests: `retention`, `retention_archive`, `erasure`
and `codec_rotation` in the SQLite integration suite, and
`completion_callback_parity` in the SQLite plugin suite.

**The SQLite plugin serves the completion delivery routes.** `GET
/workflows/{id}/completion-deliveries` and `POST
/workflows/{id}/completion-deliveries/{delivery_id}/redrive` answered
`501` on SQLite before. They now answer the Postgres status codes, bodies
and audit rows, and both backends build each body with the same helpers.
`SqliteRuntime::redrive_completion_delivery` resets a `FAILED` row with the
shared `redrive_plan` and deletes its `CALLBACK` dead letter. A replay or
a redrive of a `CALLBACK` dead letter now redrives its delivery on SQLite,
and a bulk replay spreads the deliveries over `spread_secs`. On both
backends, a redrive of an unknown delivery or of a delivery that is not
`FAILED` now writes a `failed` audit row with the reason. Postgres wrote
`succeeded` before. Tests: `completion_callback` in the SQLite integration
suite, `completion_callback_parity` in the SQLite plugin suite, and
`completion_deliveries_integration` on Postgres.

**A replay divergence blocks a SQLite run with a durable marker and a
backoff.** Before, a divergent drive left the run `RUNNING` with no
record, and the next drive replayed it again at once. Now the run row
stamps `nd_blocked_at`, stores `nd_block_reason` and adds one to
`nd_block_count`, as on Postgres. `migrate()` adds the three columns to an
old file. The search attributes get the divergence diagnostic, and the
run waits a jittered backoff of `5s * 2^count`, capped at 300s. Both
backends now share the backoff rule and the diagnostic keys in
`autumn_harvest::nd_block`. `next_wake_at` names the end of the backoff,
not a timer of the blocked run that is already due. The drive records
`harvest.workflow.non_determinism` and
`harvest.workflow.nondeterministic_block`. The next clean cycle clears
the block, and so does a completed, failed or timed-out end. A
continue-as-new successor does not inherit the diagnostic. The history
does not change, so each blocked history replays. Tests: `nondeterminism`
in the SQLite integration suite, the twin of `nd_block_tests`.

**The diagnose report splits into a backend read and a shared verdict.**
`build_diagnosis_report` still reads every Postgres fact with the same
queries. It now fills a neutral `DiagnoseSnapshot` in the plugin's
`diagnose_core` module. A `Liveness` trait answers the worker questions of
each row, so the set of eligible workers is still computed once per row.
The Postgres implementation keeps the build, capability, session and
breaker rules. The shared `finish` builds the facts, consults the replay
only when it can change the verdict, and renders the response. The
replay comes in as a closure under a deadline. A failed replay still
degrades to `history_only`, and a timeout still gives
`wait_set_timed_out`. The wire shape and every verdict are unchanged.
Tests: the `diagnose_core` unit tests drive `finish` with a fake
liveness, and `stall_diagnosis_integration` passes with no edit.

**The SQLite store reads the diagnose facts.** `SqliteReader::diagnose_facts`
reads the run, the open tasks, the pending handoffs, the awaited children,
the unfired timers, the buffered signals, the holds, the drained rate
buckets and the running count of each concurrency key in one read
transaction. A run has no workflow task row on this backend. So the reader
gives the time at which a drive has work for the run, and the plugin
reports that time as a `PENDING` workflow task. The plugin's
`SqliteLiveness` answers the worker questions for the one driver of a file.
A parked row, a session row pinned to another host, an unregistered
activity and an unmet requirement have no live worker. The driver's
breakers are authoritative. The shared snapshot gets two flags: `parked`
on a task row, and `held_by_queue_pause` on the workflow task, because a
SQLite queue hold holds no drive. The route still answers `501` until it
is wired. Tests: `diagnose` in the SQLite integration suite and
`sqlite::diagnose` in the plugin unit tests.

**`GET /workflows/{id}/diagnose` runs on SQLite.** The admin route maps the
facts of the file and the driver's liveness into the shared `finish`, so
both backends give the same verdict and the same wire shape. The replay
reuses the awaitables report under the query timeout. The report decodes
the error that it shows and audits that decode. A stopped driver leaves no
live worker. A row that a run scheduled before its activity was registered
takes the registered requirements, as its first claim freezes them. This
is the last management route of the SQLite plugin that answered `501`.
A missing rate bucket and the tests of several workers have no SQLite twin
yet. `docs/sqlite-plugin.md` lists them. Both suites now check each answer
with `diagnose_response_shape`. Tests: `diagnose_parity` in the SQLite
plugin suite, `stall_diagnosis_integration`, and the new rows of
`sqlite::diagnose` and of the SQLite `diagnose` suite.

**Code schedules run on the slot files of SQLite slot mode.** Each slot
file registers the code schedules that the Postgres shard rules give its
slot when it opens: a workflow schedule on the default slot, a DAG schedule
on its home slot and an `all_writable_shards` DAG schedule on every slot.
SQLite refused `all_writable_shards` before. One file now fires it once, as
one writable shard. Each fire mints an exec id of its slot. Off the default
slot, the schedule id and the workflow id of a fire name the slot, and a
route of one schedule reads every file to find its id. A widening moves a
DAG only onto a new slot, and the old home deletes its stale row when it
opens. The first boot in slot mode moves each code schedule off the control
file with its pause and override. The delete commits first, so a crash can
miss a fire but never doubles one. `docs/upgrading/sqlite-slot-schedules.md`
gives the steps. The SQLite plugin now refuses a plain workflow schedule
with `all_writable_shards` at build, as `try_build` does. Tests:
`sqlite_plugin_slots`, and `schedule_fields` and `schedules` in the SQLite
integration suite.

**A crash during the move to slot mode keeps the schedule state.** The
first boot in slot mode kept the pause and the override of a moved code
schedule in memory only. A boot that stopped after the control file deleted
the row, but before the slot took the state, lost both. The next boot then
fired a paused schedule. Now the control file keeps the state in a handoff
row, in the transaction of the delete. Each boot reads the rows before any
slot opens. Each slot applies the state and records the take in one
transaction, so a restart does not restore an old pause over a later
change. Tests:
`a_boot_that_stops_before_the_slot_takes_a_schedule_keeps_its_pause` and
`a_resume_on_a_slot_after_the_move_outlives_a_restart` in
`sqlite_plugin_slots`, and the `schedule_handoff` suite of the SQLite crate.

**The SQLite list and describe show the replay-divergence block.** The
SQLite list refused `nd_blocked=true` with a `400`, and the describe had no
block fields. The list now keeps only the `RUNNING` runs that a divergence
blocks, as on Postgres. Each list row and the describe carry
`nd_blocked_at`, `nd_block_reason` and `nd_block_count`. Tests:
`nd_block_parity` in the SQLite plugin suite, and
`the_list_filter_keeps_only_the_live_blocked_runs` in the SQLite
integration suite.

**A SQLite timeout seal outside a cycle records its terminal.** A late
signal, update, cancel or start can end an overdue SQLite run. That seal
recorded the timeout counter only. It now also records
`harvest.workflow.terminal` with the `timed_out` outcome, as the Postgres
scan does. It records no duration, because the scan records none. A run
that no cycle drove also records its start. A later drive records nothing
again. Tests: `an_overdue_run_sealed_by_a_signal_records_its_terminal_once`
and `an_overdue_run_sealed_by_a_cancel_records_its_terminal_once` in the
SQLite `engine_metrics` suite, and
`a_signal_seal_records_the_chain_counter_and_the_terminal_once` in the
SQLite `chain_timeout` suite.

**A SQLite quota refusal records `harvest.quota.rejected`.** SQLite refused
a start over its quota but recorded no metric, so a dashboard read zero.
Each quota check that refuses a run now records the metric with the type
and the resource, as on Postgres. A refused start, child, trigger start,
outbox relay and held start each count. The context of each activity
attempt now gets the runtime recorder. So `ctx.metrics()` in an activity
and an LLM budget refusal record too. Tests: the `quota_metric` tests of
the SQLite `admission` and `completion_trigger` suites, and
`a_run_budget_stops_further_llm_steps_once_exceeded`.

**SQLite runs carry context headers.** The SQLite start route refused
`context_headers`, and the runtime stored none. A SQLite run now stores its
headers, and the workflow, each activity and each local activity read them,
as on Postgres. A child, a retry, a continue-as-new, a reset, a fork, a
rerun, a debounce, a batch and a batch start item keep them. A query, an
update, the replay canary and the replay diagnosis replay with them. The
history exports, the replay sample and the retention archive carry them. An
erasure clears them. The run columns of this backend hold plain values, so
no codec encodes the headers. Tests: the `context_headers` suite of the
SQLite integration tests, `context_headers_parity` in the SQLite plugin
suite, and `retention_archive_carries_the_context_headers`.

**A refused archive read writes a deny row.** A tenant-bound read of the
archive of another tenant, or of an archive with no tenant, answered `404`
and wrote no audit row on either backend. The handler now marks that
refusal, and the tenant binding layer writes one `authz.deny` row for it,
as it does for a live run. The `404` body does not change. A missing
archive writes no row. Tests: `a_refused_archive_writes_one_deny_row` and
`a_missing_archive_writes_no_deny_row` in `tenant_binding_integration` and
in the SQLite plugin suite.

**SQLite slot mode names the shard of each row and fans out its reads
(#2949).** Each Harvest file is one shard. A slot file is the shard of its
slot, and the control file of slot mode is shard `65535`, the shard of
`UNENCODED` ids. A single file and a tenant file stay shard `0`. The run
list, the count, the summaries, the schedule and DAG lists, the admission
views, the paused queues, the activity list, the handoff list, the history
exports, the version gate reports, the reachability report, the usage
report, the codec rotation report and the schedule overrides read every
file. A slot of another host makes a soft read `partial`, never empty. A
slot-mode run list pages with a cursor that holds the position of each
file. A queue or activity hold reaches every file, and a write that misses
a file answers `207`, as on Postgres. The dead-letter routes, the batch
operations, the canary probes, the preflight checks and the start throttle
override stay on the file of the request. Tests: the `shard_read_parity`
module of the `sqlite_plugin_slots` suite, and
`a_single_file_still_reports_shard_zero_and_complete` in the SQLite
`read_parity` suite.

**A failed trigger restore is reported.** A completion trigger create on
Postgres writes each shard in turn. When a later shard fails, the route
restores the earlier shards. Before, it dropped each failed restore with no
log, so a shard could keep a trigger that the API reported as not written.
Now each failed restore logs an error with the trigger id and the shard.
The error body names the unrestored shards, and the status does not change.
The SQLite store writes a trigger in one transaction, so it has no restore.
Test: `test_trigger_failed_restore_names_the_unrestored_shard` in
`completion_triggers_integration`.

**A SQLite start closes a run at its own time.** A `cancel_running` start
cancels a paused run of its key at once. A `TerminateIfRunning` start
cancels each live run of its id. Before, these cancels read the wall clock.
Under an injected clock or an as-of drive, a completion trigger fire then
had the wrong time, and a child timeout could fire too early. Now each
cancel uses the time of the start. Tests:
`a_superseded_paused_run_closes_at_the_runtime_clock` and
`a_scheduled_supersede_closes_at_the_as_of_time` in the SQLite
`completion_trigger` suite, and
`a_reuse_seal_closes_an_awaited_child_at_the_runtime_clock` in its
`composition` suite.

**A SQLite store open waits for another writer of a new file.** Each store
open and the runtime open switch the file to WAL. On a new file the switch
reads the file and then asks for the write lock. SQLite does not call the
busy handler for that step. So an open failed with "database is locked"
while another connection wrote to the file. Now `wal_mode::enter` tries
the switch again until the busy timeout expires. Tests: the
`store_open_wal` suite of the SQLite crate.

**A SQLite fan-out reads more slot files than `max_open`.** A fan-out read
and an admin write in slot mode opened every slot file first and held each
lease to the end. A background open never goes past `max_open`. So a
deployment with more slot files than `max_open` answered `partial`, and the
later slots reported no room. Now a fan-out opens one file at a time. When
an open finds no room, the fan-out closes the oldest file that it opened,
or another file that only a background open used, and tries again. Test:
`a_fan_out_reads_more_slot_files_than_max_open` in the
`sqlite_plugin_slots` suite.

**A SQLite fan-out keeps its slot files open while the fleet has room.** A
fan-out closes no file unless an open finds no room. Its files stay open
until the idle close, so a dashboard that polls a count opens no slot file
again. A history export holds each file that it opened until its end,
unless an open finds no room. So a load reads the file that its candidate
read opened, and a request open cannot take that room between the two.
Tests:
`a_fan_out_keeps_its_files_open_while_the_fleet_has_room` and
`a_history_export_opens_each_slot_file_once` in the `sqlite_plugin_slots`
suite.

**SQLite slot mode signals, cancels and awaits a run in another file
(#2949).** A request to a run in another file used to fail
`target_unknown` at once. The caller now applies the Postgres rule of
`inline_delivery_allowed`, and records only its request. Each file keeps
`harvest_external_outbox_pending`, with the Postgres projection rules, and
the caller parks as `RunState::WaitingDelivery`. A relay in each process
delivers each pending request through the driver of the target file. It
then records the outcome in one transaction of the caller file. A by-id
request fans out over every file, and a live run wins. `target_unknown`
waits for `unknown_target_grace_window`. A slot of another host keeps the
request pending, and a by-id cancel reports only after a complete fan-out.
A single file keeps inline delivery and the immediate `target_unknown`.
Tests: the `cross_slot_outbox` module of the SQLite suite, and the
`delivery` module of the `sqlite_plugin_slots` suite.

**The SQLite slot relay no longer starves a request behind a full batch.**
Each pass of the relay read the same oldest page of the caller outbox.
More pending awaits of live runs than one page then hid each newer
signal, cancel and await of that file. Each pass now reads the page after
the page of the pass before, and wraps to the oldest row at the end.
Each Postgres outbox sweep skips the rows that it has seen, to the same
end. Tests: `a_full_batch_of_pending_awaits_never_starves_a_newer_signal`
in the `sqlite_plugin_slots` suite, and
`each_relay_page_resumes_after_the_last_and_wraps_to_the_oldest` in the
`cross_slot_outbox` module.

**The SQLite crate docs now name the paged outbox read.** Two module docs
still told a relay to read the outbox with `SqliteRuntime::external_requests`.
That read returns the same oldest page each time, so it starves. The docs
now name `SqliteRuntime::next_external_requests`. Tests: the `relay_docs`
module of the SQLite suite.

**A SQLite request append no longer reads the whole caller history.** The
outbox request trigger looks for an earlier outcome of the same request.
That lookup read each event of the caller run, so a run that signals,
cancels or awaits often paid for its whole history on each request. One
append took 39,196 VM steps after 2,000 events and 156,197 after 8,000.
The partial index `harvest_events_external_outcome_idx` now keys the
outcome events by run and correlation id. The lookup and the backfill
seek it, and one append takes 198 steps at both sizes. Each open adds the
index to an older file. Postgres already seeks its three resolved indexes
here, so it does not change. Tests:
`the_outcome_lookup_seeks_the_outcome_index` and
`a_request_append_does_not_read_the_whole_history` in the `outbox` unit
tests of the SQLite crate.

**Two SQLite processes share one volume (#2948).** A second process on one
slot fleet root used to fail its boot with `DatabaseLocked`. The `flock` of
each Harvest file now elects its driver. The second process boots as a
standby of the control file, tries its lock on each tick, and takes it over
when the first process exits. A request for a slot file that a sibling
drives answers `503` at once, after a lock probe that never waits. The
fleet keeps that answer for one tick. A driver that the fleet aborts
records a due wake, so a crash hands each slot file to the survivor on its
next sweep. Each slot fires its schedule once. The new
`held_by_another_process` in `autumn-harvest-sqlite` does the probe.
Tests: the `sqlite_plugin_processes` suite, and the
`a_probe_*` cases of `single_writer_lock`.

**A SQLite signal, cancel or await reaches a slot of another host.** The
relay used to leave such a request pending, because only the driver of a
file writes it. It now posts the op to `harvest_fleet_inbox` on the control
database. The owner sweep applies each row once, in one transaction of the
target file that also records it in `harvest_inbox_applied`. The row turns
DONE only under an epoch at or above its own, so an older owner never
overwrites the outcome. DONE rows stay for `rpo_secs + lease_secs`, and the
first open under a new epoch re-applies each one that a restored file
lacks. Tests: `an_inbox_row_applied_twice_changes_the_target_once` in the
SQLite suite, the `inbox` unit tests of the plugin, and
`a_signal_to_a_slot_of_another_fleet_instance_is_delivered_by_its_owner`.

**A Postgres query replay reads the context headers of the run.** The
query route replayed a run without its stored `context_headers`, so a
workflow that branches on a header took the wrong branch, and its query
answered from that branch. The query replay and the awaitables report now
build their replay context in one helper, `row_replay_context`, which
decodes the headers through the payload codecs. SQLite already passed the
headers. Tests: `a_query_replays_with_the_context_headers` and
`the_awaitables_replay_reads_the_context_headers` in
`query_integration`, `awaitables_integration` and the
`context_headers_parity` module of the SQLite plugin suite.

**Each SQLite gate block counts `harvest.admission.blocked`.** A SQLite
start, admission, signal-with-start, update-with-start, fork, rerun,
manual trigger, DAG trigger and backfill slot that a gate refused counted
nothing. The schedule tick skip, the held buffered drain and the held
throttle fire counted nothing either. Each one now counts one block with
the scope kind and the reason of the gate, as on Postgres. The reason
label is cut to 64 characters by the new shared
`admission_gate::reason_label`, which each producer of both backends now
calls. Tests: `fleet_gate_leaves_zero_uncounted_admissions`,
`scheduled_start_blocked_by_gate_counts_admission_blocked` and
`a_held_throttle_fire_counts_admission_blocked` in the SQLite `admission`
suite.

**SQLite warns when column encoding is on.** The SQLite backend stores the
run columns as plaintext, because `encode_payload_columns` is not ported
yet (#2945). `SqliteRuntime::set_payload_codecs` now logs one warning
when the codecs turn column encoding on. Test:
`column_encoding_warns_that_the_run_columns_stay_plain`.

**SQLite serves `no_progress_minutes` and `include_sleeping`.** `GET
/workflows` on SQLite refused both keys with `400`. It now returns the
open runs with no event for that many minutes, oldest stall first, with
`last_event_at`, `last_event_age_seconds` and `stall_reason`, as on
Postgres. A run that sleeps on a future timer stays out unless
`include_sleeping=true`. The new `stall_diagnosis::StallFacts` names the
reason on both backends, so the rule has one copy. Slot mode merges the
files. Tests: the `stalled_parity` module of the SQLite plugin suite,
twins of `stalled_workflow_tests`.

**A SQLite process with `harvest.worker_enabled = false` boots as a front.**
The boot used to refuse it. A front drives no file, runs no task and writes
no worker row. Each read opens a short-lived reader of the file, so a read
after a restore sees the restored file. A start, signal, cancel, terminate
or update goes to `harvest_fleet_inbox` and waits for the answer of the
driver process. A wait past ten seconds withdraws the row and answers `503`
with `Retry-After`. The driver records each answer in the applied set of the
file before the DONE write, so a lost DONE applies nothing again. A request
for a slot file that a sibling drives takes the same path, where it used to
answer `503`. The boot refuses a front only with no control database.
Tests: the front cases of the `sqlite_plugin_processes` suite and
`the_sqlite_driver_ignores_the_role_default`.

**SQLite plugin processes wake each other across one control database.**
Postgres wakes a worker with `LISTEN` and `NOTIFY`. Each SQLite plugin
process now runs one watcher that reads `PRAGMA data_version` of the
control database every 25 ms. A commit there wakes the inbox drain, the
relay and each waiting front. So a front start reaches an idle driver at
once, also with a tick of one minute. A post that rolls back sends no
wake, and a post wakes the watcher after its commit only. The tick stays
the floor, so a lost wake costs latency only. Tests: the wake cases of the
`sqlite_plugin_processes` suite, twins of `notify_post_commit_tests`.

**SQLite stamps a signal arrival on the runtime clock.** Each SQLite signal
call stamped `received_at` from the wall clock. The drive arms a deadline
timer on the runtime clock that `set_clock` sets. So after `set_clock`, a
signal sent before its deadline could lose to the timeout. `send_signal`,
`send_signal_idempotent`, `send_signal_by_workflow_id` and
`signal_with_start` now stamp from the runtime clock. Postgres has no
settable clock, so its signal-before-deadline tests are the twins. Tests:
the four `*_before_the_deadline_wins_under_a_runtime_clock` tests in the
SQLite `signal_timeout` suite.

**SQLite retention takes the configured batch size.** The SQLite purge,
summary GC and completion trigger fire GC used a fixed batch of 256 rows.
Postgres takes `RetentionConfig::batch_size`. `PurgePolicy::batch_size`
and `SqliteRuntime::purge_expired_summaries_in_batches` now take a size,
and the SQLite plugin sets both from `batch_size`. A size of zero counts as
one, as on Postgres. The rows that each backend deletes do not change.
Tests: `a_purge_honours_the_configured_batch_size`,
`summary_gc_honours_the_configured_batch_size`,
`fire_gc_honours_the_configured_batch_size`,
`the_purge_policy_takes_the_postgres_batch_size` and
`the_summary_gc_takes_the_configured_batch_size`.

**A SQLite drive fits its debug-build stack again.** A durable agent op
on `SqliteRuntime` needed 450 KiB of stack in a Linux debug build, over
its 448 KiB budget. The context headers of a run added the last 4 KiB to
the cycle and the query replay. The cycle, the resident resume, the query
replay and the entity loop each made a large future or context in the
frame that polls the workflow body. Each one now makes it in a boxed
frame, or in a plain function that returns before the poll. The agent op now needs
341 KiB, the `agent_loop` run 217 KiB and the refine walk 394 KiB. No
budget changes. Test: `a_durable_agent_op_fits_the_stack_budget`.

**The SQLite Ledger plan pages match the code again.** The `visibility`
page predated the triage, legal hold, SLA and tenant columns. The
`schedule` and `completion_trigger` pages were edited by hand, and
`schedule_handoff` had no page. A census run of the SQLite suites
regenerates the four pages with `plan-sqlite`. Each profile of the four
files now names its page, `purge_expired_fires` and the three
`schedule_handoff` profiles included. The census statements of these four
files replace their old entries, so no removed query stays on a page.

**An erasure reaches the inbox copies of an await outcome.** In slot mode,
a relayed await of a run in another host's file kept the output of that
run in two places. They were `harvest_inbox_applied` in the target file
and the DONE row of `harvest_fleet_inbox` on the control database. An
erasure of the run left both. Each copy now names the run whose data it
holds, in a new indexed column. The erasure of the file tombstones the
output in its applied set. The erase route then tombstones the DONE row.
Each row stays, so a retry of the relay or a second apply still reads a
final outcome and changes nothing. Each drain also forgets the applied
rows that are older than the keep window and that the inbox no longer
holds. Before, the applied set grew with no bound. Postgres has no inbox,
so no twin changes. Tests:
`an_erasure_tombstones_the_applied_outcome_of_an_await_of_the_run` and
`an_erasure_tombstones_the_inbox_outcomes_of_an_await_of_the_run`.

**Pending awaits no longer starve the inbox of a file.** A drain of the
inbox on the control database read 64 pages of 64 rows, from the oldest
row each time. With that many pending awaits of live runs on one file,
each drain read the same rows. A later signal, cancel or await of the
file never applied. Each drain now resumes after the last row of the
drain before, and wraps to the oldest row at the end. The answer to a
file with no run and the sweep over the files keep a cursor in the same
way. Postgres has no inbox, so no twin changes. Test:
`pending_awaits_beyond_one_drain_never_starve_a_later_signal`.

**Two processes that upgrade the control database both start.** Each
process of a fleet opens the shared control database. The inbox open
checks for the `target_exec` column, then adds it. Two opens of an older
table could both find the column missing, and only one add succeeded.
The other process failed to start. A failed add is now a success when
the column is then in place. Postgres has no inbox, so no twin changes.
Test: `a_column_add_after_a_stale_check_still_opens_the_inbox`.

**The relay of slot mode needs no local driver of its target.** A by-id
signal or cancel to a run in a file that a sibling process drives stayed
pending. The fan-out marked that file as uninspected, because this process
cannot open it. A standby process relayed nothing, because it has no handle
of the control file. The fan-out now reads a sibling file through a front
handle, and the op goes through the inbox of the control database. A slot
target needs only the slot placement. A standby reads the control file
through a front handle, and sends an op for it through the inbox. The relay
exists only in SQLite slot mode, so Postgres has no twin. Tests:
`a_by_id_signal_and_cancel_reach_a_file_that_the_sibling_drives` and
`a_standby_relays_by_id_requests_between_slot_files`.

**SQLite serves the worker routes.** The SQLite plugin serves the
`/workers` routes with the Postgres wire
types. Each process writes a heartbeat row to `harvest_fleet_workers` on the
control database. A row is stale only when its heartbeat is old and its beat
counter stays the same on the monotonic clock of the reader. A drain stops
new slot opens, and at the deadline the process closes its slot files, so a
sibling takes them. A slot whose remote owner lease lapsed makes the list
partial. Tests: `workers_parity` in the `sqlite_plugin` and
`sqlite_plugin_slots` suites, and `a_drain_hands_its_slots_to_the_sibling`.

**A replay of a dead letter whose run is gone answers 404 on Postgres.**
A dead letter has no foreign key to its run, but the task row has one.
So a Postgres replay of such a row failed on the key, and the route
answered `503` with the key text. SQLite answers `404`. Postgres now
refuses before the enqueue with the new `HarvestError::ExecutionNotFound`,
which the routes answer as `404`. The text names the run, as on SQLite. A
bulk replay counts the row as a failure with the same text. Tests:
`a_single_replay_of_a_dead_letter_whose_run_is_gone_is_404` and
`a_bulk_replay_counts_a_dead_letter_whose_run_is_gone_as_a_failure`, on
both backends.

**An update handler keeps the placement router of its run.** A
declarative update handler got a context with no shard router. So a
non-default child placement from the handler read the process router, or
got the `Config` refusal, while the body placed the child. The handler
context now copies the router of the run. A lent cycle, which the SQLite
drive uses, also threads its router before its handlers register. A
replay with a candidate router gives the router to its handlers too.
Tests: `an_update_handler_keeps_the_threaded_placement_router`,
`an_update_handler_keeps_the_explicit_shard_router`,
`the_declarative_update_fallback_keeps_the_threaded_router`,
`a_lent_cycle_update_handler_keeps_the_placement_router`,
`a_replay_update_handler_keeps_the_candidate_router` and, on SQLite,
`an_update_handler_keeps_the_placement_router_of_the_drive`.

**CI checks the unit tests of the SQLite plugin modules with clippy.** The
SQLite clippy steps checked the library without `cfg(test)`, and the
all-targets steps never turned on the `sqlite` feature. A new step runs
clippy on the library with the test profile. The 20 findings that it
showed are fixed in the test code. No production code changes.

**SQLite retention reads `batch_size` as the budget of one pass.** The
SQLite plugin made `RetentionConfig::batch_size` the size of each purge
transaction. A driver step of eight batches then grew with the size, and
the default of 1,000 held the write lock for 1,000 runs. Postgres reads
`batch_size` as the candidate budget of one tick on each shard. The
plugin now sets `PurgePolicy::run_limit` from it, so one pass reads at most
`batch_size` candidates, and the next pass starts at its cursor. A purge
transaction keeps at most 256 runs again. Tests:
`a_retention_pass_reads_at_most_the_batch_size`,
`a_large_batch_size_keeps_each_purge_transaction_short` and
`the_purge_policy_takes_the_postgres_batch_size`. The Postgres twin is
`retention_moves_past_more_pinned_sources_than_one_tick_reads`.

**The SQLite list filter helpers keep their own doc comments.** The doc
of `triage_terms` sat above `progress_term`, and `triage_terms` had none.
Each function now has its own doc. No code changes.

**A miss through the SQLite inbox is not final inside the grace window.**
The owner of a slot file answered an op for a run that the file did not
hold yet with a miss. The file kept the miss as applied, and the control
row stayed DONE. So each retry of the relay read the same miss, and a run
that appeared inside the grace window never got the request. Now the relay
puts a miss back to PENDING while the window is open, at most once a
retry. The file runs the op again over a stored miss, and keeps each other
outcome final. After the window, the request fails `target_unknown` as
before. Tests: `a_missed_inbox_row_applies_once_its_run_exists`,
`a_miss_inside_the_grace_window_reaches_a_late_run` and
`a_miss_after_the_grace_window_is_final`. The relay and the inbox exist
only in SQLite slot mode, so Postgres has no twin.

**A SQLite run stores its queue.** A run on SQLite stores the queue of its
start in a `queue_name` column, as on Postgres. The start route, the two
with-start routes, a schedule, its override, a webhook and a connector
binding set it. A successor, a retry, a child, a fork and a rerun keep it,
and `ctx.queue_name()` reports it. An activity call with no queue takes
the declared default queue of the activity. The build and the schedule
store no longer refuse a queue. One driver still drains every queue. Tests:
`queues`, `default_queue_is_honored` and
`a_webhook_queue_and_a_connector_queue_reach_the_run`.

**A SQLite front write keeps the refusal body of the driver.** A front
process, or a request for a file that a sibling drives, sends its write
through the inbox. A refusal crossed as a status and a text only, so the
front lost the `violations` of a signal schema, the flat quota body of a
start and the `409` body of an update with no handler. The wire form now
keeps the fields of each refusal that a route renders with a body of its
own. The front rebuilds the same error, so it answers the body of the
driver. An older build skips the new field and reads the status and the
text. Tests: `a_front_refusal_answers_the_body_of_the_driver_process`,
`each_structured_refusal_crosses_the_wire_with_its_fields` and
`an_older_build_reads_a_structured_refusal_as_its_status_and_text`.
Postgres serves each request in its own process, so it has no such path.

**A single-file SQLite deployment prunes its inbox.** Only the slot and
tenant sweeps pruned the DONE rows of `harvest_fleet_inbox`. The drain
loop of a single control file never did, so its DONE rows and their
applied rows stayed for good. The control loop now prunes through the
helper of the sweep, on the same tick and keep window. Test:
`the_control_loop_prunes_done_rows_and_their_applied_rows`. Postgres has
no inbox, so this has no Postgres twin.

**A SQLite erasure tombstones the inbox copies of a front write.** A front
process sends its start, signal and update through the inbox of the control
database. Each DONE row kept the input or the payload in its op, and the
answer of an update kept its output. The drain named no run for a front
row, so an erasure never found it. A post now names the run of its op, and
the DONE write names the run of the answer. The erasure tombstones the op
and the outcome of each row of the run, and the applied set of the file
keeps the run of each front answer too. A relayed signal loses its payload
in the same way. Each row keeps its delivery id, so a second post still
changes nothing. A row of an older build names no run, and ages out with
the keep window. Tests:
`an_erasure_tombstones_the_inbox_copies_of_a_front_start_and_signal`,
`the_erasure_form_of_a_front_op_keeps_the_op_readable`,
`the_erasure_of_an_update_answer_finds_its_output` and
`an_erasure_tombstones_the_update_output_of_an_applied_front_answer`.
Postgres applies each write on the shard of the run, so it has no such
copy.

**A late DONE write keeps no output of an erased SQLite run.** A drain can
apply an await, hold the outcome, and write DONE after the erase route ran.
The row was still PENDING at the erasure, so the route found no outcome,
and the late write put the output back. The erase route now records each
erased run in `harvest_fleet_inbox_erased`, in the transaction of its
tombstones. Each DONE write checks the record in its own transaction and
tombstones the row before its commit. Both are immediate transactions, so
SQLite runs them in turn, and no order leaves the output. The prune removes
a record after the keep window. A relayed signal that the drain answers
after the erasure loses its payload in the same way. Tests:
`a_done_write_after_an_erasure_holds_no_output_of_the_erased_run` and
`an_erasure_tombstones_the_payload_of_a_relayed_signal`.
Postgres has no inbox, so this has no Postgres twin.

**The SQLite run list serves `order`, `started_after`, `started_before`
and `exec_id_prefix`.** The SQLite `GET /workflows` refused these Postgres
keys with `400`. One parse in `api::list_keys` now reads them for both
backends, so a bad value answers the same `400`. `order=asc` reads the
oldest run first and pages forward. The bound of `started_before` is
inclusive, and `exec_id_prefix` ignores the letter case, as on Postgres.
In slot mode the merge keeps the global order of the request. A new slot
test also covers the stalled list over two slot files. Tests: the
`list_filter_parity` modules of `sqlite_plugin` and `sqlite_plugin_slots`.

**The SQLite run list serves `failure_cause` and `start_source`.** The
SQLite `GET /workflows` refused both keys with `400`. The shared parse now
reads them, so a bad source answers the Postgres `400`. `failure_cause`
matches the search attribute of that name. `start_source=unknown` also
matches a run with no source. As on Postgres, the stalled list ignores
`failure_cause`. Tests: `failure_cause_filters_the_list`,
`start_source_filters_the_list` and
`the_cause_and_source_keys_filter_each_slot_file`.

**The SQLite run list serves `min_history_events` and
`history_bloat_min_events`.** The SQLite `GET /workflows` refused both
keys with `400`. `min_history_events` keeps the runs with at least that
many events, on the list and on the stalled list. `history_bloat_min_events`
lists the live runs by history size, the largest first, and each row adds
`history_event_count`. In slot mode the merge sorts the rows of all files
by size. `api::list_keys::check_discovery_paths` now holds the two
combination rules of both backends. Tests: `history_bloat_lists_the_live_runs_by_size`,
`history_bloat_refuses_what_postgres_refuses`,
`min_history_events_composes_with_state_and_pages`,
`history_bloat_composes_with_the_cause_and_the_other_bound`,
`the_stalled_list_reads_min_history_events_as_a_filter`,
`history_bloat_merges_the_slot_files_by_size` and
`the_discovery_paths_refuse_each_combination`.

**The SQLite run list serves `search_attr`, `search_attr_filter` and
`filter`.** The SQLite `GET /workflows` refused the three keys with
`400`. The shared parse now reads them, and one module,
`sqlite::list_filter`, translates the parsed tests into the new
`FilterExpr` of the SQLite list. The SQLite crate compiles each test to
JSON1 SQL with the Postgres meaning. A `filter` that names a canary
workflow shows its runs, as on Postgres. The keys also filter the
stalled list, the history size list and each slot file.
`api::list_keys::check_filter_anchor` now holds the index rule of both
backends. SQLite refuses an equality on a number of magnitude 2^63 or
more, and more than 64 attribute tests in one request. Tests:
`search_attr_filters_the_list`, `search_attr_filter_compares_and_tests_sets`,
`the_filter_key_keeps_the_precedence_of_postgres`,
`the_filter_key_refuses_what_postgres_refuses`,
`the_attribute_keys_filter_the_stalled_and_the_bloat_lists`,
`a_filter_that_names_a_canary_shows_it`,
`the_attribute_keys_filter_each_slot_file` and
`each_test_keeps_the_rows_of_its_postgres_twin`.

**SQLite serves `GET /admin/shards/health`.** Each Harvest file is one
shard: shard `0` for a single file, each slot and the control file in slot
mode. The report has the Postgres shape and runs the Postgres gates on
each file: schema, worker coverage by queue, the no-live-worker gate on
claimable tasks, scheduler coverage and dead letters. A slot of another
host is `unavailable`. `?candidate_shard=` names a missing shard, as on
Postgres. Tests: `single_shard_ready_state_uses_shard_zero_response_shape`,
`three_slot_rollout_gate_tracks_missing_added_and_stale_worker_coverage`
and `an_undriven_slot_reports_stranded_pending`.

**The SQLite dead-letter routes span every slot file.** In slot mode a
history cap writes its dead letter into the slot file of its run. The
dead-letter routes read the control file only, so they missed it. Each
route now spans the files of its request, as the Postgres route spans the
shards. The list merges the rows newest first, and the aggregate merges
the partial of each file. A slot of another host makes both answers
`partial`. A bulk call and a redrive cap their rows over all files, share
one spread window and honour `shard_id`. The single replay acts in the
file that holds the row. A front sends each of these writes through the
inbox to the driver of the file. Tests: the `dlq_parity` module of
`sqlite_plugin_slots`, and
`a_front_replays_and_discards_the_dead_letters_of_a_driven_slot`.

**A late applied record keeps no update output of an erased SQLite run.**
The drain applies a front update, then records its answer in the applied
set of the file in a second driver command. An erasure of the run could
commit between the two, find no record, and leave the raw output in the
late record. The record now reads the run row in its own transaction. When
an erasure tombstoned the run, the record takes the tombstone in each
payload field. Test:
`a_front_record_after_an_erasure_holds_no_update_output_of_the_run`. The
applied set exists only in SQLite slot mode, so this has no Postgres twin.

**A single-file SQLite erasure tombstones the inbox copies of the run.** A
single-file deployment with a control database opens the inbox, and a
front sends its ops of the control file through it. The erase route found
the inbox only through the fleet of files, so it skipped these rows. The
route now reads the inbox from its own state in each deployment shape.
Test: `a_single_file_erasure_tombstones_the_inbox_copies_of_the_run`.
Postgres has no inbox, so this has no Postgres twin.

**A SQLite front start keeps its queue.** A front sends a start through
the inbox in a wire form of its options. That form had no queue, so a
start with `"queue": "bulk"` ran on `default`. The wire form now carries
each start option. Each conversion names every field, so a new option
does not compile until it crosses the wire. Tests:
`a_front_start_keeps_the_queue_of_its_body` and
`a_front_start_keeps_each_start_option`. Front handles exist only in
SQLite, so this has no Postgres twin.

**SQLite serves `GET /admin/status`.** The report has the Postgres body and
the Postgres verdicts. The shared `status_summary` builder merges three
reads: the shard health report, the dead letters, claimable tasks and
stalled runs of each Harvest file, and the worker registry. A file that
cannot be read, such as a slot of another host, is in `unavailable_shards`
and degrades each block except `shards`.
`HarvestPlugin::with_status_thresholds` now applies on SQLite too. The
workers block lists no outliers, because the SQLite worker registry records
no task statistics (#2948). Tests: the `status_parity` modules of
`sqlite_plugin` and `sqlite_plugin_slots`, and
`admin_status_matches_the_postgres_contract`.

**A SQLite list filter keeps every digit and any `IN` list.** Each value
of an attribute `IN` list was one `OR` branch. A list of about 500 values
passed the SQLite expression depth of 1000, and the list answered `503`.
Each type of value is now one SQL `IN` list, so a list of any length
prepares, as the Postgres array does. Tests:
`a_long_in_list_keeps_the_rows_of_its_postgres_twin`, and
`search_attr_filter_keeps_every_digit_and_long_sets` with its Postgres
twin `workflow_search_attr_predicate_keeps_every_digit_and_long_sets`.

**A SQLite number filter compares a stored integer exactly.** The plugin
turned each number bound into a float before the SQLite crate saw it. So
`amount:gte:100.000000000000000001` listed a run with `amount` 100, and
`n = 9007199254740993.0` missed a run with that integer. `FilterValue`
and the `AttrCmp` bound now carry decimal text. A stored integer of the
`i64` range compares with the exact bound, as Postgres `numeric` does.
JSON1 reads another stored number as the nearest float, so the test
compares it with the nearest float of the bound. The SQLite docs state
that limit. Tests: `a_bound_keeps_every_digit_against_a_stored_integer`,
`a_decimal_reads_its_integer_neighbours_exactly` and the list tests
above.

**The SQLite pinned list names the queue of each run.**
`GET /workers/{worker_id}/pinned` read each run of a driven file, then gave
every row the queue `default`. The start stores the queue of the run, and
the Postgres list reads it. The SQLite listing now reads `queue_name` from
the run, and the pinned row takes it with the stored state. A file from
before the column reads `default`. Test:
`pinned_names_the_queue_of_each_run`. The Postgres handler reads the stored
queue already, so the fix is on SQLite only.

**A SQLite worker names the work of its tenant files.** In a per-tenant
deployment the heartbeat counts the tasks of each open tenant file, but a
tenant file has no shard. `GET /workers/{worker_id}` and its pinned list
read the files of the shards only, so they read the control file and named
no tenant work. The registry row now keeps a `driven_files` list with each
driven file, the tenant files included, and the routes read it. An open of
a control database from an older build adds the column, and an open that
loses the race to add it still starts. Tests:
`a_worker_names_the_work_of_each_tenant_file_it_drives` and
`a_column_add_after_a_stale_check_still_opens_the_registry`. Tenant files
exist only in SQLite, so this has no Postgres twin.

**A SQLite worker that lost a file names none of its work.** A crashed
process keeps its last registry row. A sibling can drive its slot before
the row goes stale, and `GET /workers/{worker_id}` and its pinned list then
named the tasks and runs of the new driver under the crashed worker. The
pinned list also kept runs past their `sticky_until`. A read now keeps a
file of a row only while the worker still drives it. A stale or `Stopped`
worker names none. Under a slot owner the ownership row must name the
owner, the epoch of the file and a live lease. The process of the read
drops another worker's claim on a file that it drives itself. A newer epoch
or heartbeat on another row takes the file. A pinned list past its
`sticky_until` is empty. Tests:
`a_worker_that_lost_its_slot_names_none_of_its_work`,
`a_lapsed_worker_pins_no_run` and the unit tests of `still_driven`.
Postgres attributes a task through its own `worker_id` and
`sticky_worker_id` columns, and a reclaim clears both. So a Postgres row
never names the work of another worker, and Postgres needs no change.


**A SQLite standby waits for the schedule handoff before its slots open.**
At the first boot in slot mode, a standby process could see the lock of
the owner before the owner committed the move of the code schedules. It
then loaded an empty or partial handoff set, and its slots ran a paused
schedule with the code values. The owner now moves the schedules of one
boot in one transaction. The standby reads the control file with a capped
backoff until it holds no code schedule of the slot files, and only then
opens its slot files. A read error keeps it waiting. A slot also refuses to
open while no complete handoff set has loaded. Tests:
`a_standby_waits_for_the_handoff_of_the_code_schedules`,
`the_moves_of_a_boot_commit_together`, `a_failed_move_moves_nothing` and
`a_slot_holds_a_schedule_until_the_handoff_set_loads`. The slot fleet and
its standby exist only in SQLite, so this has no Postgres twin.

**The app shutdown ends the wait of a SQLite standby for the handoff.**
The wait runs in the startup hook, and only the stop of the standby loop
ended it. The app runs that stop in a shutdown hook, after each startup
hook ends. So a SIGTERM during the wait never ended it, and the process
waited for the kill of its orchestrator. The wait now also ends on the
shutdown signal of the app, and the boot fails. Test:
`a_shutdown_ends_the_wait_for_the_schedule_handoff`. The standby exists
only in SQLite, so this has no Postgres twin.

**A handoff of an earlier boot no longer completes a later move.** The
control file kept a mark of a complete handoff across boots. A standby
that read the mark of an earlier boot loaded a handoff set without a row
that the new owner still had to move. Its slot then ran that schedule with
the code values, also when an operator had paused it. The mark is gone.
The handoff is complete only when the control file holds no code schedule
of the slot files, and each move commits atomically. An owner of another
build can keep a row that the standby moves, and the standby then waits
for a restart or a takeover. Test:
`an_earlier_handoff_does_not_complete_a_later_move`. The slot fleet exists
only in SQLite, so this has no Postgres twin.

**An owner with the scheduler off moves the code schedules too.** It moved
none, so a standby with the scheduler on waited with no deadline for a row
that no one moved. The owner now moves the code schedules of the slot files
whatever its scheduler switch. It still registers no schedule. Test:
`an_owner_with_the_scheduler_off_still_moves_the_code_schedules`. The slot
fleet exists only in SQLite, so this has no Postgres twin.

**The pinned list of a SQLite worker no longer uses the host clock of the
worker.** The list was empty when the heartbeat time plus the stale window
was past on the clock of the reader. A worker host whose clock ran behind
then had an empty list, although its detail named its tasks. The pinned
list now ends at the stale time of the detail: the later of the heartbeat
end and the last change of the beat on the clock of the reader. Tests:
`a_slow_host_clock_keeps_the_pinned_runs` and
`a_moving_beat_keeps_the_live_end_ahead`. Postgres compares `sticky_until`
with the database clock on each side, so it needs no change.

**The lapsed worker test follows the stale rule of the SQLite registry.**
`a_lapsed_worker_pins_no_run` read the pinned list of a crashed worker in
its first read of the row. The first read starts the stale window on the
clock of the reader, so the list still pinned the run for one window. The
detail read the worker as healthy in that window too, so the two routes
agreed, and the test was wrong. A first read must not flag a row on its
heartbeat time alone, because the task market reads the same witness. A
new process would then return the claims of a live worker whose host clock
runs behind. The test now waits until the detail reads the worker as stale.
It then asserts an empty task list, an empty pinned list and a run that is
still `RUNNING`. The test host sets a stale window of two heartbeats.
Postgres reads `sticky_until` and the heartbeat on the one database clock,
so a crashed worker lapses there at once, and a live worker never does.
SQLite has no shared clock. Its rule keeps the second guarantee and delays
the first by one window, so Postgres needs no change.

**A front process diagnoses a run from the worker registry.** A process
with `harvest.worker_enabled = false` asked its own driver for the
liveness of the run, and it has none. So it reported an orphan or a
stall for a run whose driver process was healthy. The front now takes
the driver of the file from the worker registry, with the rules of the
`/workers` routes, and reads no breaker phase. Tests:
`a_front_diagnosis_of_a_running_activity_sees_the_live_driver` and
`a_front_diagnosis_of_a_parked_run_matches_the_driver_process`. Postgres
already reads the worker table, so it needs no change.

**A front process lists the stored completion triggers.** The list asked
the driver of the file and answered `503` on a front. It now reads the file
through the reader. Test:
`a_front_lists_the_completion_triggers_of_the_driver_process`. The front
process exists only in SQLite, so this has no Postgres twin.

**A front process serves the other stored reads of the driver process.**
The gate list, the queue and activity holds, the external handoffs, the
batch jobs and the batch preview read the file through the reader. The
replay diagnosis and the replay canary use the replay settings that each
runtime opens with. The archived history keeps the archiver of the app.
Tests: the `a_front_` cases of `sqlite_plugin_processes`. The front process
exists only in SQLite, so this has no Postgres twin.

**A front process reports the driver of the file in its preflight.** The
writer lock, shard availability and worker coverage checks failed on a
front, or passed with no evidence. They now pass only when the worker
registry names a healthy driver of the file. Test:
`a_front_preflight_finds_the_writer_lock_of_the_driver_process`. Postgres
already reads the worker table, so it needs no change.

**A front process no longer reports a retention pass that it never ran.**
`GET /admin/retention` answered the empty status of a pass that never
runs on a front. It now answers no shard. With retention on, it adds
`placed_elsewhere: true`, as a Postgres process with no janitor does. `GET /admin/circuits` names the
worker that holds the breakers in memory. Tests:
`a_front_retention_status_says_that_another_process_runs_it` and
`a_front_circuit_read_names_the_worker_that_drives_the_file`.

**A SQLite slot fleet routes activity tasks by queue.** Each driving
process serves the queues of its `WorkerConfig::queues`, as a Postgres
worker polls only its own queues. The driver of a file claims inline the
tasks of those queues and each session task. Each other activity task goes
through the new task market `harvest_fleet_tasks` on the control database
to a process that serves its queue. The driver applies each result, fenced
by attempt and reclaim count. A claim of a dead claimant returns with a
crash strike, and the last strike waits for a second sweep. Tests: the `remote_tasks`
module of the SQLite integration suite, the `market` tests of the plugin,
and the task market tests of `sqlite_plugin_processes`.

**The canary tests read the SQLite schedule contract.** SQLite now stores
the Postgres probe schedule, which asks for every writable shard. One file
fires it once. A plugin test still expected a refusal. It now stores both
shapes, fires one slot of each and compares the runs. The SQLite canary
keeps its own shape, because that shape starts the probe on the `default`
queue. Tests: `the_single_writer_schedule_opens_on_a_sqlite_runtime` and
`each_probe_shape_fires_once_on_a_sqlite_file`.

**SQLite shard health reads the scheduler switch of each worker.**
`GET /admin/shards/health` counted each live worker as a scheduler. A
worker with `harvest.scheduler_enabled = false` fires no schedule, so the
route reported a ready scheduler while scheduled work stayed unfired.
Each row of `harvest_fleet_workers` now records the switch in a new
`scheduler` column, and the route counts only the rows with the switch
on. A shard with an active schedule and no such row reports
`scheduler_not_running`, as Postgres does. The first open adds the column
to an older table, and a process that loses the add race still starts.
Tests: `a_worker_with_the_scheduler_off_is_no_scheduler_in_shard_health`
and `the_scheduler_column_add_tolerates_a_racing_open`.

**Each SQLite list row carries `start_source`.** A Postgres row of
`GET /workflows` flattens the run, so it carries `start_source`, with
`unknown` for a run with none, and `start_source_ref` only when it is set.
The SQLite rows of the plain list, the slot fan-out list, the stalled list
and the history size list now carry both fields with the same rules. The
SQLite run describe now reads them with the same rules too, so a run with
no source reads `unknown` there and not `null`. Tests:
`each_list_row_carries_the_start_source`,
`the_cause_and_source_keys_filter_each_slot_file` and the Postgres
`history_bloat_min_events_returns_live_executions_sorted_by_size_descending`.

**Each SQLite start path records its start source.** The SQLite store set
`start_source` only for a batch, a fork, a reset, a rerun and a completion
trigger. So a run of the start route, a schedule fire, a child, a
continue-as-new successor and a with-start call read `unknown`, where
Postgres reads `api`, `schedule`, `child`, `continue_as_new`,
`signal_with_start` and `update_with_start`. Each of these paths now
records the Postgres source and reference. A backfill records `backfill`,
a retry keeps the source of the run that it retries, and a held start
keeps the source of its admission. `StartOptions::start_source` names the
source of a caller start, and a front start carries it to the owner of
the file. Tests: the twins in
`start_provenance.rs`, `a_route_start_reads_the_api_source`,
`a_route_start_on_each_slot_file_reads_the_api_source` and
`a_front_start_keeps_each_start_option`.

**The SQLite trigger start paths record their start source.** A webhook
start, a broker connector start, an outbox relay start and a DAG trigger
read `unknown` on SQLite. A webhook or broker signal-with-start read
`signal_with_start`, with the derived key as the reference. Postgres
records `webhook`, `broker`, `outbox` and `schedule`. Each SQLite path now
records the Postgres source and reference. A webhook signal-with-start
names its delivery key. A broker run names the rendered coordinates of its
message, such as `orders:3:91`. A DAG trigger names the DAG schedule id, from
the route and from the MCP tool. `StartOptions::start_source_ref` carries a
caller reference, a held start keeps it, and a front start carries it to the
owner of the file. `SqliteRuntime::signal_with_start_sourced` records the
source of a delegated signal-with-start. Tests:
`a_webhook_start_reads_the_webhook_source`,
`a_webhook_signal_with_start_reads_the_webhook_source`,
`a_connector_start_reads_the_broker_source`,
`a_connector_signal_with_start_reads_the_broker_source`,
`an_outbox_start_reads_the_outbox_source`,
`a_dag_trigger_reads_the_schedule_source` and
`the_mcp_start_tool_triggers_the_dag`. The new Postgres twins are
`webhook_signal_with_start_records_webhook_source`,
`a_broker_signal_with_start_records_broker_provenance`,
`outbox_relay_records_outbox_source` and
`dag_trigger_records_schedule_source_referencing_schedule_id`.

**The stalled list reads `failure_cause` on both backends.** The list
accepts the key, and the plain list and the history size list filter by
it. The Postgres stalled loader left it out, so
`?no_progress_minutes=N&failure_cause=X` listed every stalled run. SQLite
copied that gap. Both stalled paths now apply the key, and Postgres uses
one helper for the three loaders. Tests:
`test_failure_cause_filters_the_stalled_list` and its SQLite twin
`the_stalled_list_reads_failure_cause`.

**A SQLite front process forwards each query to the driver process.** A
query on a front handle sent a command that no driver task reads. So
`GET` and `POST /workflows/{id}/query/{query_name}`, the two workflow-id
query routes, `GET /workflows/{id}/queries` and the agent state read
answered `503` while the driver process was healthy. A query replays the
run with the workflow code of a runtime, so the front now posts it to the
inbox, as a write goes. The answer and each refusal are those of the
driver process. A query writes no applied row, and the front deletes its
row once it reads the answer. An erasure tombstones the args and the
answer of a query row that is still there. A driver now refuses a front op
that its build does not know at once, so a newer front never waits to its
deadline. Tests: `a_front_query_answers_as_the_driver_process`,
`a_front_lists_the_query_names_of_the_driver_process`,
`a_front_query_refusal_answers_as_the_driver_process`,
`a_front_query_round_trips_and_leaves_no_record` and
`a_drain_refuses_a_front_op_of_a_newer_build`.

**A SQLite front process forwards a signal by workflow id.** A front sent
a signal by execution id to the driver process, but a signal by workflow
id answered `503`. So the by-id signal route, the by-key agent answer
routes and an agent send to a live run failed on a front. The front now
posts the signal to the inbox. The driver resolves the key and delivers
the signal in one command, and the answer names the resolved run. An
erasure tombstones the payload in the row. Test:
`a_front_by_id_signal_reaches_the_run_of_the_driver_process`.

**A slow front query no longer holds the writes of a SQLite file.** The
inbox drain ran the replay of each forwarded query inline. Two slow
queries held each later front write of the file past the front deadline,
so a healthy driver answered `503`. The drain now answers a query on a
task of its own, as a query on the driver process runs on its own request
task. Test: `a_slow_front_query_never_holds_a_later_write_of_the_file`.

**A withdrawn front write no longer applies.** A drain read a page of rows
and then applied each one. A front that withdrew a row after the page read
answered that the write never applies, and the drain still applied it. The
drain now claims each front row before the apply, in the new
`claimed_at` column of `harvest_fleet_inbox`. A withdraw leaves a claimed
row, and the front then waits for the answer of the driver. A front with no
answer after that wait answers `503` that says that the write can still
apply. An open adds the column to the table of an older build. Test:
`a_front_write_withdrawn_after_the_page_read_never_applies`.

**A SQLite front refuses a retention run-now.**
`POST /admin/retention/run-now` on a front answered `200` with a succeeded
audit row, but no loop of a front reads the request. It now answers `503`
with a failed audit row, as a Postgres process with no janitor does.
`GET /admin/retention` on a front adds `placed_elsewhere` only when
retention is on, as on Postgres. Tests: `a_front_refuses_a_retention_run_now` and
`a_front_says_placed_elsewhere_only_when_retention_is_on`.

**A SQLite slot fleet routes decisions by queue, and the boot honours
`[harvest.worker] queues`.** A driver decides only the runs of its served
queues. A decision of another run goes to the task market with its history
and its tail seq. A serving process runs the cycle with the core executor
and posts the command batch. The driver applies the batch only on an
unchanged tail, and else publishes a fresh decision. The boot resolves the
queue list and the role pin as on Postgres. An undeclared queue stops the
boot with its name. `GET /admin/config` reports `queues`, `declared_queues`
and `queue_source`. The boot warns when no live worker serves a declared
queue. Tests: the `remote_decisions` module of the SQLite integration suite
and the queue tests of `sqlite_plugin_processes`.

**A SQLite DAG trigger records the `manual_trigger` origin.** On
Postgres, a DAG trigger stamps its run with the DAG schedule and the
`manual_trigger` origin. On SQLite the run named the schedule but had no
origin. So the origin filter of the schedule run history missed the run.
`trigger_dag` now records the origin and no slot, as on Postgres. Test:
`a_trigger_records_the_manual_trigger_origin`.

**A SQLite front forwards the with-start writes and the completion
writes.** A front answered `503` to signal-with-start, update-with-start,
the compensation route, a completion redrive and a completion trigger, and
so did the webhook and connector triggers and `agent::send` with no run.
Each one now goes through the inbox as one generic `write` op. The driver
runs the one copy of the write, so the answer, the effect on the run and
the audit row match the driver process. An update-with-start brings the
handler result back. A trigger keeps its start source and reference. The
op and the answer list the pointers of their payload fields, and an
erasure tombstones them. A driver of an older build refuses an unknown
write kind at once, and names it. A `503` for a file between two drivers
now has `Retry-After`. A front write that is not forwarded has none,
because a retry meets the same front. Tests: the front write tests of
`sqlite_plugin_processes` and the front unit tests.

**A SQLite front forwards the holds and the overrides.** A front answered
`503` to the pause and the resume of a run, a queue and an activity type,
to a legal hold, a fairness weight, a retry-now and a fail-now, and to the
settle and the heartbeat of an external token. It answered `503` to the
throttle and rate-limit overrides, the rate-limit baseline, a forced
breaker, an admission gate and a calendar too. A type-defaults change on a
front left the rows of the control file unchanged. Each one now goes
through the inbox as a `write` op, so the answer and the audit row match
the driver process. A queue or activity hold reaches each file. A front
reads the circuit breakers of the driver through the inbox, so
`GET /admin/circuits` answers the phases of the driver and records no
applied row. A refused external token, gate or fairness weight keeps its
status and body. Tests: the `a_front_*_as_the_driver_process` tests of
`sqlite_plugin_processes`.

**SQLite encodes the run columns under column encoding.** On Postgres,
`encode_payload_columns` encodes the input, the output and the memo of a
run and each signal payload. On SQLite these columns held plain values,
and `set_payload_codecs` logged a warning. Now `set_column_encoding` on the
codecs of a SQLite runtime encodes them at each write site, and each engine
read decodes them. With it off, a value with the shape of an envelope goes
in an identity envelope. An old plain row still reads. The rotation sweep
and its census cover the new columns. The plugin describe and result
routes decode them for an admin under `decode_payloads_on_read`, and
`HarvestSqlite::result` decodes the output. The warning is gone. The
context headers, the task rows, the schedule inputs and the start buffers
stay plain (#2945). Tests: the `payload_codec` suite of the SQLite crate,
`the_sweep_re_encrypts_the_run_columns` and `payload_codec_parity` of
`sqlite_plugin`.

**The SQLite plugin serves the queue coverage, scaling and fairness weight
routes.** `GET /admin/queue-coverage`, `GET /admin/queues/scaling` and the
three `/admin/queues/{queue_name}/fairness` routes keep the Postgres
bodies, status codes and audit rows. The coverage report reads each file
as a shard and the worker registry for the pollers. Each file stores its
own fairness weights, as each Postgres shard does. A run on SQLite takes
no fairness key yet, so the claim reads no weight. Tests: the
`queue_admin_parity` module of the SQLite plugin suite.

**A SQLite front forwards the run and operator writes.** A front process
sends each of these writes to the driver process through the inbox: a
batch reset, a batch start in one file, a tenant file or slot mode, a
batch operation, a reset and its dry run, a fork, a rerun, a DAG patch,
trigger and retry, the MCP `start_{dag}` tool, a triage patch, an erasure
and its trigger target cascade, each schedule write and backfill, and a
retention run-now. The driver renders a refusal, so the status, the body
and the audit row match those of the driver process. A write of many runs
or of no run leaves no inbox row. A run-now with retention off answers
`503` with the summary `no local retention runtime owner` on both
backends. On SQLite it answered `200`. The `worker_coverage` preflight
check credits a queue only to a healthy worker row that serves it, so a
sibling that serves the task market covers its queues. Tests: the
`a_front_*_as_the_driver_process` and
`a_front_preflight_credits_the_queues_that_live_processes_serve` tests of
`sqlite_plugin_processes`, `run_now_with_retention_off_is_a_503` of
`sqlite_plugin` and `retention_run_now_with_retention_off_is_a_503` of
`api_scheduler_integration`.

**SQLite moves a payload over the offload threshold to the payload
store.** On Postgres, with a `PayloadStore`, each payload field over
`payload_offload_threshold` goes to the store, and history keeps a small
reference. On SQLite the store held fan-out writer results only, and the
threshold had no effect. Now the codec function of each append encodes
the event, then offloads each field over the threshold with the shared
`PayloadOffloader`. The trigger `harvest_events_payload_refs_trg` records
one `harvest_payload_refs` row for each reference, a fork and a reset copy
included. Each replay load and each plugin reader inflate the field. The
activity input, activity result, continue-as-new input and fork override
caps count the reference, as on Postgres. A purge and the orphan sweep keep
each referenced blob. Tests: the `payload_offload` module of the SQLite
integration suite and `an_offloaded_payload_blob_is_never_swept`.

**SQLite activates and retires a codec key with the durable key state.**
Each Harvest file now holds `harvest_codec_key_state`, as each Postgres
shard does, and a runtime open adds it to an older file.
`CodecKeyFiles::activate_codec_key` and `CodecKeyFiles::retire_codec_key`
in `autumn_harvest_sqlite::codec_keys` keep the Postgres checks over each
file: the live worker check and its recheck, the staleness window, the
census and its recheck, and the fail-closed answer for a missing, failed
or omitted file. The new backend-neutral `codec_key_state` module holds
these decisions, and the Postgres functions now call it too. Each SQLite
driver tick reads the active key of its file before the sweep. Each row of
the SQLite worker registry advertises the codec capability of its
process, as a Postgres worker row does. Tests: the `codec_keys` module of
the SQLite integration suite, `codec_key_parity` of `sqlite_plugin_slots`
and `the_worker_row_advertises_the_codec_capability`.

**The SQLite plugin serves the build routing routes.** The eight
`/admin/build-routing` routes keep the Postgres bodies, status codes and
audit rows. Each Harvest file stores its policies, ramps, compat pairs and
retired ramp ids, as each Postgres shard does. A run stores the build of
its queue policy in `assigned_build_id`, and describe returns it. A driver
decides and claims only a run that `[harvest.worker] build_id` may run.
With a task market, it publishes each other decision and task with the
builds that may take them. A front forwards each build routing write to
the driver process. The pure policy rules now build without the `db`
feature, so both backends share them. Tests: the `build_routing_parity`
module of the SQLite plugin suite,
`a_driver_of_an_incompatible_build_leaves_the_decision_to_a_compatible_worker`
and `a_front_writes_the_build_routing_as_the_driver_process`.

**SQLite decodes the Vantage run page and MCP `tasks/get`, and shares the
run field decode.** With `decode_payloads_on_read()` and an admin caller,
the Vantage run page decodes the input, the output, the error and each
event, and writes its audit row with the source `ui`. MCP `tasks/get`
decodes the run fields and writes its audit row with the route
`MCP tasks/get`. The two backends now share one decode of the run fields
and one decode of a result. The replay diagnosis and the DAG run graph
read each offloaded payload back before they decode, as on Postgres. The
`codec_keys` suite gains the SQLite twins of the pinned sweep batch and
the stale worker heartbeat. Tests: the `payload_codec_parity` module of
the SQLite plugin suite and the `codec_keys` module of the SQLite
integration suite.

**A refused front write keeps the run that it reached.** A
signal-with-start, an update-with-start and the settle of an external
token name no run before the driver answers. When the driver refused one
of them, the inbox row named no run. So an erasure of the run left the
payload of the row in plaintext until the prune. The driver now reads the
newest run of the key, or the run of the token, after the refusal, and the
answer names it. Test:
`a_refused_keyed_write_keeps_the_run_that_its_key_reached`.

**A front answers the `worker_coverage` check of a driver that serves each
queue.** A driver with no task market and no queue list claims each queue,
but its worker row named only the configured queues. So a front failed the
check on the queue of an activity that the driver passed. The row of such
a driver now names the queue of each activity too. Test:
`a_front_preflight_credits_each_queue_to_a_driver_that_serves_each_queue`.

**A rendered refusal keeps its problem body across the inbox.** A fork, a
rerun, a reset, a DAG retry, a schedule write and a triage patch render
their refusal on the driver. The front kept only the status and the text,
so a quota refusal lost its field errors, its code and its type. The wire
form now keeps the field errors and the problem kind, and the front builds
the same error. Test: `a_rendered_refusal_keeps_the_problem_body_of_the_driver`.

**The SQLite backend honours start idempotency keys.** Each Harvest file
holds a `harvest_start_idempotency` table, and the claim commits with the
start. The start route reads the `Idempotency-Key` header or the
`idempotency_key` body field, with the Postgres checks and the
`started_fresh` and `deduplicated` flags. In slot mode a keyed start with
no workflow id goes to the file of its key. A front sends the key with the
start, MCP task creates and triggers pass theirs, and the driver sweeps
expired claims each tick. A `Starts` connector binding in the default
`BrokerCoordinates` mode now builds on SQLite. Tests: the
`start_idempotency` module of the SQLite integration suite, the
`start_idempotency_parity` module of the SQLite plugin suite,
`a_broker_coordinates_redelivery_on_another_process_starts_one_run` and
`a_front_keyed_start_dedups_on_the_driver_process`.

**SQLite encodes the activity task columns.** With column encoding on, an
activity task holds its input and its checkpoint in the column form, as
the Postgres task row does. The attempt log holds the output of each
successful attempt in that form, and an external handoff holds its input
in that form. The worker and the task market decode the input and the
checkpoint after the claim. A cell that does not decode fails the attempt
with `PayloadDecodeFailed`, and the body never runs. The stack decodes
the input and the checkpoint of each pending activity under the read-path
gate and writes its audit row, as on Postgres. The rotation sweep and the
census cover the new columns, and an erasure still tombstones them. Tests:
the `activity_codec_columns` module of the SQLite integration suite and
the stack tests of the `payload_codec_parity` module of the SQLite plugin
suite.

**An external task token of a slot-file run settles in slot mode.** The
token routes read the control file only. So `/complete`, `/fail` and
`/heartbeat` answered `404` for a run in a slot file, on the driver and
through a front. Postgres finds a token on the shard of its run. A
workflow now mints the token of an external activity on the shard of its
run, as an execution id carries it. A token route reads the slot that the
token names, then the control file. A token of an older build then reads
each other slot file. A front forwards the settle to the driver of that
file. A single-file deployment reads its one file, so an older token
still settles. Tests: the `external_token_parity` module of the slot
suite, `a_front_settles_the_token_of_a_run_in_a_slot_file`,
`a_refused_front_settle_keeps_its_run_on_the_inbox_row` and
`a_refused_front_signal_with_start_keeps_its_run_on_the_inbox_row`.

**Slot mode places a child on another slot file.** A `Distributed`,
`Shard` or `ResidencyKey` child now resolves through the router of the
parent file, as on a Postgres worker. Before, it failed with the `Config`
refusal of a context with no router. A child of another slot gets one row
of `harvest_cross_shard_children` in the parent file, and the parent
transaction writes nothing else. The relay creates the child in the file
of its slot, through its driver or the inbox. It pulls the terminal back,
and moves a race-loser cancel and a parent-close cascade over the
boundary. A runtime with no fleet fails the cycle closed and waits, as a
Postgres worker with no pool for the target shard does. Tests: the
`children` module of `sqlite_plugin_slots` and
`a_child_of_another_slot_writes_only_its_row_to_the_parent_file`. An
erasure of the parent names each child that still has a row as a failure,
as a Postgres erasure with no pool does. Test:
`an_erasure_names_a_child_in_another_slot_file_as_a_failure`.

**SQLite encodes the buffered start, schedule, batch job and header
columns.** With column encoding on, the context headers of a run, a
schedule input, a schedule override input, a batch signal job payload and
the debounce, throttle and batch buffers hold envelopes, as on Postgres. A
batch holds one envelope per element, and start options hold one under
`memo` and one under `context_headers`. The engine decodes each cell
before a run starts or a signal goes out. A held start that does not
decode moves back by 30 seconds and starts no run, as on Postgres. A run
whose stored input or headers do not decode fails with no retry, and its
body never runs. A schedule input that does not decode no longer fails the
pass, and its slot stays due. The history exports decode the stored
headers under the read-path gate. The rotation sweep and the census cover
the new columns, and an erasure still clears the headers. Tests: the
`buffered_codec_columns` module of the SQLite integration suite and
`a_history_export_leaves_out_headers_that_it_cannot_decode` of the SQLite
plugin suite.

**A type-defaults change and each pacing write reach every slot file.**
In slot mode the SLA recompute and the activity cap rewrite moved the
rows of the control file only, and named each slot as an unavailable
shard. A rate-limit baseline, the activity rate-limit override and the
start throttle override wrote the control file only. Postgres writes
every shard for each of them. Each write now goes through the fan-out of
the other admin writes, on the driver and through a front. A type-defaults
job opens no missing slot file. A baseline and a set create one, and a
clear skips it. A file that fails is an unavailable shard of a
type-defaults report. A baseline that misses a file answers `503`. An
override that misses a file answers the Postgres `207` with
`shard_errors`, or `503` when no file takes it. Both backends build that
answer with one helper. Tests: the
`admin_write_parity` module of the slot suite,
`a_front_type_default_change_reaches_every_slot_file` and
`a_front_pacing_write_reaches_every_slot_file`.

**The SQLite plugin ships the live workers of a key activation.**
`CodecKeyFiles::activate_codec_key` takes a `LiveWorkers` source, and the
plugin shipped none. An embedder had to read the worker registry and leave
out each stopped or stale worker itself. The plugin now installs
`RegistryLiveWorkers` as an app extension once its worker registry opens.
It reads the registry on each pass of the activation. The new shared rule
`codec_key_state::is_live_worker` keeps a row as the Postgres liveness
query does: the status is not `Stopped`, and the heartbeat is at most twice
the heartbeat interval old. Tests: `the_shipped_source_skips_a_stale_and_a_stopped_worker`
and `activation_ignores_a_worker_whose_heartbeat_is_stale` in the
`codec_key_parity` module of the slot suite.

**Each calendar write reaches every slot file.** In slot mode a calendar
create, a date replace and a delete wrote the control file only. A slot
schedule reads the calendars of its own file, and an unknown calendar
excludes nothing. So a slot schedule fired on its excluded dates. Each
write now goes through the fan-out of the other admin writes, on the
driver and through a front, as each Postgres calendar write reaches every
shard. A create opens a missing slot file. A replace reads each file
first and answers `404` before it writes when one file lacks the
calendar. A file that fails a write answers `503`, and a retry converges.
A create that misses a file answers `503` too. The Postgres create
answered `201` when one shard took it and another failed, so a schedule
on the failed shard excluded nothing. It now answers `503` too. Tests: `each_calendar_write_reaches_every_slot_file`
and `a_front_calendar_write_reaches_every_slot_file`.

**The slot doc names a baseline set before the fan-out.** Before the
pacing fan-out, a slot-mode rate-limit baseline went to the control file
only. The fan-out copies no stored row, and a baseline has no TTL. So
each slot file keeps the declared limit until an operator posts the
baseline again. The slot doc now says so, as it does for an older
calendar. An older override expires with its TTL. Test:
`the_slot_doc_tells_an_operator_to_post_an_older_baseline_again`.

**A slot file moves to the host that takes its slot over.** In slot mode
with `[database.fleet.ownership]`, a slot Harvest file had no replica. A
host that took a lapsed range over started from its own copy of each
file, or from none. The slot fleet now installs its replication from
`HarvestPlugin::sqlite_tenant_replica` or from `[replication]`, under the
root suffix `fleets/harvest`. Each slot file ships under the epoch of its
slot. With `[database.fleet] restore_missing`, the new owner restores a
missing file at its first open, and the wake sweep opens an owned slot
with due work. A host that lost the range commits nothing and ships
nothing. A broker connector, a webhook or an MCP tool start on a slot of
another host goes through the control inbox, and the owner applies it.
A takeover loses up to `rpo_secs` of acknowledged writes, and Postgres
loses none. Without a replica the boot warns, and it refuses nothing.
The control Harvest file does not move across hosts yet. Tests: the
`sqlite_plugin_fleet_takeover` suite.

**Each slot file and tenant file reads the gates of the control file.**
In slot mode the admission gate routes wrote the control file only, and
each start read the gates of its own file. So a gate did not block a start
whose run landed in a slot file. Tenant mode had the same gap for a gate of
the control route. Postgres keeps its gates in one store on the default
shard, and every producer reads it. Each slot file and tenant file now
reads the gates of the control file through `FileGateStore`, beside its
own gates. No gate is copied into a file. A slot file matches a `shard_id`
gate with its slot. A store that does not answer fails closed as on
Postgres: a fresh start is refused with the sentinel gate, a schedule fire
stays due, and a throttle fire, a completion trigger and its relay match
the gates of the last good read of the store.
Tests: the `gate_parity` module of the slot suite,
`a_front_gate_blocks_a_front_start_in_a_slot_file`,
`a_control_gate_blocks_a_start_in_each_tenant_file`, and the gate store
tests of the SQLite admission and completion trigger suites.

**The fairness weight writes use the shared fan-out.** The weight set and
clear routes had their own loop over the files. They now run on
`write_every_file`, as the other admin writes do. The answers do not
change. Test: `a_weight_write_that_misses_a_slot_file_is_partial`.

**One undecodable codec cell no longer stalls a whole read.** A slot
standby read the schedule handoff with identity codecs only. An encoded
override input then failed each read, and the slot files never opened.
The standby now reads with the codecs of the app. The remote task publish
decoded the headers of each run inside one transaction. One run whose
headers did not decode rolled the whole pass back. That cell now fails
the attempt of its own task with `PayloadDecodeFailed`, as on Postgres.
The dispatcher list of the external handoffs failed on one input that did
not decode. That input now keeps its stored envelope, with a warning. The
slot token probe reads the stored handoff, so such a token settles. The
Postgres paths decode per task and read no handoff input, so they needed
no change. Tests: `a_standby_decodes_an_encoded_override_input`,
`a_remote_task_whose_headers_do_not_decode_fails_only_its_attempt`,
`a_handoff_input_that_does_not_decode_keeps_the_dispatcher_list_whole` and
`a_token_whose_input_does_not_decode_still_settles_in_slot_mode`.

**One process keeps one set of circuit breakers in slot mode.** Each
SQLite runtime built its own breaker registry. So a force through the
admin route held the control file only, and a trip in one slot file did
not show on the read route. A Postgres worker process keeps one registry
for all of its shards. The control file and each slot file of one process
now share one registry through `SqliteRuntime::share_circuit_breakers`. A
slot file that opens later takes it too. A force and a trip stay in the
memory of one process, as on Postgres. Tests: the `circuit_parity` module
of the slot suite,
`a_front_force_holds_an_activity_in_a_slot_file_of_the_driver_process`
and the shared registry tests of the SQLite circuit breaker suite.

**The slot fan-out writes have failure-path tests.** One slot file
refuses a pacing override, and the answer is the Postgres `207` that names
its shard. One slot file refuses a run-defaults recompute, and the report
names it as an unavailable shard. One slot file that cannot open fails a
calendar create with `503`. Tests: the `fanout_failure_parity` module of
the slot suite.

**Vantage serves the schedule, DAG, timeline and dead-letter pages on
SQLite.** The SQLite plugin served only the run list and the run page.
It now serves the schedule list with its filters, bulk actions, pause,
resume, delete, trigger-now and preview, the DAG list, detail and retry
flow, the run timeline, and the dead-letter list and summary. The run page
has the cancel, terminate, pause, resume and signal forms. Each page
renders with the Postgres render function. A form post passes the
same-origin check, the mutation gate and the admin gates of the Postgres
router. Tests: the `ui_parity` suites of `sqlite_plugin` and
`sqlite_plugin_slots`.

**A gate store that stops answering keeps its last gates.** A throttle
fire, a completion trigger start and its outbox relay go on when the
control file does not answer. They matched the gates of their own file
only, so a fleet gate of the control file did not bind them. A Postgres
replica matches the gates of its last good cache load in that case.
`FileGateStore` now keeps the gates of its last good read, and
`GateStore::last_gates` returns them. These producers match those gates
when a read fails. A store that never answered has no last read, as a
Postgres cache that never loaded is empty. Tests:
`an_unread_gate_store_holds_a_throttle_fire_with_its_last_gates`,
`a_gate_store_that_never_answered_lets_a_throttle_fire_go_on`,
`an_unread_gate_store_blocks_the_target_start_with_its_last_gates` and
`an_unread_gate_store_blocks_a_relayed_start_with_its_last_gates`.

**SQLite: a queue gate matches the real task queue of each run.** The
SQLite gate check passed the queue `default` for every new run. So a gate
on `billing` never refused a start on `billing`, and a gate on `default`
refused a start on every queue. Each producer now passes the queue of its
run, as Postgres resolves it. A start, a signal-with-start, an
update-with-start and a held start take the queue of the call. A rerun and
a fork take the queue of the source. A schedule slot, a manual trigger and
a backfill slot take the queue of the schedule. A DAG trigger takes the
declared queue of the DAG. A completion trigger and its outbox relay take
the queue of the trigger, else the queue of the schedule of the target
type. A completion trigger target now runs on that queue too, and the
outbox row keeps the queue of its trigger. The fail-closed modes of an
unread gate store do not change. Tests:
`a_queue_gate_matches_the_queue_of_the_start`,
`each_producer_matches_the_queue_of_its_run`,
`the_schedule_producers_match_the_queue_of_the_schedule`,
`a_dag_trigger_matches_the_queue_of_the_dag`,
`a_queue_gate_matches_the_queue_of_the_target`,
`the_relay_blocks_on_a_gate_of_the_real_queue`,
`a_deferred_start_keeps_the_queue_of_its_trigger`,
`a_queue_gate_matches_the_queue_of_a_slot_file_start` and
`a_front_queue_gate_matches_the_queue_of_a_front_start`.

**SQLite: a DAG schedule and a slot-mode trigger read the right queue.**
The SQLite schedule row of an on-demand DAG stored the queue `default`.
The Postgres row takes the declared queue of the DAG. So after an operator
cadence, a slot and a backfill slot of the DAG faced the gates of
`default`, and a trigger of the same DAG faced the gates of its declared
queue. The row now takes the declared queue, and the next trigger or
override rewrites a stored row. In slot mode, a completion trigger with no
queue read the schedule of its target in its own file only. Slot mode keeps
each workflow schedule in the default slot file. So a trigger of another
slot took `default`, passed a gate on the real queue and ran on `default`.
The trigger and its outbox relay now read that file through the fleet
probe, as Postgres reads the default shard. Tests:
`an_operator_cadence_on_a_dag_keeps_the_queue_of_the_dag`,
`a_slot_file_reads_the_schedule_queue_of_the_default_slot` and
`the_relay_of_a_slot_file_reads_the_queue_of_the_default_slot`.

**A converged schedule upsert writes nothing on SQLite.** Postgres
registration compares the decoded schedule input and skips a write that
changes nothing. The SQLite upsert encoded the input on each call. So each
registration rewrote the row, and an upsert failed while the encoder was
down. The rule now lives in one place, `PayloadCodecs::stored_column_holds`.
Postgres registration and the SQLite upsert both call it. A stored cell that
holds its input keeps its bytes, and an unchanged row commits no write. A
`PATCH` without an input keeps the stored envelope on both backends. The
shared rule also counts a default codec that encrypts, so a row in clear
becomes ciphertext at the next registration on Postgres too. Tests:
`a_schedule_input_is_ciphertext_and_a_second_registration_writes_nothing`,
`a_converged_schedule_registers_again_while_the_encoder_is_down`,
`a_schedule_input_stored_in_clear_becomes_ciphertext_at_the_next_registration`,
`a_schedule_patch_encodes_a_new_input_and_keeps_a_stored_one` and
`stored_input_in_clear_reads_as_drift_under_an_encrypting_default_codec`.

**Vantage serves the workers page on SQLite.** `ui/workers` answered
`501`. It now reads the worker registry of the control database and renders
the Postgres page: the fleet banner, the filters, the stale flag and the
paused queue banner. The banner reads the holds of each file. The Postgres
handler and the SQLite handler call one shared page builder. The SQLite run
list links to the workers page, as the Postgres navigation does. The gates
page `ui/admin/gates` now serves too. Its lift form lifts a gate, writes the
Postgres audit row and goes back to the list. `ui/assets/live.js` serves the
live refresh script. The run history and backfill pages of a schedule serve
too, with the shared Postgres page builders. The backfill form runs the
backfill of the JSON route and writes its audit rows with the source `ui`.
The run page now serves the reset, update and agent answer forms. The answer
form goes through the checks of the answer routes, and only an admin sees
it. The build routing page serves too, with its set policy, declare,
revoke and retire forms. Each form writes every file and the Postgres audit
row with the source `ui`. The two backends share the page builder, the form
parsers and the redirects. Tests: the workers, gate, live script, schedule
drill-down, run form and build routing tests of the `ui_parity` suite of
`sqlite_plugin`.

**A guard keeps each Vantage page served on SQLite.**
`every_postgres_vantage_route_is_served_or_backed_by_a_listed_route_gap`
reads the routes of the Postgres Vantage router and probes each one on
SQLite. A route that answers `501` or `405` fails the guard, unless
`ROUTE_GAPS` lists the JSON route behind the page. The guard derives its
exceptions from `ROUTE_GAPS`, so it adds no gap list.
`every_vantage_route_names_a_postgres_backing_route` checks that each
Postgres page names a real JSON route.

**SQLite twins of the Postgres codec failure tests.** The Postgres tests in
`codec_column_coverage_tests.rs` for the buffered starts, the batch jobs,
the schedules, a rerun and the copied run rows now have SQLite twins. Two
twins
found defects, and both are fixed. A full batch whose flush does not decode
kept its `max_wait` deadline on SQLite. Its fire now moves in to 30 seconds,
as on Postgres. A successor, a retry, a reset and a fork copied a clear
legacy memo in clear on SQLite. The copy now calls the Postgres rule,
`PayloadCodecs::recode_column_for_copy`, through the SQL function
`harvest_recode_column`. So a clear memo is encoded, and an encoded memo is
wrapped once. Tests:
`a_flush_that_cannot_decode_gets_a_short_deadline_and_keeps_its_elements`,
`a_successor_of_a_legacy_row_encodes_its_memo`,
`a_reset_fork_of_a_legacy_row_encodes_input_and_memo` and
`a_fork_of_a_legacy_row_encodes_input_and_memo`. The other twins guard the
existing behaviour.

The SQLite stack judges the decoded input and checkpoint of a pending
activity with the caps of its activity, as the Postgres stack does. A
declared cap raised neither one before. Both backends now resolve a cap
through `raised_payload_cap`. Test:
`the_stack_judges_the_input_and_the_checkpoint_with_the_caps_of_the_activity`.

A SQLite session acquire whose input does not decode failed the drive with
a corrupt error. It now fails the run with
`session-acquire task input is not a valid SessionId`, as on Postgres. Both
backends read the input through `autumn_harvest::sessions::session_id_of_input`.
Test: `an_acquire_input_that_does_not_decode_fails_the_run`.

A run that fails because its cells do not decode writes no dead letter on
Postgres. SQLite already did the same, and two twins now hold it:
`a_run_whose_headers_cannot_decode_writes_no_dead_letter` and
`a_workflow_whose_headers_cannot_decode_writes_no_dead_letter`.

A decode failure on SQLite counted toward a circuit breaker trip. Postgres
cancels the breaker call, because the body never reaches the downstream.
SQLite now does the same. Twins: `a_decode_failure_does_not_trip_the_breaker`
on each backend.

SQLite recorded no `harvest.activity.failed`. Each attempt on both backends
now records through `telemetry::emit_activity_attempt`. A decode failure
sets `non_retryable` from the retry decision, and a body failure from its
payload, as on Postgres. A breaker short circuit and a timed out attempt
count too. The SQLite attempt metrics now carry the worker build label.
Tests: `a_decode_failure_records_the_failed_counter_as_retryable`,
`a_decode_failure_the_policy_skips_is_counted_as_non_retryable` and
`a_failed_attempt_records_the_failed_counter`.

The rows of the SQLite task market held the heartbeat, the result, the
input, the history and the context headers of remote work in clear. They
now hold the same envelopes as the file of the run. The new module
`autumn_harvest_sqlite::remote_wire` seals and opens each wire type. Only a
serving process opens a payload, in memory. Do not retire a codec key while
the market holds a row sealed under it. Tests:
`a_published_remote_task_holds_ciphertext_and_the_body_reads_plaintext`,
`a_remote_heartbeat_and_result_are_ciphertext_on_the_wire`,
`a_published_decision_holds_ciphertext_input_history_and_headers`,
`a_remote_verdict_carries_ciphertext_commands` and
`the_market_row_of_an_encrypted_run_holds_no_plaintext`.

A close of a SQLite run left its remote tasks `RUNNING`. A late result or
heartbeat then wrote to a closed or erased run, and a market decision of a
closed run stayed. Each close now fails the remote tasks of its run in the
same transaction, as Postgres fails the open tasks of a closed run. The
fence of a remote result, heartbeat and return also requires a live run. A
decision of a closed or erased run waits no more. The market table gains an
`exec_id` column. The erase route deletes the market rows of each erased
run, and a driver syncs at its first pass, so an orphan row goes. Tests:
`a_remote_result_after_terminate_changes_nothing`,
`a_remote_heartbeat_after_terminate_changes_nothing`,
`a_remote_result_after_erase_restores_no_payload`,
`a_closed_run_forgets_its_outstanding_decision`,
`erasing_a_run_deletes_its_market_rows`,
`a_restarted_driver_deletes_its_settled_orphan_rows` and the Postgres twin
`a_late_activity_completion_after_terminate_changes_nothing`.

**A gate binds the slot files of every host.** With
`[database.fleet.ownership]` each host drives the control file of its own
volume. A gate lived in that control file, so it bound the slot files of
one host only, and each host listed its own gates. Postgres keeps one gate
store on the default shard. A fleet app with a control database file now
keeps its gates in `harvest_fleet_admission_gates` on the control
database, which every host shares. `FleetGateStore` creates, lifts and
lists them with the rules of a Harvest file. Each slot file, tenant file
and control file reads it beside its own gates. So a gate binds the files
of every host, each host lists one gate set with one id for each gate, and
a host that is down reads the gate at its boot. A create or a lift that the
control database refuses answers `503`, and no host applies it. A retry
applies it once. A store that does not answer keeps the fail-closed modes
of each producer. At its open, the control file moves the gates of an older
build to the control database with their ids. A fleet with no control
database file keeps its gates in the control file.

**A trigger reads the schedule queue of a default slot of another host.**
With ownership on, a completion trigger with no queue on another host than
the owner of the default slot took `default`. It could not read the schedule
of its target in that slot file. Postgres reads the default shard. The slot
probe now sends that read through the control inbox to the owner, which
answers from a reader of the file, with a bound of two seconds. An owner
that does not answer is a lookup error, so the trigger takes `default`, as
the Postgres lookup does. Tests: the `gates` module of
`sqlite_plugin_fleet_takeover`, and the control database tests of the SQLite
admission suite.

A trigger on a current-thread runtime took `default` for each read of a
default slot of another host. The read needed the multi-thread runtime.
It now runs on a thread of its own there, so each runtime flavor reads the
schedule queue. A read with no answer blocked the slot driver for two
seconds at each trigger. The probe now asks no other host for ten seconds
after such a read, and each trigger in that window takes `default` at
once. The move of the gates of many hosts can pass `MAX_ACTIVE_GATES`. It
keeps each gate, logs a warning with the count, and a create answers `429`
until an operator lifts gates under the cap. Tests:
`a_remote_read_with_no_answer_is_not_repeated_in_its_backoff`,
`a_remote_read_with_an_answer_is_asked_at_each_trigger`,
`a_trigger_on_a_current_thread_runtime_reads_the_schedule_queue_of_another_host`
and `a_move_over_the_cap_keeps_each_gate_and_refuses_a_create`.

The claim lifecycle of the SQLite task market had four gaps. A drained
process kept its market claims and its row went `Stopped` while a body
still ran, so the sweep could return a live claim. A failed post dropped
its result, and the run then waited forever. A remote task in the market
had no deadline check, and it lost its start deadline. A full page of
tasks of a saturated concurrency key hid each later task from the publish.
A drain now stops the market claims and gives back each claim in flight at
its deadline, with no crash strike. A post runs again until the claim
settles. The sync times out a remote task past a deadline, with the rule
of the inline claim, and a late claim runs no body. The publish reads its
candidates page after page. Postgres needed no change. Tests:
`a_draining_worker_claims_no_market_task`,
`a_drain_deadline_releases_a_market_claim_without_a_strike`,
`a_failed_post_is_retried_until_the_claim_settles`,
`a_claim_past_its_start_deadline_runs_no_body`,
`an_unclaimed_remote_task_times_out_at_its_schedule_to_close`,
`an_unclaimed_remote_task_times_out_at_its_schedule_to_start`,
`a_late_claim_past_schedule_to_start_runs_no_body` and
`a_concurrency_blocked_head_does_not_starve_later_remote_tasks`.

**SQLite codec twins and the activity dead letter.** Each Postgres test in
`codec_column_coverage_tests.rs` now has a SQLite twin, apart from
`a_reset_without_a_registry_copies_the_stored_bytes`: a SQLite runtime
always holds its registry. The twins found four defects, now fixed to
match Postgres. A replay of an `activity` dead letter deleted the row and
put nothing back on the queue. It now requeues the pending activity of the
name, through the new shared `dlq_model` rules that Postgres uses too.
`SqliteRuntime::dead_letter` writes a dead letter of any task type. A
heartbeat checkpoint that failed to encode was lost. The next poll now
writes it again. A schedule override input that did not decode failed
each upsert, so it could fail the open of the app. It now holds back its
own schedule only. A patch that sets a new input and a clear now need no
old key. `HarvestPlugin` gets `payload_codec_key`,
`active_payload_codec_key` and `encode_payload_columns`. Tests:
`a_dead_letter_input_is_ciphertext_and_replay_requeues_plaintext`,
`a_checkpoint_that_fails_to_encode_is_retried_on_the_next_flush`,
`an_override_input_that_cannot_decode_holds_back_its_own_schedule_only`
and `the_outbox_leaves_a_signal_pending_while_the_codec_fails`.

The SQLite runtime records the metrics of each race loser. An activity
that loses a race records one failed attempt with the error type `Error`,
and `harvest.activity.failed` counts it as non-retryable. A child that
loses a race records its `cancelled` terminal. Both backends now record
them through the shared `telemetry::emit_race_loser_metrics`, after the
commit of the cancel. The SQLite runtime also records
`harvest.workflow.continue_as_new` and `harvest.workflow.retries`. The
gauge `harvest.admission.gates_active` now has a SQLite source. A create
and a lift of a file or of `FleetGateStore` record it, and each pass
refreshes it at most once a second. `FleetGateStore::with_metrics` sets its
recorder, and the plugin gives it the engine recorder. Tests:
`a_race_loser_activity_records_a_failed_attempt`,
`a_race_loser_child_records_its_cancelled_terminal`,
`a_continue_as_new_records_its_counter_once`,
`a_scheduled_workflow_retry_records_its_counter_once` and the
`gates_active` module.

The gate store of a SQLite fleet now opens the control database file that
the pool of the app opened, as SQLite decoded its URL. Before, the plugin
parsed the URL again. A percent escape such as `control%2Edb` then gave
one host a gate table of its own, so a gate bound that host only. The
`localhost` authority failed the boot. An in-memory control database keeps
its gates in the control file, because no other process can open it. A
fleet of many hosts needs `database.fleet`, which takes a file-backed SQLite
control database only. A SQLite build opens no Postgres control database.
Tests: `a_percent_encoded_control_url_shares_the_gates_of_the_fleet`,
`a_localhost_control_uri_shares_the_gates_of_the_fleet`,
`the_control_file_is_the_file_of_the_pool_in_each_spelling`,
`an_in_memory_control_database_has_no_control_file` and
`a_fleet_refuses_a_control_database_that_is_not_a_sqlite_file`.

The replay of a SQLite `activity` dead letter now follows the Postgres
replay in two more ways. A spread replay makes each requeued task due at
its slot, and the slot is its `scheduled_at` anchor. Before, each task was
due at once. An input that does not decode goes to the new task row as it
is, and no codec sees it. Before, the insert ran it through the encoder,
so a codec that was down refused the replay. A SQLite activity also tries
an unsaved heartbeat checkpoint again each second, on the shared
`heartbeat::FLUSH_INTERVAL`. Before, only the next poll of the body tried
it. Tests: `a_spread_replay_holds_the_requeued_activity_until_its_slot`,
`a_replay_requeues_an_undecodable_input_while_the_key_service_is_down` and
`a_kept_checkpoint_is_retried_while_the_body_waits`.

**Remote attempts keep the gates and the effects of an inline attempt.**
The task market of a slot fleet ran remote work with fewer gates than
the inline claim. The publish took the rate token, so spent tokens piled
up and tasks burst when a worker came back. A pause, a cost hold, a
`requires` expression or a compat change after the publish did not hold
a task. A remote body ran with no circuit breaker, no LLM budget, no
ledger rows and no tenant scope. Now the serving process checks its
labels, its cost hold and its breakers at the claim. The file of the task
admits each start in one transaction, against its pauses, its compat
pairs, its deadlines and its rate limit. The admission takes the token,
and a held task goes back with no attempt spent. The result carries the
LLM calls of the body, and the body runs in the scope of its slot. Each
sync refreshes the builds of a waiting row. The force routes reach the
breakers of the serving process. Tests:
`remote_rate_limited_tasks_never_burst_after_a_worker_outage`,
`a_cost_hold_on_the_serving_worker_holds_a_remote_deferrable_activity`,
`a_remote_activity_with_requires_waits_for_a_capable_worker`,
`a_forced_open_breaker_stops_remote_calls`,
`remote_failures_open_the_breaker`,
`a_queue_pause_after_publication_holds_the_unclaimed_remote_task`,
`an_activity_pause_after_publication_holds_it`,
`a_compat_pair_added_after_publication_lets_the_new_build_claim`,
`a_revoked_pair_stops_the_old_snapshot`,
`a_remote_llm_step_sees_the_run_budget`,
`a_remote_llm_step_writes_its_ledger_rows`,
`a_remote_activity_sees_its_source_slot_tenant`,
`the_admission_takes_the_rate_token_and_the_publish_takes_none` and
`a_claim_runs_no_body_before_its_admission`.

**A remote decision needs no registration on the driver.** A driver of an
older build settled a remote verdict with its own registry. It ran the
body of a local activity itself, or failed when it did not register it.
An activity that only the decider registers stayed unfrozen, so the
market never took it. The decider of the market had no router, so a
`Distributed` child failed. An idle run published the same decision on
each drive, and a timer of a verdict counted from the publish. Now the
decider runs each local activity of the cycle and resolves the defaults
of each new activity. The verdict carries both, and the driver appends
them. The decider takes the router and the occupancy probe of the fleet.
The settle anchors at the clock of the driver. A verdict that appends
nothing parks the run until a signal, a due timer or a cancel arrives.
A child type and a session of an incompatible run still need the driver.
Tests: `a_remote_local_activity_runs_on_the_decider_and_its_outcome_settles`,
`an_activity_only_the_decider_registers_is_published_and_runs`,
`an_idle_remote_decided_workflow_publishes_at_most_one_decision_until_a_signal_arrives`,
`a_timer_scheduled_after_a_queue_wait_fires_at_its_full_duration`,
`a_remote_decision_with_distributed_child_placement_starts_the_child` and
`a_driver_of_an_incompatible_build_leaves_the_decision_to_a_compatible_worker`.

**SQLite records the signal, update, query and unfinished-handler
metrics.** The SQLite runtime recorded no `harvest.signal.received`, no
`harvest.update.*` counter or duration, no `harvest.query.duration` and
no `harvest.workflow.unfinished_handlers`. Postgres records each one. Now
a drive records each signal that its cycle commits into a history. An
update records its admission, its result and its duration after the
commit of its admission. A validator refusal records
`harvest.update.rejected`. A body that runs an admitted update records the
result after the commit of its cycle. Each query records the time of its
handler. A cycle that ends a run with an admitted update and no result
records `harvest.workflow.unfinished_handlers`. The rules of the update
results, the query status and the unfinished count moved to
`autumn_harvest::telemetry`, and both backends call them. Tests:
`each_delivered_signal_records_signal_received_once`,
`an_update_records_admitted_and_its_result`,
`a_rejected_update_records_rejected_only`,
`an_update_with_start_records_admitted_once`,
`an_update_with_start_attach_records_admitted_once`,
`update_completed_metric_fires_on_the_suspend_path`,
`a_query_records_query_completed`,
`workflow_completed_with_unfinished_updates_emits_metric` and
`a_run_with_resolved_updates_records_no_unfinished_handler`.

**SQLite records the pause, trigger and throttle metrics.** SQLite
recorded no `harvest.workflow.paused`, no `harvest.workflow.pause_duration`,
no `harvest_activity_pause_actions_total`, no
`harvest.schedule.manual_trigger`, no `harvest.schedule.fire_attempts`, no
`harvest.workflow.start_throttled` and no `harvest.rate_limit.throttled`.
Postgres records each one. Now a pause or a resume that changes a run
records its metric after the commit, and so does an automatic resume. The
plugin activity pause routes record each hold change. Each manual trigger
records its Postgres outcome. Each fire of a due slot records a `claimed`
attempt. Each held start records a throttled start, and each claim that
waits for a rate token records a throttle. The pause gates, the
unregistered activity bucket and the outcome names moved to
`autumn_harvest::telemetry`, and both backends use them. SQLite still
records no rate-limit gauge, because it has no bucket sampler. Tests:
`a_pause_and_a_resume_record_their_metrics_once`,
`an_auto_resume_records_the_pause_duration`,
`a_manual_trigger_records_its_outcome`,
`a_held_and_an_exhausted_trigger_record_their_outcomes`,
`a_due_slot_records_one_claimed_fire_attempt`,
`a_held_slot_records_a_throttled_start`,
`a_held_start_records_a_throttled_start`,
`a_task_with_no_rate_token_records_a_throttle`,
`a_hold_change_counts_once_with_the_activity_name` and
`an_unregistered_name_counts_under_the_sentinel`.

**SQLite: the queue reads and the diagnosis read the task market.** A
task that a driver hands to the task market of a slot fleet stays
`RUNNING` in its file, but no process may hold it yet. The scaling
signal, `GET /admin/metrics`, the queue coverage report, the stall
diagnosis and the stack now read its market row. A task that waits is
backlog and pending demand. A held task is in flight, and counts once.
The shard health report and the status summary count a waiting remote
task as queue depth. A queue that a process of another slot owner serves
is covered on each slot. The diagnosis names a remote task with no serving worker
`activity_no_worker`, and a remote task of a dead claimant an orphan. A
decision that waits in the market with no decider is `workflow_no_worker`.
Each worker registry row records the activity and workflow types of its
process. Tests: `an_unclaimed_remote_task_is_backlog_in_scaling_and_a_claimed_one_counts_once`,
`an_unclaimed_remote_task_is_pending_demand_in_coverage`,
`a_queue_served_only_by_another_owner_is_covered_for_every_slot`,
`an_unclaimed_remote_activity_with_no_serving_worker_diagnoses_no_worker`,
`a_remote_activity_of_a_dead_claimant_diagnoses_orphaned` and
`a_remote_decided_run_with_no_decider_diagnoses_workflow_no_worker`.

**SQLite records the lifecycle engine metrics.** SQLite recorded no
`harvest.workflow.debounced`, no `harvest.workflow.debounce_fired`, no
`harvest.activity.panic`, no `harvest.workflow.panic`, no breaker
transition or deferral, no `harvest.activity.retries`, no
`harvest.workflow.history_size` and no `harvest.dlq.entries`. Its
offloader also recorded `harvest.payload.offloaded` on its own recorder,
not on the recorder of the runtime. Postgres records each one. Now the
SQLite runtime records them at the same steps, with the queue of the task
or the run, as Postgres does. Both backends count
`harvest.workflow.debounced` at the engine admission. The
panic, breaker and debounce rules moved to `autumn_harvest::telemetry`,
and the boundary reserve moved to `WorkflowHistoryPolicy`. Both backends
use them. The saga counters already matched, and their twins prove it.
A task that the task market serves records no panic,
breaker or retry metric. Tests:
`a_saga_unwind_records_its_compensated_counter_once`,
`a_failed_compensation_records_the_failed_counter_once`,
`a_debounced_admission_and_its_fire_record_their_metrics`,
`a_panicking_activity_records_one_panic_per_attempt`,
`a_panicking_local_activity_records_one_panic_per_attempt`,
`a_panicking_workflow_records_one_panic_per_entry`,
`a_breaker_records_its_trip_its_deferrals_and_its_close`,
`an_offloaded_field_records_on_the_recorder_of_the_runtime`,
`a_pass_samples_the_dead_letter_depth_once_per_interval`,
`a_closed_run_records_its_history_size_once`,
`a_continue_as_new_records_the_size_of_each_run`,
`a_history_cap_failure_records_its_history_size`,
`each_requeued_retry_records_the_retry_counter` and
`the_scrape_renders_the_dead_letter_depth`.

**SQLite records the history size only for a decision.** SQLite recorded
`harvest.workflow.history_size` for each cycle that ended a run. That
included a seal at a passed deadline, a cancel of a retry in its backoff
and a cancel seal. Postgres records the gauge only for a decision that
ends a run and for a history cap failure. Its timeout scan and its cancel
record none. Now SQLite records the gauge only for a completed, failed or
continued run, as Postgres does. Tests:
`a_deadline_seal_records_no_history_size`,
`a_cancel_in_the_retry_backoff_records_no_history_size` and
`a_cancel_seal_records_no_history_size` on SQLite, with the Postgres twins
`a_timeout_scan_records_no_history_size` and
`a_cancel_records_no_history_size`.

**SQLite: a cross-slot child keeps its terminal past a cascade.** A
child in another slot file whose close cascades to a live detached
grandchild ends its history with `ChildWorkflowCascadeApplied`. The relay
read that last row, so its parent got `child workflow completed` in place
of the output, an untyped failure, or a bare cancel reason. The relay now
reads the last event whose type ends a run. The core list
`RUN_END_EVENT_TYPES` and `WorkflowEvent::ends_run` name those types. The
successor and retry links read the same terminal. Postgres reads the
output column and the `WorkflowFailed` event, so it needed no fix. Tests:
`an_awaited_cross_slot_child_with_a_live_detached_grandchild_delivers_its_output`,
`a_failed_cross_slot_child_with_a_cascade_keeps_its_typed_failure`,
`a_cancelled_cross_slot_child_with_a_cascade_keeps_its_reason`,
`a_terminated_cross_slot_child_with_a_cascade_keeps_its_reason`,
`terminal_event_skips_trailing_cascade_events`, and the Postgres guard
`an_awaited_cross_shard_child_with_a_live_detached_grandchild_delivers_its_output`.

**SQLite: a remote claim, decision and local activity keep the inline
rules.** Three defects of the task market are fixed:

- A serving process read only the first 32 `PENDING` rows of its queues.
  When none of them met its labels or its cost hold, it claimed nothing,
  and a later row that fit waited forever. The claim now reads page after
  page, after the last row that it read. The inline claim and the
  Postgres claim filter in their queries, with the same effect.
- A signal, a due timer or a cancel that arrived while a decision was out
  replaced the decision. A second process could then run the same local
  activity at the same time, and the first verdict was discarded with its
  attempts. Now a run has one decision at a time. A verdict whose local
  activity ran settles with its attempts, also after that input or a
  pause and resume. Later input goes to the next decision, as on
  Postgres.
- A remote decision ran outside the fleet scope of its file. A local
  activity of a remote cycle saw no `HarvestTenant::current()`. The
  decision now runs in the scope of its file, as a remote activity does.

Tests: `a_claim_reads_past_a_full_page_of_rows_that_its_labels_miss`,
`a_signal_while_a_local_decision_is_out_neither_supersedes_it_nor_runs_the_body_again`,
`a_pause_while_a_local_decision_is_out_keeps_its_attempts` and
`a_remote_decided_local_activity_sees_its_source_slot_tenant`. The fleet
scope exists only on SQLite, so the last test has no Postgres twin.

**A SQLite completion trigger reaches every file.** In slot mode,
`POST /admin/completion-triggers` wrote the control file only. A run fires
the triggers of its own file, so a run in a slot file never fired the new
trigger. A tenant file missed it too. Now an unscoped create writes each
slot file, the control file and each tenant file that the process drives,
as Postgres writes every shard. A slot of another host gets the write
through the inbox. A file that fails restores each file that took the row,
and a failed restore names the files that keep it, as on Postgres. Each
slot file and each tenant file copies the route triggers of the control
file at its open, so a file that opens later fires them too. A
`PATCH /dags/{dag_name}` in slot mode now goes to the home slot of the
DAG, which holds its schedule row. A retention run-now queues a pass on
each slot file and the control file, as the Postgres pass reads every
shard. Each fan-out write that creates a missing slot file now reaches a
slot of another host through the inbox. A front handle of a slot file
now names the schedule ids of that slot, so a front DAG patch answers the
row id of the driver. Tests:
`a_route_trigger_reaches_every_slot_file_and_fires_there`,
`a_slot_file_that_opens_after_the_create_reads_the_control_trigger`,
`a_create_that_one_slot_file_refuses_restores_every_file`,
`a_replace_that_one_slot_file_refuses_restores_the_old_row`,
`a_failed_restore_names_the_unrestored_slot`,
`a_dag_patch_changes_the_schedule_row_of_the_home_slot`,
`a_retention_run_now_purges_a_run_of_a_slot_file`,
`a_route_trigger_reaches_each_tenant_file` and
`a_route_trigger_of_one_host_reaches_the_slot_files_of_another`.

**SQLite: a remote local activity keeps the inline guards.** A recorded
fork that a serving process decided ran its new local activity before the
driver refused the cycle. The decider now applies the same refusal rule to
the history of the decision, so no body runs and the run fails with the
Postgres text. A remote local attempt read only the run deadline. A run
with a chain cap kept a hung body for the whole local budget. The decision
now carries the first deadline of the run. No remote attempt starts past
it, and the driver ends a run past it at the settle. A remote local body
still runs before the driver
checks the history caps of its batch. The SQLite docs name that gap. Tests:
`a_remote_recorded_fork_fails_before_its_local_activity_runs`,
`the_chain_deadline_ends_a_run_past_a_remote_local_attempt` and
`an_earlier_chain_deadline_ends_a_run_past_a_remote_local_attempt`.

**SQLite metrics name the real queue, and a seal records no duration.**
SQLite labelled each engine metric with the queue `default`, whatever the
queue of the run or the task. Now each workflow metric names the queue of
its run, and each activity metric names the queue of its task, as on
Postgres. A local activity names the queue of its run. The SLA breach, the
debounce fire, the race losers, a superseded run and the workflow dead
letter follow the same rule. A timeout seal, a cancel seal and a
terminate on SQLite recorded `harvest.workflow.duration` with the status
`timed_out` or `cancelled`. The Postgres timeout scan, cancel route and
terminate route record the terminal counter and no duration. SQLite now
records the same. A SQLite terminate and a cancel of a paused run
recorded no terminal at all. Now each records it once, as the Postgres
routes do. Postgres counted `harvest.workflow.debounced` only at its HTTP
start route, so a direct engine admission counted nothing. The count now
lives in `debounce::admit_debounced_start_recorded`, which the route
calls, as SQLite counts it in `admit_start`. Tests: the
`queue_labels` suite, `a_block_names_the_queue_of_its_run`,
`a_gate_deadline_seal_records_no_duration`,
`a_cancel_in_the_retry_backoff_records_no_duration`,
`an_in_cycle_cancel_seal_records_no_duration`,
`a_terminate_records_its_terminal_once`,
`a_cancel_of_a_paused_run_records_its_terminal_once` and the Postgres
`a_direct_debounced_admission_records_its_counter_once`.

**SQLite decisions get the workflow task timeout.** A SQLite decision had
no wall-clock budget, so it never timed out and never recorded
`harvest.workflow.task_timeout`. `SqliteRuntime::set_workflow_task_timeout`
and `set_poison_pill_threshold` now take the values of `WorkerConfig`,
with the same defaults. A decision past the budget is cut off, and the
run stays `RUNNING` for the next drive. Each cut records the metric and
adds one strike. The cut at the threshold fails the run with a
`WorkflowTaskTimeout` dead letter, as a Postgres quarantine does. The
rules now live in `autumn_harvest::workflow_task_timeout`, and the Postgres
worker calls them too. The budget bounds the poll of the body only.
Tests: the `workflow_task_timeout` suite of the SQLite
crate and the unit tests of `workflow_task_timeout.rs`.

**A SQLite task market claim never stays stranded on a live process.** At
the end of its admission wait, a serving process puts its claim back with
an unclaim that needs no admission. A driver that admitted the claim just
before that unclaim made it change no row. The serving process then left
the row `RUNNING`, and the sweep returns only the claims of a dead process.
So the task waited until the process stopped. Now a lost unclaim reads the
admission again: the body runs, or the claim goes back at a stop. A failed
unclaim and a failed give back retry with the backoff of a failed post. A
failed heartbeat write keeps its details for the next flush or the give
back. Postgres has no separate admission step: its claim applies the
gates itself, so it has no such race. Tests:
`an_admission_that_wins_the_unclaim_runs_its_body`,
`an_admission_that_wins_the_unclaim_at_the_stop_goes_back`,
`a_failed_unclaim_is_retried_until_the_claim_goes_back`,
`a_failed_give_back_is_retried_until_the_claim_returns` and
`a_failed_heartbeat_write_keeps_its_details`.

**A SQLite activity that only the deciding process registers keeps its rate
limit and its result cap.** The frozen defaults of a remote verdict carried
the bucket key of a rate limit, but not its rate or burst. So the driver
added no bucket, and each remote start ran with no limit. They also carried
no result cap, so a finalize applied the 2 MiB default. Now the verdict
carries both. The settle adds the bucket with the rate of the decider, and
the task row stores the cap in the new `harvest_tasks.max_result_bytes`
column. A driver that registers the activity still reads its own cap.
Postgres has no gap here: each worker registers the bucket of each activity
that it registers, and reads its own cap. Tests:
`a_rate_limit_only_the_decider_declares_bounds_the_remote_starts` and
`a_result_cap_only_the_decider_declares_survives_a_reopen`.

**The SQLite plugin guide states the real rate limit gap of a remote
verdict.** Its gap list still said that only an activity that the driver
registers adds its bucket. The verdict now carries the rate of the decider,
so that gap is closed. The guide and the backend guide now name the one case
that is left. A verdict of an older decider carries no rate, so a driver
that does not register the activity adds no bucket. Test:
`the_docs_state_the_rate_limit_gap_of_an_older_decider_only`.

**A SQLite run-now and a route trigger reach the files of another
process.** In a slot fleet with several hosts, a run-now on
`POST /admin/retention/run-now` opened each slot of another host as a
local file. That host owns the slot, so the call answered `421` on every
host. Now the call sends the pass request of such a slot through the
inbox, and its owner queues the pass. A missing slot file there holds no
run, so the owner answers it as done. With a Harvest per tenant, an
unscoped `POST /admin/completion-triggers` wrote only the tenant files
that the serving process drove. A front drives no file, so its create
reached no tenant file. A tenant file that a sibling process held missed
the row too, until it opened again. Now the create lists each tenant file
on disk. It writes each file that a process drives now, and sends the
write of a file of another process through the inbox. A file with no
driver copies the row from the control file at its next open, before its
driver runs. Tests:
`a_retention_run_now_of_one_host_purges_a_run_of_another` and
`a_front_route_trigger_reaches_a_tenant_file_that_a_driver_holds`.

**A SQLite verdict that ran a local activity keeps its attempts after a
foreign event.** Another writer can append to a run while a remote
decision is out: an update and its result, a remote activity result, an
operator activity failure, a child result or an outbox outcome. The settle
discarded such a verdict, and the next decision ran the local body again.
Now the settle appends the verdict after those events. Replay finds each of
them by its id, or drains it, so the batch matches. A tail with an event of
another cycle is still stale. Postgres re-drives a task whose local attempt
loses its event id to a foreign append, so its body runs again. That gap is
stated in both SQLite guides. Tests: the `remote_decision_moved_tail`
module, one test for each foreign writer.

**The SQLite change stream hears every file of a fleet.** In slot mode
and with a Harvest per tenant, an unscoped
`GET /workflows/changes/stream` followed the control file only. A run on
a slot file or a tenant file sent no `changed` frame, so the workflow list
updated only at its safety fetch. A standby process answered `503`. Now
the stream follows the hub of the control file and of each file that the
process drives, and a file that opens later joins it. A fleet file that
closes leaves the stream open. The stream polls each file on the volume
that a sibling process drives, each 500 ms, and counts the runs that
gained an event. A row change of another process and a slot of another
host send no frame, and the docs state both gaps. A tenant route keeps the
file of its tenant. Tests:
`a_run_on_an_open_slot_file_sends_changed_on_the_unscoped_stream`,
`a_slot_file_that_opens_after_the_subscription_sends_changed`,
`a_closed_slot_file_keeps_the_stream_and_a_reopen_joins_it`,
`the_unscoped_stream_hears_each_tenant_file_and_a_tenant_stream_its_own`,
`the_change_stream_hears_a_slot_file_that_a_sibling_drives`,
`a_standby_process_streams_the_changes_of_its_sibling` and
`a_reader_counts_the_runs_with_events_after_its_cursor`.

**Every SQLite fan-out write reaches the slots of another host.** In a
slot fleet with several hosts, a fan-out write that opens no missing file
opened each slot of another host as a local file. The fleet refused it as
`NotOwner`. So a type-defaults recompute, a pacing override clear, a
calendar replace and delete, a fairness weight write and the dead-letter
calls failed or answered `207` on every host. Each such write now sends
its op through the inbox, and the owner applies it. A missing slot file
there answers as a file with nothing to change. A forward that no driver
claims in ten seconds marks its owner host as silent, and the write fails
each later slot of that host at once. So a host that is down costs one
wait, not one for each slot. A recompute batch still checks the override
in the control file of the serving host, by path, and the docs state that
gap. Tests: the `host_writes` module of `sqlite_plugin_fleet_takeover` and
`a_weight_write_reaches_the_slot_file_of_another_host`.

**A parked remote decision publishes again when its wait can end.** A
remote run that waited for a mutex parked on its decision key. A release
appends no event, so the run never published again, and it blocked each
later waiter of the key. An await of a run that then ended, an activity
retry after its backoff, a rate limit refill and an operator resume
stranded a parked run the same way. A remote parent whose child start a
quota refused parked after the rollback, and never retried. Now a parked
run publishes again when it is first in the queue of a free key, when an
open await names a run that ended, or when the driver can claim one of
its tasks. So the FIFO order holds. A settle that rolls back parks
nothing. Tests: the `remote_decision_waits` module and
`only_the_first_waiter_of_a_free_key_can_get_it`.

**SQLite records the metrics of each run that it closes outside a cycle.**
A schedule overlap cleanup that terminated a run, or cancelled a paused
run, recorded no terminal. A write that reached a history cap recorded
none either. A `TerminateIfRunning` start that ended its live prior
recorded none. A pending cancel that ended a run that no drive can advance
recorded none. Postgres records the terminal of each, with the `workflow`
and `queue` labels and no duration. Each such close on SQLite now records
the same terminal after its commit. A terminate, a cancel of a paused run
and a seal at a passed deadline now also report the unfinished update
handlers of the run, as each Postgres close does. A parent-close cascade
still reports none for its children, and the docs state that gap. Tests:
the `seal_metrics` module of the SQLite `integration` suite and its
Postgres twin `seal_metrics_tests`.

**A remote attempt keeps the retry policy of its task.** A serving process
of the task market rebuilt the claimed task without its retry policy. So a
failure that the policy lists as non-retryable, such as a validation
error, counted toward a trip of the serving breaker. The inline drain
counts no such failure. `RemoteTask` now carries the frozen retry policy,
and the breaker outcome reads it, as inline. The task of an older peer has
no such field and still parses. Tests:
`a_policy_listed_failure_never_trips_the_breaker_of_a_serving_process`,
`a_remote_task_carries_its_retry_policy_and_an_older_one_parses` and the
inline twin `a_policy_listed_failure_never_trips_the_breaker`.

**A fleet change stream keeps the hub of a file that starts.** A driver
joins its hub to each stream before its slot runs. A poll in that window
left the hub, so the commits of a new tenant file sent no `changed` frame.
A poll now keeps the hub of a starting slot, and the hub of a start newer
than its read. The two `CancelOther` seal tests now also check the
unfinished update report, as their Postgres twin does. Tests:
`a_reconcile_keeps_the_hub_of_a_starting_driver` and
`overlap_cancel_other_of_a_paused_run_records_the_cancelled_terminal`.

**A remote decision gets the workflow task budget.** The SQLite plugin
passed no `WorkerConfig::workflow_task_timeout` or `poison_pill_threshold`
to its runtimes, and a decision of the task market had no budget. Each
runtime of the plugin now takes both, the market decider included. A
decision carries the effective budget of its driver. The decider bounds
the body with it on its own clock, so a slow network strikes no run. The
serving process beats each decision claim, and the driver cuts a claim
with no beat for twice the budget. Each cut counts as an inline cut: one
strike, `harvest.workflow.task_timeout` with the queue of the run, and a
`WorkflowTaskTimeout` dead letter at the threshold. A remote local
activity now names the queue of its run on its panic counter, so no
engine metric of a remote path names `default`. Tests: the
`remote_task_timeout` module of the SQLite `integration` suite, the
plugin tests `the_open_sets_the_workflow_task_budget` and
`the_open_keeps_a_zero_workflow_task_budget`, and the
`market::decision_budget_tests` module.

**A market write never pauses the work that it beats.** A serving process
waited for each decision beat and each heartbeat flush before it polled
the body again. The budget of a decision and the timeout of an attempt
run on the clock, so a slow market write took time from the body. A hung
write stopped the body. The writes now run beside the body in the same
task. A thread that blocks still stops both, so a beat stays a sign of
life. A heartbeat flush keeps its details until its write ends, so a stop
that drops a write in flight still gives them back. Postgres flushes each
heartbeat in a task of its own, and its decisions have no remote claim to
beat. So Postgres has no such pause. Tests:
`a_slow_beat_write_does_not_pause_the_work`,
`a_hung_beat_write_does_not_stop_the_work` and
`a_lost_beat_ends_the_work`.

**A remote verdict waits until its settle commits.** The driver took the
decision of a verdict before the settle committed. A transient error then
lost the verdict, and the next drive published a fresh decision. Its
claimant ran the local body again. A verdict of a paused run lived only
in driver memory, so a restart in the pause lost it too. The driver now
keeps the decision until the settle commits, and the market keeps the
`DONE` row while the decision waits. A failure after the batch commits
makes the retry append only the missing local attempts. A restarted
driver adopts each claimed or posted decision row of its file, and it
publishes no fresh decision of that tail. A Postgres worker leaves a
failed completion to its lease, so the next claim runs the local body
again. Tests: the `remote_decision_settle_retry` module of the SQLite
`integration` suite and the plugin `market::settle_retry_tests` module.

**A remote local body runs only after the driver admits it.** The decider
of a remote decision ran a local body before the driver checked the
history caps of its batch. A batch at a cap then failed the run, and the
side effect of the body had no record. An inline cycle commits the batch
under the caps first. The market now splits the same steps over two
decisions. The decider of the first decision runs no body of a fresh local
activity, and the driver settles the batch with the caps of an inline
cycle. The next decision admits the body, with the room of those caps. So
the decider also stops at the attempt whose commit reaches a cap. A remote
verdict that ends its run now records the cycle metrics of an inline end.
Postgres runs each local activity inline. Tests: the
`remote_decision_caps` module of the SQLite `integration` suite, beside
the Postgres `local_activity_retries_stop_when_hard_cap_is_reached` and
`child_hard_cap_dlq_notifies_parent_and_stops_inline_growth`.

**A remote verdict keeps the frozen values of its decider.** A driver of an
older build that registered an activity with no result cap set the 8 MiB
cap of the decider back to the 2 MiB default. A child type that only the
decider registered failed its start, so the parent published the same
decision for ever. Each step of a remote settle and of a remote task now
reads the frozen value first. Only a value that the frozen data lacks
falls back to the registry of the driver. The verdict also carries the
type of each child and of the successor of a cross-type continue-as-new.
A start whose bucket is missing and whose rate is unknown now fails
closed, as on Postgres. A cancel seal counts a frozen row as registered. A
fork override and the pacing override routes read the frozen cap and the
frozen bucket of an activity that this process does not register. Tests:
the `remote_frozen_wins` module of the SQLite `integration` suite and
`an_override_of_an_activity_that_only_another_build_registers_reads_its_frozen_bucket`
in the plugin `circuit_rate_parity` module.

**An erasure reaches a child whose result was delivered.** An erasure of
a parent found a child in another slot file only through its relay row.
The relay deletes that row when it delivers the result of the child. So
an erasure after the delivery reported no failure, and the input, output
and history of the child stayed in its file. The history of the parent is
append-only, and it names each child that it started. Both backends now
read the child ids from it, in the shared `erase::remote_children` rule.
The SQLite runtime lists each child in another slot file, and the plugin
erases it in its own file, through the front of another host where
needed. A file that the erasure cannot open, or a runtime with no fleet,
gives a failure that names the child, so the erasure never omits it. A
child that the relay has not created yet is a skip. Postgres had the same
gap after a relay retired its row, and now routes each such child to the
shard that its id encodes. A purged parent keeps no history, so a
delivered child of a purged parent is still not reached on either backend.
Tests: `an_erasure_without_a_fleet_names_a_delivered_cross_slot_child`,
`an_erasure_reaches_a_delivered_cross_slot_child`,
`an_erasure_reaches_an_undelivered_cross_slot_child`,
`an_erasure_skips_a_cross_slot_child_that_its_file_does_not_hold_yet`,
the plugin tests `an_erasure_reaches_a_delivered_child_in_another_slot_file`,
`an_erasure_reaches_a_delivered_child_on_another_host` and
`an_erasure_reports_a_child_in_a_slot_file_that_it_cannot_open`, and the
Postgres tests `erasing_a_parent_reaches_a_delivered_cross_shard_child` and
`erasing_a_parent_without_a_pool_names_a_delivered_cross_shard_child`.

**An erasure reaches the right child, and only that child.** The history
pass of an erasure trusted each child id that the history named. A reset
and a fork copy the start events of their source, so an erasure of a copy
erased the children of the source. Both backends now erase a child that
only the history names only when its row names the erased run, through
the shared `erase::named_child_belongs` rule. On Postgres, the cascade now
compares a child with the shard that the row of its parent lives on now,
not with the shard bits of the parent id. A rebalanced parent then still
reaches a child on its old shard, and an `UNENCODED` parent with no pool
needs no pool for a child on its own shard. A legacy child id that names
no shard of the pool is passed over. A sealed copy that a rebalance left
now forwards the cascade to the live copy. The live copy answers the gate,
and the sealed copies are scrubbed after it and listed in
`prior_residences`. On SQLite, the route now tombstones the input of the
relay copy of the spec in the file of the parent once the file of the
child answers, as Postgres does, through the shared
`erase::relay_spec_scrub` and `erase::tombstone_child_spec` rules. Tests:
`an_erasure_of_a_copied_history_leaves_the_cross_slot_child_of_its_source`,
`an_erasure_of_a_lone_file_needs_no_fleet_for_a_collected_child`, the
stronger `an_erasure_reaches_an_undelivered_cross_slot_child`, and the
Postgres tests `erasing_a_copied_history_leaves_the_child_of_its_source`,
`erasing_an_unencoded_parent_needs_no_pool_for_a_collected_local_child`,
`erasing_a_parent_ignores_a_legacy_child_id_that_names_no_shard`,
`erasing_a_parent_reaches_the_live_copy_of_a_rebalanced_child` and
`erasing_a_rebalanced_parent_reaches_its_child_on_the_shard_of_its_id`.

A retry of a committed keyed start on SQLite now gets its run before each
check of a fresh start, as on Postgres. Before, the plugin checked the
input schema first, and the runtime checked the input cap and the
admission options first. So a retry after a deployment that tightened a
check failed, and the claim did not protect it. `SqliteRuntime::replayed_start`
reads the live claim. `start_workflow_with_options`, `admit_start` and
`start_workflow_undeferred` call it after the type lookup. The start route
reads it before the empty id, reuse policy and callback checks, and a
header key replays a malformed body too. `HarvestSqlite::admit` and
`HarvestSqlite::start` read it before the schema check. A front forwards
the read to the driver of the file. A claim on a run of another tenant is
a miss, as on Postgres, and both backends now share
`autumn_harvest::tenant::crosses_tenant` for that rule. A keyed start in
slot mode goes to the file of its key or its id. New SQLite tests
`a_committed_key_replays_after_its_type_tightens`,
`a_crossed_tenant_retry_is_refused_after_its_type_tightens`,
`a_key_past_its_window_meets_the_tightened_type`,
`keyed_replay_bypasses_input_schema_validation`,
`keyed_replay_bypasses_callback_validation`,
`keyed_replay_against_a_throttled_workflow_dedups`,
`a_committed_key_replays_after_a_redeploy_tightens_the_type`,
`header_key_replay_survives_a_malformed_body`,
`a_keyed_retry_replays_on_its_slot_file_before_the_input_schema` and
`a_front_keyed_retry_replays_before_the_input_schema`. New Postgres test
`committed_replay_dedupes_despite_an_input_cap_lowered_since_the_original_delivery`.

**A remote attempt records what an inline attempt records.** A serving
process of the task market ran each body with a no-op recorder and no write
ledger. So a remote attempt recorded no attempt, panic or breaker metric,
and a remote completion stored no write ledger row. The serving process now
records each attempt metric on its own recorder, with the queue of the
task and its own build. A Postgres worker that runs the body does the same.
The driver records the retry. A completed result carries the staged write
ledger entries, sealed under the event rule. The driver checks them
against the task and stores them with the completion. A result of an older
peer carries none and still parses. A local activity of a remote cycle now
stages its entries on the decider, and the settle stores them. The
admission views of the plugin name the queue of each held start, not
`default`. The plugin still passes no progress sink to a remote body, so
its live chunks do not reach the stream of the run. The docs state that
gap. Tests: the `remote_attempt_parity` module of the SQLite `integration`
suite, `a_held_start_names_the_queue_of_its_admission` in the plugin
`admission_parity` module, and the inline twins in `queue_labels`,
`lifecycle_metrics`, `write_ledger_export` and `publish_progress`.

The keyed replay now has a test for each rule that it states. New SQLite
tests `keyed_replay_bypasses_a_raised_admission_gate`,
`keyed_replay_bypasses_the_workflow_id_and_reuse_policy_checks` and
`a_keyed_retry_reaches_its_slot_file_after_a_debounce_is_added` cover a
raised gate, an empty id, a bad reuse policy and a new debounce in slot
mode. The Postgres test
`committed_replay_dedupes_despite_an_input_cap_lowered_since_the_original_delivery`
now also refuses a fresh key under the lower cap, as its SQLite twin does.
The SQLite plugin guide now states that, in slot mode, a retry with an
empty `workflow_id` goes to the control file and misses a claim on a slot
file.

**A restarted driver adopts each decision that a claim can hold.** A
restarted driver refused a posted decision whose tail had moved, and it
skipped a pending row. A due timer or a foreign append moves the tail. So
the driver published a fresh decision, deleted the row of the old one, and
an admitted local body ran twice. The driver now adopts each pending,
claimed or posted row, over a tail that only foreign appends moved, and
only the newest row of a run. The row of a verdict whose decision went,
such as a stale one, goes in the same sync. A settle of a verdict that ran
no body and fails for a reason other than a storage fault drops its
decision. So the next drive decides again, as a failed Postgres workflow
task does. Tests: the new tests of the plugin `settle_retry_tests` module
and `a_failed_settle_of_a_verdict_with_no_body_decides_again` in the SQLite
`remote_frozen_wins` module.

**A remote result takes the cap of the process that ran the body.** The
driver checked a remote result against the cap of its task row. The inline
attempt and a Postgres worker check it against the registry of the worker
that ran the body. A result now carries the cap of the serving process,
and that cap wins. A result of an older peer carries none and keeps the
row cap. A staged write ledger entry crosses the wire as plain JSON. So an
entry of a later build with a new field no longer breaks the parse of its
result, and only that entry stores no row. Tests:
`the_result_cap_of_the_serving_process_wins_over_the_row` and
`a_result_with_a_later_ledger_field_parses_and_completes`.

**A fork override and a pacing override read this process only.** The
SQLite fork override check read the frozen cap of the source run, and the
plugin pacing override route read a frozen bucket for an activity that
this process does not register. Postgres reads the registry of the API
process in both. SQLite now does the same. So a pacing override of an
unknown activity is a `404`, and a fork override uses the registered cap.
Tests: `a_fork_override_takes_the_result_cap_of_this_process` and
`an_override_of_an_activity_that_this_process_does_not_register_is_a_404`,
twin of `override_undeclared_rate_limit_activity_returns_404`.

**A remote verdict keeps the quota key refusal of its decider.** A decider
froze no type for a child or a cross-type successor whose quota key was over
its cap. The driver then read its own registry. A driver that lacked the type
or its quota started the run with no key, or failed with another error. The
verdict now carries the refusal, and the settle fails with the inline error.
Any other freeze error fails the decision. An inline SQLite child with an
oversized quota key now fails its parent with that error, as on Postgres.
Before, the run stayed `RUNNING` and each drive failed again. Tests: the
`remote_frozen_refusals` module of the SQLite `integration` suite, twin of
`a_child_with_an_oversized_quota_key_fails_the_parent` and
`continue_as_new_cross_type_oversized_quota_key_is_rejected`.

**A remote step keeps the LLM caps of its decider.** The admission of a
remote activity read the quota of the run type from the registry of the
driver. A child type that only the decider registered then had no caps, so
its steps passed a token or cost cap. Each remote batch now carries the
quota of the run type, and the settle stores it on the run. The admission
reads these caps first, and the spend still comes from the ledger of the
file. A run with no frozen quota reads the registry of the driver. Tests:
the `remote_llm_budget` module of the SQLite `integration` suite, the inline
twins `a_child_run_budget_stops_its_llm_steps` and
`a_child_cost_budget_stops_its_llm_steps`, and the Postgres twin
`llm_budget_tests::a_child_run_budget_stops_its_llm_steps`.

**A lineage read reaches each slot file and each shard.** Slot mode can
place a child in another slot file. The SQLite children read and tree read
read only the file of the root, and still said `complete`. Each level of
the walk now reads every slot file and the control file. A slot of another
host answers through its owner. A file that fails makes the answer
`partial`, and `unavailable_shards` names its shard. A child whose start
the relay has not run yet is only a relay row in the file of its parent.
Both backends now show it on its target shard, with the status
`PendingStart` in the children read and the state `PENDING_START` in the
tree. Tests: `children_and_tree_gather_a_lineage_over_three_slot_files`,
`an_undelivered_cross_slot_start_shows_as_a_pending_start` and
`an_unreadable_slot_file_gives_a_partial_lineage`. Their Postgres twins
are `children_and_tree_read_a_lineage_over_three_shards`,
`a_pending_cross_shard_start_shows_in_children_and_tree` and
`an_unreachable_shard_degrades_children_and_tree_to_partial`.

**A remote result that does not seal posts no staged value.** A remote
attempt whose outcome or heartbeat did not encode became a failed attempt,
but it kept its staged write values. The market then stored them in clear
in the control database. The failed result now carries no staged write, as
a failed attempt stores none. A result that does not open keeps none too.
Tests: the `sealed_staged_tests` module of the plugin library, with
`the_staged_values_of_a_verdict_are_ciphertext_in_the_market` for the staged
values of a local attempt in a verdict.

**A malformed keyed retry routes by its header key in slot mode.** The slot
route read the `workflow_id` of a start body that the handler then refused.
A retry with the `Idempotency-Key` header and such a body could then go to
the file of that id and miss its claim. A body that does not parse as a
start now routes by the header key only, as the Postgres malformed-body
probe does. A front routes it in the same way. Tests:
`a_header_key_replays_a_malformed_body_on_its_slot_file` and
`a_front_header_key_replays_a_malformed_body`, with the Postgres twin
`header_key_replay_survives_a_malformed_body`. The plugin test
`a_key_past_its_window_meets_the_tightened_type` and the Postgres test
`a_key_past_its_window_meets_the_lowered_input_cap` twin the runtime test of
that name.

**A lineage read on a standby or past a down host stays bounded and true.**
On a standby process the children read and the tree read of a slot run
answered `partial`, because the control file had no handle there. The
read now reaches the control file through the driver of the sibling, as
the relay does. Each level of a walk also began a new owner watch. So a
host that was down cost one deadline at each level. One watch now spans
the whole walk, so that host costs one deadline. The leaf probe that
counts a relay row as a child now has tests on both backends. Tests:
`a_standby_reads_a_whole_lineage`,
`a_lineage_read_over_a_down_host_waits_one_deadline` and
`the_leaf_probe_counts_a_pending_cross_slot_start`. The Postgres twin of
the probe test is `the_leaf_probe_counts_a_pending_cross_shard_start`.
Postgres has no standby process and no inbox deadline, so
`children_and_tree_read_a_lineage_over_three_shards` twins the first two.

**A remote local retry waits for a fresh admission.** The admission of a
remote local body froze the room of the history caps. An update that landed
while the body ran used that room, but the decider still ran the next
attempt. The settle then failed the run at the first attempt and dropped
the result of the second, so its side effect had no record. A decision now
runs one attempt only. The settle commits it under the caps of the stored
history, and a retry with no backoff runs in the next decision. Each other
append that can land while the body runs follows the same rule: a remote
activity result, a child result, a timer that fires, an external outcome
and a pause. Tests:
`an_update_that_uses_the_room_stops_the_next_attempt` in the
`remote_decision_caps` module of the SQLite `integration` suite. Its inline
twin runs in the same test. The Postgres twin is
`local_activity_retries_stop_when_hard_cap_is_reached`.

**An erasure scrubs a grandchild relay row in the file of its parent.**
The erasure of a cross-slot child sent the scrub of each relay copy to the
file of the request. The relay row of a grandchild lives in the file of
its parent, which is another file. The scrub found no row there, and the
erasure reported success while the input and the headers stayed. Each
entry of the erase walk now keeps the file that listed it. The scrub goes
to that file, through its owner host when another host owns the slot. A
file that holds no run of the parent refuses the scrub, so a wrong route
is a failure and not a silent success. Tests in the SQLite slot suite:
`an_erasure_scrubs_a_grandchild_relay_row_in_the_file_of_its_parent`,
`an_erasure_scrubs_a_grandchild_relay_row_on_the_host_of_its_parent` and
`an_erasure_reaches_a_delivered_grandchild_in_a_third_slot_file`. The
runtime test is `a_relay_scrub_in_a_file_without_the_parent_is_an_error`.
Postgres already scrubs on the shard of the parent. Its twin is
`erasing_a_parent_scrubs_a_grandchild_spec_on_the_shard_of_its_parent`.

**The children filter takes `PendingStart`.** The children read lists a
child whose start is still only a relay row, with the status
`PendingStart`. The `?status=` filter refused that value with a `400`, so
an operator could not select those rows. Both backends now accept
`PendingStart` through the shared filter parser. It selects the pending
rows only, and each other status value leaves them out, in a direct read
and in a deep read. The contract and the OpenAPI document name the value.
Tests: `a_status_filter_selects_the_pending_cross_slot_starts` in the
SQLite slot suite, the Postgres twin
`a_status_filter_selects_the_pending_cross_shard_starts`, and the unit test
`parse_workflow_children_filters_accepts_pending_start`.

**A remote activity streams its live chunks, and a remote cycle records
its metrics.** A slot-fleet activity that ran through the task market
dropped each `ctx.publish_progress()` chunk, because the market passed no
progress sink. The serving process now writes the waiting chunks to the
market row at each heartbeat flush. The driver of the file hands each one
to its own stream hub once, before it applies the result. So a reader of
`/workflows/{id}/stream` on the driver gets them as `activity` frames, as
it gets an inline chunk. A remote verdict now records
`harvest.signal.received` and the update result metrics, with the labels
of the inline drive. A remote start or a market publish that finds no rate
token records `harvest.rate_limit.throttled`. An idle pass counts each
activity with a due task that waits for a token, as an idle Postgres poll
does. Each pass samples `harvest.rate_limit.tokens_available` and
`harvest.rate_limit.refill_rate` once per gauge interval, summed over the
files of the process. Tests: `a_remote_activity_chunk_reaches_a_stream_of_its_driver`
in `sqlite_plugin_processes`, and in the SQLite `integration` suite
`a_remote_verdict_records_each_signal_that_it_delivers`,
`a_remote_verdict_records_its_update_results`,
`a_remote_start_with_no_rate_token_records_a_throttle`,
`a_pass_samples_the_rate_limit_gauges_once_per_interval`,
`an_idle_pass_records_a_throttle_for_each_due_task_with_no_token` and
`a_relayed_batch_hands_each_chunk_once_and_in_order`.

**A cross-slot child with an oversized quota key fails its parent, with the
Postgres text.** A child in another slot file with a quota key over its cap
wrote its relay row, and the relay retried the start forever. The parent
file now checks the key before it writes the row, as Postgres checks it on
the parent shard. So the parent fails at once. The failure of a child or of
a cross-type successor now has the Postgres text, which names the type and
the `QuotaKey` kind. An inline batch that schedules an activity now clears
the quota that an earlier remote decider stored on the run. So a remote
start then reads the LLM caps of the driver, as an inline claim does. A
market publish that defers a task records its throttle, and a test now
proves it. Tests in the SQLite `integration` suite:
`a_cross_slot_child_with_an_oversized_quota_key_fails_the_parent`, the
`remote_frozen_refusals` module,
`a_step_of_an_inline_cycle_reads_the_caps_of_the_driver_not_of_an_earlier_decider`
and `a_market_publish_that_defers_a_task_records_a_throttle`. The runtime
tests of `rate_gauges` cover the sum of the gauge board. The Postgres twin
is `a_cross_shard_child_with_an_oversized_quota_key_fails_the_parent`.

**A remote result that settles again starts and refunds once.** The
settle of a remote activity result committed the start of the attempt
before its finalize. A finalize that failed left the task `RUNNING`, and the
market settled the same result again. Each try then added one more
`ActivityStarted`, and a short circuit gave back its rate token once more.
The start, the refund and the last heartbeat now commit in the finalize
transaction. A Postgres worker writes the start once, in the start
transaction of its claim, and never settles one claim twice. Tests in the
SQLite `integration` suite:
`a_short_circuit_settle_that_fails_twice_starts_and_refunds_once` and
`a_completion_settle_that_fails_twice_starts_once`.

**A local result that does not encode fails the run, and its body runs
once.** A market verdict that did not seal became a failed workflow task.
It dropped the attempts of the local body that ran, so the next decision
ran the body again. An inline `SQLite` attempt whose result did not encode
also stayed `RUNNING`, and each drive ran the body again. The Postgres
worker fails the run with the codec error. Both `SQLite` paths now do the
same. A verdict that does not seal or open keeps each attempt with no
output, so no plaintext reaches the market. Tests in the SQLite
`integration` suite:
`an_unsealed_verdict_never_runs_its_local_body_again` and
`an_inline_attempt_that_does_not_encode_never_runs_its_body_again`. The
plugin test is
`a_verdict_that_does_not_seal_keeps_the_record_of_its_local_body`. The
Postgres twin is `a_local_result_that_does_not_encode_fails_the_run`.

**A direct children read on Postgres drops the relay row of a started
child.** The relay creates a child on its target shard before it marks the
relay row. A direct read applies the status filter, the cursor and the page
limit in SQL, so its rows could leave out that child. Its relay row then
showed under `?status=PendingStart`, or a second time on a later page. Each
relay row that the rows do not name now asks the target shard for its
child, as the deep read and the SQLite read drop it. The SQLite twin
`a_status_filter_selects_the_pending_cross_slot_starts` now holds both rows
in place and reads the filters, the unfiltered read and every page. The
Postgres twin `a_status_filter_selects_the_pending_cross_shard_starts` reads
the same window. Two slot tests cover each other file that lists a child
for the scrub of its relay row:
`an_erasure_scrubs_a_relay_row_of_a_child_of_a_trigger_target` and
`an_erasure_scrubs_a_grandchild_relay_row_in_the_control_file`. The
Postgres twin of the first is
`erasing_a_source_scrubs_a_relay_spec_of_a_child_of_its_trigger_target`.

**A child start with an oversized quota key fails its Postgres parent
once.** The persist of the child start refused the key, and the suspended
path wrote the failure of the parent. The error then rolled back the whole
persist transaction, and that failure write with it. The dispatcher reset
the task, and replay repeated the same refusal at poll cadence with no
end. The worker now fails the run again after the rollback, in its own
transaction, for each payload over its cap. The refusal of an awaited
child, a cross-shard child, a child of a timeout race and a detached child
all take this path. An admission error and a transient error keep their
retry paths. SQLite fails the parent with the same error text. The tests are
`a_child_with_an_oversized_quota_key_fails_the_parent` and
`a_cross_shard_child_with_an_oversized_quota_key_fails_the_parent`.

**A cross-slot child that its file refuses for good fails its SQLite
parent.** For a row of an older build, the file of the child resolves the
quota key with its own policy of the type. A later paragraph makes the
parent file resolve it. A host whose policy gives a key over its cap
returned the refusal to the relay as an error. That error was not a deferral, so the
relay tried the start again each pass with no end, and the parent waited
forever. The refusal is now a final `ChildAnswer::Refused`, through the
driver and through the inbox alike. The parent fails with the Postgres
text, as a refusal in its own file does, and the relay row goes. A full
quota still defers the start, and the row still waits its backoff. Postgres
resolves the key on the parent shard, so its target shard never refuses
one. The tests are
`a_cross_slot_child_that_its_file_refuses_for_good_fails_the_parent`,
`a_cross_slot_child_over_the_quota_of_its_file_waits_and_starts_later` and
the slot test
`a_child_takes_the_quota_key_that_the_host_of_its_parent_resolved`. The
Postgres twins are
`a_cross_shard_child_with_an_oversized_quota_key_fails_the_parent` and
`a_cross_shard_child_over_its_quota_on_the_target_retries_with_a_backoff`.

**A local activity sends no live chunk, inline or on a remote decider.**
The plugin guide listed the dropped chunks of a local activity that a
remote decider runs as a SQLite gap. It is not a gap. A Postgres local
activity gets no progress sink either, and neither does an inline SQLite
local activity. The guides now state the same rule for each path. The
backend guide no longer says that a task market attempt drops its chunks,
because the market now relays them. The tests are
`a_remote_decided_local_activity_hands_no_chunk_to_a_sink`,
`an_inline_local_activity_hands_no_chunk_to_its_sink` and the Postgres twin
`a_local_activity_sends_no_live_chunk`.

**A completion trigger of a run that a remote verdict closes reads the
target type of the decider.** The fire and the outbox relay of the driver
read the target type from the registry of the driver. A target type that
only the decider registers started with no timeout, no quota cap, no
schema check and no owner. Each decision now carries the triggers of the
type of its run. The decider plans each fire with its own schema, and the
verdict freezes the schema and the type of each target. The fire, the gate,
the input cap, the start and the outbox row read the frozen target first.
A verdict of an older decider carries none, so its fires read the registry
of the driver. The tests are in `remote_frozen_triggers`. The inline twins
are `an_inline_target_start_takes_the_declared_values`,
`an_input_that_breaks_the_target_schema_starts_nothing` and
`a_full_target_quota_defers_the_start_to_the_outbox`. The Postgres twins
are `an_inline_target_start_takes_the_declared_values`,
`test_trigger_evaluations_schema_validation` and
`completion_trigger_defers_to_outbox_when_target_quota_exceeded`.

**The drain handoff test waits until this process drives the slot file.**
A sweep probe marks a file as the sibling's for one tick. A signal in that
tick went through the inbox, and a background open applied it and closed
the file again. So `a_drain_hands_its_slots_to_the_sibling` saw the run end
with no driver here. The test now opens the file here and waits for its
driver before the signal. No product code changes.

**Each child start with an oversized quota key fails the parent once.**
New tests cover the detached child, in a suspending cycle and in the last
cycle, and the child that races a timeout. Each case runs inline and
through a remote decider. A child that a remote verdict pins to another
slot gets the same test. The parent fails once with the core
`PayloadTooLarge` text, and more polls add no event. SQLite already did
this, so no product code changes. The SQLite tests are in
`remote_frozen_refusals.rs` and
`a_cross_slot_child_of_a_remote_verdict_with_an_oversized_quota_key_fails_as_inline`.
The Postgres twins are
`a_detached_child_with_an_oversized_quota_key_fails_the_parent`,
`a_detached_child_in_the_last_cycle_with_an_oversized_quota_key_fails_the_parent`
and `a_timeout_race_child_with_an_oversized_quota_key_fails_the_parent`.

**A frozen trigger target applies only to the error that the decider
planned.** Each frozen target keeps the planned error. A remote cycle that
fails with one error and then reaches a history cap on the driver closes
with the cap reason. Its fire then reads the registry of the driver, so the
keys of the first error never apply to the input of the cap reason. Tests:
`a_failed_remote_cycle_starts_its_target_with_the_frozen_keys` and
`a_history_cap_failure_of_a_failed_remote_cycle_reads_no_frozen_target`.
The Postgres twin is
`a_failed_source_starts_its_target_with_the_key_of_its_stored_error`.

**The parent file resolves the admission of a cross-slot child.** The file
of the parent resolves the quota key, the concurrency key, the quota caps
and the concurrency limit, as a Postgres parent shard does. The relay row
carries them, so the file of the child never refuses a key that the parent
file passed. Only a row of an older build lets the file of the child
resolve the key. Tests:
`a_cross_slot_child_takes_the_key_and_caps_that_its_parent_file_resolved`
and the two-host test
`a_child_takes_the_quota_key_that_the_host_of_its_parent_resolved`. The
Postgres twin is `a_cross_shard_child_takes_the_key_and_caps_of_its_spec`.
The Postgres test of a child over the quota of its target now also proves
the backoff and the later start. A new Postgres test,
`completion_trigger_owner_gate_matches_the_owner_of_the_target`, is the
twin of the SQLite owner gate test of a frozen target. The guide now states
that a market codec failure names only the kind of the codec error.

A SQLite workflow concurrency limit now holds across remote decisions. A
Postgres claim of a workflow task counts the claimed workflow tasks of its
key. Before, two runs of one key on one file could each send a decision to
a different decider, and their local activities ran at the same time. The
driver now gives each published decision a slot of its key. An admitted
local activity keeps the slot until its body settles. A full key publishes
no decision and runs no inline cycle. A settle, a cut claim and a closed
run free the slot. The SQLite tests are in `remote_decision_concurrency.rs`.
The Postgres twins are in `workflow_task_key_gate_db_tests.rs`.

The SQLite decision slot of a concurrency key now holds on each driver
and frees on a pause. Each run stores the limit of its type with its key,
and a remote verdict freezes the limit of a child type. So a driver that
does not register the child type still applies the limit. A paused run
holds its slot only while a decider holds its decision. Before, a paused
run with an admitted local activity or a held verdict blocked its key
until the resume. The SQLite tests are in `remote_decision_concurrency.rs`.
The Postgres twins are `two_workflow_tasks_of_one_key_never_run_at_once`
and `a_paused_run_holds_no_slot_after_its_task`.

The SQLite decision slot of a concurrency key now counts at the claim, as
a Postgres claim counts the claimed workflow tasks of its key. Before, a
pending decision that no decider could claim blocked each other run of
its key. A returned claim kept its slot, and a restarted driver could run
a keyed cycle before it adopted a claimed decision of the key. Now a
pending row and a returned claim hold no slot. The claim of a keyed
decision waits until the driver admits it, and a full key drops the
decision until a slot frees. A restarted driver runs no keyed cycle before
its first market sync. The SQLite tests are in
`remote_decision_concurrency.rs` and the plugin `decision_slot_tests.rs`.
The Postgres twins are the new `a_pending_task_blocks_no_claim_of_its_key`,
`a_lost_lease_frees_the_key` and
`two_workflow_tasks_of_one_key_never_run_at_once`.

A stop of a SQLite serving process no longer drops a database call in
flight. A dropped `SyncConnectionWrapper` call panics on a current-thread
runtime, and on a multi-thread runtime it blocks a worker thread. The
decision beat and the activity heartbeat flush now run each write in a task
of their own, so a stop, a drain deadline or the end of the body lets the
write end. The outbox relay stops between two rows, and a start runs in its
own task. A bounded read of another host waits for a call that runs in its
own task. The new tests stop each loop while a lock holds its write.

A frozen SQLite trigger target now applies only to the input that the
decider planned. An operator could change the mapping of a trigger between
the publish and the settle, and keep its id and its target type. The fire
then started the new input under the quota and concurrency keys of the old
input. Each frozen run now keeps the SHA-256 digest of its input. The fire
and the outbox relay take the frozen keys only when the digest of their
input matches. Otherwise they resolve fresh keys from the registry of the
driver, as for an older decider. The SQLite tests are
`a_mapping_change_before_the_settle_resolves_the_keys_of_the_new_input`,
`an_unchanged_mapping_keeps_the_frozen_target` and
`a_relayed_input_that_differs_from_the_frozen_input_resolves_fresh_keys`.
Postgres has no frozen path. Its fire resolves the keys of the planned
input, as
`a_failed_source_starts_its_target_with_the_key_of_its_stored_error` shows.

A changed trigger mapping no longer drops the whole frozen SQLite target.
Only the frozen keys depend on the planned input. The fire and the relay
now keep the frozen owner, timeouts, retry policy, caps and limits, and
resolve the keys of the new input with the key expressions of the driver.
A driver with no key expression for a keyed target defers the start to
the outbox, so a target never starts unkeyed. A frozen target with no
input digest, from a decider of an older build, matches no input. The
driver resolves its keys too.
The SQLite tests are
`a_mapping_change_keeps_the_frozen_values_that_do_not_depend_on_the_input`,
`a_mapping_change_on_a_driver_without_the_type_waits_in_the_outbox`,
`an_owner_gate_blocks_the_target_of_a_changed_mapping` and
`a_frozen_target_with_no_input_digest_never_keys_a_changed_mapping`. Postgres has no
frozen path. The twins are named on each test.

A bounded read of another host on a current-thread runtime now ends at
its budget. The call ran on a scoped runtime, and the drop of that runtime
cancelled the call and waited for the statement. The call now runs on a
detached thread with a runtime of its own, and runs to its end there. The
plugin tests time the wait on each runtime flavor. The test of a stop
during a heartbeat write now checks that the give back stores the last
beat, not the beat of the write in flight.

A SQLite decision of an older driver now keeps its concurrency slot until
it settles. Such a decision asks for no admission, so its claim decides at
once. A restarted driver that adopted its pending row gave the slot back,
and another run of the key could run beside it. A dead claim that waits
for its slot admission now goes back to `PENDING` with no crash strike, as
an activity claim that waits for its admission does. The SQLite tests are
`a_decision_of_an_older_driver_holds_its_slot`,
`an_older_driver_pending_decision_holds_its_slot`,
`an_older_driver_claim_holds_its_slot_after_a_restart`,
`a_restarted_driver_admits_one_of_two_waiting_claims_of_a_key`,
`a_dead_claim_that_waits_for_its_slot_returns_with_no_strike` and
`a_dead_claim_of_an_older_driver_gets_a_strike`. The Postgres twins are the
new `a_task_that_waits_for_its_key_gets_no_strike` and
`two_workflow_tasks_of_one_key_never_run_at_once`.

The SQLite workflow concurrency limit of a keyed run is now the limit that
the run stored at its start. The registry of the driver replaced it, so a
driver of an older build with a wider limit let two children of a frozen
limit of one decide at once. An operator override raises the stored limit,
and a lower one changes nothing, as the Postgres raise pass does. A run
with no stored limit reads the registry. A resumed run with an admitted
local activity now passes the slot gate again before its body runs, as a
Postgres task of a resumed run passes the key gate of its claim. The
SQLite tests are
`a_frozen_limit_wins_over_a_wider_registration_of_the_driver`,
`an_override_raises_the_frozen_limit`,
`a_lower_override_keeps_the_stored_limit`,
`a_run_with_no_stored_limit_takes_the_registry_limit`,
`a_resumed_run_with_an_admitted_body_waits_for_its_slot` and
`a_retry_after_a_held_verdict_waits_for_its_slot`. The Postgres twins are
the new `a_start_time_cap_wins_over_a_later_registration` and
`a_resumed_run_waits_for_its_key`, with `the_raise_pass_lifts_waiting_rows_only`
and `a_lower_limit_changes_no_row`.

A remote activity of a concurrency key now takes its slot when its file
admits the claimed start, not at the publish. A published task that no
process claims held the key with no body, so an inline task of the key
waited without end. The count now skips a remote task with no admission,
and the admission checks the key in the transaction that records the
start. A full key gives the claim back with no strike and no attempt. The
SQLite tests are `an_unclaimed_remote_task_holds_no_slot_of_its_key`,
`the_admission_binds_the_key_across_remote_and_inline_starts`,
`an_inline_attempt_in_flight_refuses_a_remote_admission_of_its_key` and
`a_returned_claim_frees_its_key_and_an_admitted_one_survives_a_restart`.
The Postgres twins are `pending_keyed_row_on_an_unpolled_queue_holds_no_slot`,
`returned_claim_frees_its_key_slot` and
`per_key_concurrency_cap_enforced_across_fleet`.

The SQLite `PATCH` of a workflow concurrency override now raises the stored
limit of each open run of the type on every file, as the Postgres raise pass
lifts each live task row. A clear raises it to the code limit, and no raise
lowers it. Before, a clear left each live run at the lower limit of its
start, and `concurrency_raise` reported no raised run. A claim of the
decision of a paused run also no longer gives its admitted body the slot
back, so the body passes the slot gate again after the resume. The SQLite
tests are `the_raise_pass_lifts_live_runs_only`,
`a_lower_limit_changes_no_run`, `a_newer_change_stops_the_raise`,
`a_cleared_override_raises_to_the_code_limit`,
`a_raise_on_a_tenant_file_reads_the_control_file`,
`a_cleared_override_raises_live_runs_to_the_code_limit` and
`a_claim_during_a_pause_gives_the_admitted_body_no_slot`, with the plugin
tests `a_higher_limit_admits_waiting_starts` and
`clearing_a_lower_limit_admits_waiting_starts`. The Postgres twins are
`the_raise_pass_lifts_waiting_rows_only`, `a_lower_limit_changes_no_row`,
`a_newer_change_stops_the_raise`,
`a_cleared_override_raises_to_the_code_limit`,
`a_raise_on_another_shard_waits_for_the_override_lock` and
`a_resumed_run_waits_for_its_key`. The shared rule
`raised_concurrency_limit` has the unit test
`a_raise_targets_the_effective_limit`.

The publish of a remote task again bounds a concurrency key at its cap. It
counts the published tasks of the key that wait for an admission, by the
shape rule that a later paragraph gives. Before, one pass could put a whole
backlog of a full key in the market, and the admission then withdrew all
but one. The inline claim and the admission
still count only the started tasks, so a task in the market blocks no
inline start. The SQLite test is
`a_publish_puts_no_more_tasks_of_a_key_in_the_market_than_its_cap`. The
Postgres twin is `concurrency_cap_limits_concurrent_claims_cluster_wide`.

The input digest of a frozen SQLite run or trigger target no longer sits
in clear next to a sealed input. A plain SHA-256 of a low-entropy input
yields to a guess. The verdict now seals the digest under the event rule,
and the outbox row keeps it under the column rule of its input. The
driver and the relay open it in memory, so the fence of a changed mapping
still holds. The rotation sweep reaches the outbox digest. The SQLite
tests are `a_sealed_verdict_holds_no_plain_digest_and_keeps_the_frozen_keys`,
`a_sealed_digest_still_fences_a_mapping_change`,
`an_outbox_row_seals_its_digest_and_the_relay_keeps_the_frozen_keys`,
`a_sealed_outbox_digest_still_fences_a_mapping_change` and
`the_sweep_re_encrypts_the_outbox_input_digest`. Postgres has no frozen
path and stores no digest.

An operator pause now holds a remote task that waits in the task market and
that no file admitted. An activity hold, a queue hold and a run pause put
each such task back to `PENDING` in its file, in the transaction of the
pause. So the rules of a held pending task apply: the start budget does not
apply in the pause, and the resume credits the held time. An activity or a
queue hold keeps the total deadline. A run pause moves it by the pause span
at the resume. Before, the market sync timed such a task out with
`ScheduleToStart` in the pause, and the resume gave it no credit. The pause
count now includes it. An admitted task is not touched. The SQLite tests
are in `remote_task_pause.rs`. The Postgres twins are
`resume_credits_the_held_time_only_not_the_whole_wait`,
`schedule_to_start_is_suspended_while_paused_and_after_resume`,
`queue_pause_suppresses_only_schedule_to_start`,
`resume_shifts_scheduled_at_for_frozen_rows_only`,
`schedule_to_close_scanner_skips_paused_executions`,
`resume_shifts_schedule_to_close_at_by_pause_span` and
`pause_does_not_abort_in_flight_instances`.

A held remote task with a start and a total budget now times out with
`ScheduleToClose` at its total deadline. Before, the publish read the start
deadline first and recorded `ScheduleToStart`, unlike the inline claim and
Postgres. A run pause now also holds the total deadline of an admitted
remote task. Before, the market sync timed it out in the pause. The resume
moves that deadline by the pause span, as on Postgres. The SQLite tests are
`an_activity_hold_times_out_a_published_task_on_its_total_deadline`,
`a_queue_hold_times_out_a_published_task_on_its_total_deadline` and
`a_workflow_pause_moves_the_total_deadline_of_an_admitted_task`. The
Postgres twins are
`a_held_task_past_both_deadlines_times_out_with_schedule_to_close` and
`schedule_to_close_scanner_skips_running_tasks_of_paused_executions`.

In slot mode the schedule herd forecast, the fleet schedule decision log
and the Vantage run list now read every slot file and the control file.
Before, they read the control file only, so they missed the code schedules
and the runs of the slot files. A slot that the process cannot read makes
the herd forecast `partial` and names its shard, and the run list shows
the Postgres partial banner. The decision log fails on that slot with
`421`, as Postgres fails on a down shard. Each decision names the shard of
its file, not shard `0`. The SQLite tests are in
`schedule_fanout_parity.rs`. The Postgres twins are
`get_schedule_herd_reads_each_shard`,
`get_schedule_herd_partial_names_down_shard`,
`fleet_decisions_name_the_shard_of_each_row`,
`fleet_decisions_fail_when_a_shard_is_down`,
`ui_lists_workflows_across_shards` and
`ui_workflows_partial_shard_banner`.

A remote activity admission that loses its market row to an unclaim now
frees its slot and its rate token. The file admits a start before the row
takes the admission. A put back of the claimant or a sweep of a dead
claimant can unclaim the row between the two writes. Before, the task then
stayed `RUNNING` in its file with no process to run it. It held the slot of
its key and a rate token until its deadline. Now the market sync sees the
admitted task on a `PENDING` row and takes the admission back. The task goes
back to `PENDING` with its attempt and its reclaims, and the next claim
passes each gate again. No claimant read the admission, so no body runs
under it. A remote decision already gave back its slot in that case. The
SQLite tests are `an_admission_that_loses_to_the_put_back_frees_its_slot_and_token`,
`an_admission_that_loses_to_the_sweep_frees_its_slot_and_token`,
`a_decision_admission_that_loses_to_the_put_back_frees_its_slot`,
`a_revoked_admission_frees_the_slot_of_its_key` and
`a_revoked_admission_gives_back_its_rate_token`. Postgres keeps a claim and
its start in one row, so it has no such race. The Postgres twins are
`every_task_runs_once_under_concurrent_claims`,
`returned_claim_frees_its_key_slot` and `a_lost_lease_frees_the_key`.

A remote activity claim that goes back with no body now gives back the
rate token of its admission. A claimant that stops in its admission wait
gives back an admitted claim before the body. A claimant with no body, a
passed deadline or a damaged admission gives back its claim, and the driver
can admit it just before. Before, the driver returned such a task and kept
its token until the bucket refilled. Now such a give back clears the
admission on its `RETURNED` row. The driver then returns the task and gives
back the token of the admission. A row that keeps its admission can have
run a body, so its token stays spent. A Postgres drain release of a handler
that never ran also gives back its token. The SQLite tests are
`an_unrun_return_gives_back_its_rate_token`,
`a_stopping_put_back_of_an_admitted_claim_gives_back_its_token`,
`an_admission_that_loses_to_a_give_back_gives_back_its_token` and
`a_give_back_with_its_admission_keeps_the_token`. The Postgres twins are
`releasing_a_rate_limited_activity_refunds_its_token` and
`chaos_repro_1813_drain_releases_a_claim_that_never_started`. The twin of
`a_revoked_admission_gives_back_its_rate_token` is also
`releasing_a_rate_limited_activity_refunds_its_token`.

`HarvestPlugin::ramp_guard` now runs on SQLite. Before, the option did
nothing there. Each pass reads the active ramps of each Harvest file and
the outcome counts of each build since the step. It merges the files of one
ramp generation and judges the counts with `ramp_guard::judge`, the
Postgres rule. An abort clears the step in each file by a compare-and-swap
and retires the ids of the ramp. It writes the Postgres
`build_routing.ramp.auto_abort` audit row and counts
`harvest.build_ramp.aborted`. A failed clear is retried by the next pass.
SQLite keeps no abort marker, so a restart drops a pending clear. The
SQLite tests are in `build_routing.rs`, `sqlite/ramp_guard.rs` and
`ramp_guard_parity.rs`. The Postgres twins are
`ramp_aborts_automatically_when_target_build_fails_every_run`,
`healthy_ramp_is_not_aborted`,
`guard_merges_pools_clears_each_and_audits_once` and
`abort_does_not_clear_a_new_step_of_the_same_ramp`. `load_shed` still does
nothing on SQLite. The docs of both backends now state that gap.

The publish bound of a concurrency key on SQLite now counts by shape. The
shape of a task is its queue, its activity, its `requires` and the build of
its run. The bound counts the started tasks of the key, and each
publication of the key of the same shape. It also counts a publication of
another shape while it is younger than `REMOTE_PUBLISH_HOLD_MS`. Before, a
task that sat on a queue with no worker kept the only slot of its key in
the market. A task of the key on a polled queue then stayed `PENDING`
with no end. Postgres lets a polled worker claim it, because a `PENDING`
row holds no slot. The admission still binds the cap across all shapes.

A process that can take a task can take each publication of its shape. So
busy processes never add a task of a key to the market, and the market
holds at most the cap of a key for each shape. A young publication also
holds its key on each queue, so a freed slot publishes one task. The
SQLite tests are
`an_old_publication_keeps_the_place_of_its_key_for_its_own_shape`,
`a_young_publication_holds_its_key_on_each_queue`,
`an_unclaimed_publication_blocks_no_task_of_its_key_on_another_queue`,
`a_stale_publication_gives_way_to_the_next_task_of_its_key` and
`an_old_publication_of_another_run_build_gives_way`. The Postgres twins
are `concurrency_cap_limits_concurrent_claims_cluster_wide`,
`pending_keyed_row_on_an_unpolled_queue_holds_no_slot` and the new
`pending_keyed_row_that_no_worker_meets_holds_no_slot`.

A reset or a fork on SQLite now drops the six replay divergence keys from
the search attributes of the new run, as on Postgres. Both backends call the
shared `reset_plan::fork_search_attrs`. The SQLite outbox now takes a
`queue_name` other than `default`, and the relay starts the run on it. The
SQLite replay canary now filters on the stored queue of each run. Before,
`default` matched every run and any other queue matched none. The SQLite
tests are `a_reset_strips_the_divergence_diagnostic_from_the_fork`,
`an_outbox_start_keeps_the_queue_of_its_request`,
`the_queue_name_filter_samples_one_queue` and
`the_sample_takes_the_queue_of_each_run`. The Postgres twins are
`reset_strips_stale_nd_diagnostic_search_attrs_from_fork` and the new
`outbox_start_keeps_the_queue_of_its_request` and
`the_queue_name_filter_samples_one_queue`. The docs no longer say that a
SQLite run has no queue, that a schedule refuses a queue, or that SQLite has
no erasure. The SQLite crate doc now states the activity retry jitter gap.

A serving process on SQLite now reads the total deadline of a remote task
again after its admission wait. A poll or a slow read of the market can
bring an admission after that deadline. Before, the body then ran, and the
driver dropped its result as a timeout. Now the claim runs no body and goes
back with its rate token. The admission started the task, so the driver
times it out with `ScheduleToClose`, not `ScheduleToStart`. A remote local
activity already reads the first deadline of its run at its start, so a
late decider starts no local body. The SQLite tests are
`an_admission_read_after_the_close_deadline_runs_no_body`,
`an_admitted_claim_given_back_past_its_total_deadline_times_out_on_it` and
`a_decision_decided_past_the_chain_deadline_starts_no_local_body`. The
Postgres twins are
`batched_claim_attempt_rejects_a_deadline_that_passes_while_waiting_on_the_bucket_lock`
with
`batched_claim_attempt_never_debits_rate_limit_for_a_candidate_past_its_deadline`,
`scanner_times_out_running_task_with_expired_schedule_to_close` and
`chain_deadline_also_stops_the_claim`. A Postgres claim checks both
deadlines in its claim statement.

The Postgres suites now call each shared wire contract check that only the
SQLite suite called before. These are the reset, reset plan and invalid
point checks, the batch reset, batch start, batch job and batch preview
checks, and the DAG retry check. They also include the activity pause and
resume checks, the pinned row check, the shard health check and the check of
unparseable stored callbacks. The new check `retry_now_shape` covers the
retry-now body on both backends. The new Postgres HTTP tests are
`retry_now_over_http_advances_a_backing_off_task` and
`an_activity_pause_holds_its_type_until_the_resume`. Their SQLite twins are
`retry_now_over_http_runs_a_backing_off_task_at_once` and
`an_activity_pause_holds_its_type_until_the_resume`. Each Postgres body
matched its check on review, so no backend changes.

The serving process and the driver can disagree on the total deadline of
a remote task. A clock skew or a resume that moved the deadline can make
a claimant refuse a live admission. The driver clock and the stored
deadline now decide. An admitted task that comes back unrun keeps no
start deadline, so the next publish hands it out again. Before, the next
publish timed out such a started task with `ScheduleToStart`. A `PAUSED`
run still times out no admitted task. The SQLite tests are
`an_admitted_claim_given_back_before_its_total_deadline_keeps_no_start_deadline`
and
`an_admitted_claim_given_back_in_a_pause_past_its_total_deadline_does_not_time_out`.
The Postgres twins are the new `a_started_task_never_times_out_to_start`
and `paused_execution_retries_past_the_deadline`.

In a slot fleet with many hosts, the SQLite ramp guard and the fleet
decision log `GET /admin/schedules/decisions` now read a slot of another
host through its owner, by the inbox. Before, such a slot was a `NotOwner`
refusal. So the guard judged no ramp on any host, and the decision log
always answered `421`. Each host now reads every file, as Postgres reads
every shard. A file that still fails makes the guard judge nothing and the
decision log answer `503`, as an unreachable Postgres shard does. The new
SQLite tests are `the_guard_judges_a_ramp_over_the_slots_of_two_hosts`,
`the_decision_list_reads_a_slot_of_another_host_through_its_owner` and
`a_slot_file_that_cannot_open_fails_the_decision_list`. Their Postgres
twins are `guard_merges_pools_clears_each_and_audits_once`,
`fleet_decisions_name_the_shard_of_each_row` and
`fleet_decisions_fail_when_a_shard_is_down`.

A SQLite run stores its task queue, and two paths now read it. The stall
diagnosis named the queue `default` for the decision cycles of every
run. It now names the queue of the run, as the Postgres report reads it
from the workflow task row. A queue hold held the activity tasks of the
queue only, so the decision cycles of a run on that queue kept going. A
Postgres hold holds the workflow tasks of the queue too, because its claim
gate has no task-type guard. A SQLite hold now holds the decision cycles
of each run on the queue. A drive of a held run runs no cycle and returns
the new `RunState::QueueHeld`. The wake read skips the timers, the tasks
and the backoffs of a held run, and a run deadline still ends it. A
remote verdict whose body ran waits for the resume, as the verdict of a
paused run waits. The diagnosis of a held run reads
`workflow_queue_paused`. The new SQLite tests are
`the_workflow_task_of_a_due_run_names_the_queue_of_the_run`,
`pending_workflow_task_with_no_live_worker_reports_workflow_no_worker`,
`a_queue_pause_holds_the_decision_cycles_of_its_runs`,
`a_queue_pause_holds_the_timers_of_its_runs`,
`a_queue_hold_while_a_local_decision_is_out_keeps_its_attempts` and
`a_due_run_on_a_paused_workflow_queue_reports_queue_paused`. The test
`a_queue_pause_does_not_hold_decision_cycles` is gone, because it pinned
the old rule. The Postgres twins are
`pending_workflow_task_with_no_live_worker_reports_workflow_no_worker`,
`sleeping_timer_on_a_paused_workflow_queue_reports_queue_paused` and the
new `a_queue_pause_holds_the_workflow_tasks_of_the_queue`.

A SQLite driver no longer runs an inline cycle beside a remote decision
that waits for its verdict. A build compat pair, a new served queue or a
restart with other queues let the driver decide the run itself. The next
drive then started an inline cycle, and the decider and the driver could
both run the same admitted local activity. One fence now holds the run
until the verdict settles, the claim is cut or the claim returns. A
restarted driver runs no inline cycle before its first market sync. A
returned claim of a run that the driver now decides does not publish
again, so the next pass runs the body once, inline. The new SQLite tests
are `a_served_queue_change_runs_no_cycle_beside_the_decision`,
`a_build_compat_change_runs_no_cycle_beside_the_decision`,
`a_restart_with_the_queue_runs_no_cycle_before_the_adoption` and
`a_returned_decision_goes_back_to_the_config_of_now`. The Postgres twin is
`every_task_runs_once_under_concurrent_claims`: a workflow task is one row
that one worker claims, so no config change starts a second claim.

The adoption wait of a restarted SQLite driver now holds only a run with
an open local activity, because only such a run can carry an admitted
body. Each other run runs inline before the first market sync, also while
the market cannot be reached. An inline cycle that runs an admitted body
now drops its admission. Before, the run held the slot of its key in each
later wait, such as a timer, and blocked the other runs of the key. The
new SQLite tests are
`an_inline_body_after_a_return_frees_the_slot_of_its_key`,
`an_inline_body_after_a_settle_frees_the_slot_of_its_key` and
`a_restart_runs_a_run_with_no_open_local_before_the_adoption`. The
Postgres twin is `a_lost_lease_frees_the_key`: a run in a timer wait holds
no claimed workflow task.

A SQLite decider now freezes each completion trigger target for the close
that the settle of the driver seals. A pending cancel seals `CANCELLED`
over a cleanup that completes, fails or fails its task, and a deadline that
passes during the decision seals `TIMED_OUT`. A result past the depth cap
seals `FAILED`. Before, the decider froze the targets of the outcome of the
body only. So a target type that only the decider registered started with
no quota key, no concurrency limit and no run timeout. The inline settle
and the decider now read one rule in
`crates/autumn-harvest-sqlite/src/runtime/sealed_close.rs`. The frozen
targets hold for each seal of the settle, also the deadline gate and the
seal after an error. The new SQLite tests are in
`remote_frozen_triggers::closes`. The Postgres twin is
`a_cancel_trigger_target_start_takes_the_declared_values`: the worker that
seals the run fires each trigger with its own registry.

In a slot fleet with many hosts, more SQLite fleet reads now reach a slot
of another host through its owner, by the inbox. Before, such a slot was a
`NotOwner` refusal. The build routing read named it as a shard error. The
summaries, the scaling signal and the admission views answered `421`. The
run count, the paused-queue list, the dead-letter list and the quota view
answered `partial`. Each read now sends a read-only front op through
`fanout::owner_files`, so each host reads every file, as Postgres reads
every shard. A file that still fails keeps the Postgres answer of its
route: `503` for a hard read, `partial` for a soft read. The run history
`GET /admin/schedules/{id}/runs` now names the shard of the file that it
read, not shard `0`. The other fan-out reads still answer `partial` for a
slot of another host, and the slot-mode docs name each of them. The new
SQLite tests are in `sqlite_plugin_slots/owner_read_parity.rs`. Their new
Postgres twins are `build_routing_reads_each_shard`,
`summaries_read_each_shard`, `scaling_signal_reads_each_shard`,
`admission_reads_read_each_shard`,
`schedule_runs_name_the_shard_of_the_schedule`,
`workflow_count_reads_each_shard`, `paused_queues_read_each_shard` and
`dead_letters_read_each_shard`.

Both backends now test both body shapes of an activity pause and resume.
Before, the SQLite test sent a pause with no body, and the Postgres test
sent `{}`. The new Postgres test `an_activity_pause_and_resume_take_no_body`
sends no body, and its SQLite twin
`an_activity_pause_takes_an_empty_json_object` sends `{}`. The docs of both
backends now state two SQLite gaps with their port issue, #3195:
`load_shed` sheds no start, and a dispatched activity retries with no
jitter.

A SQLite queue hold now holds only what a Postgres hold holds. The held
decision cycles of a run stopped its activity tasks of another queue too,
so such a task ran only after the resume and timed out on its start
budget. The drive of a held run now runs those tasks, and the wake read
counts them again. A held verdict and an admitted local activity of a
held run held a slot of the concurrency key of the run, so a run of the
key on another queue waited for the resume. They now hold no slot, and
the admitted body passes the slot gate again after the resume. The held
count, the paused-queue list and the resume count the held decision
cycles too, as Postgres counts its `PENDING` workflow tasks. A run counts
when its next drive has work: a first drive or a staged signal. The new
SQLite tests are `a_queue_hold_runs_the_activity_tasks_of_another_queue`,
`a_queue_pause_counts_the_held_decision_cycles`,
`a_held_verdict_of_a_held_queue_frees_the_slot` and
`a_held_queue_with_an_admitted_body_frees_the_slot`. Their Postgres twins
are the new `a_queue_pause_does_not_hold_the_activity_tasks_of_another_queue`
and `a_held_queue_holds_no_slot_after_its_task`, and a resume count check
in `a_queue_pause_holds_the_workflow_tasks_of_the_queue`.

A SQLite remote result that comes back while its run is paused is now kept,
past the total deadline of its claim too. Before, the driver compared the
result with the deadline that the pause had not moved yet, and timed the
activity out. A resume could not bring the result back. A failed remote
attempt in a pause now retries, as the Postgres retry path skips a `PAUSED`
run. Each total deadline check of the remote path reads one rule in
`crates/autumn-harvest-sqlite/src/pause.rs`: a paused run has no total
deadline in force, and after the resume the moved deadline applies. The
start-to-close and the heartbeat timeouts still apply in a pause. The new
SQLite tests are in `remote_close_pause` and `inline_close_pause`, and two
unit tests in `worker`. The Postgres twin is
`pause_tests::a_result_in_a_pause_past_the_total_deadline_is_kept`.

Two new SQLite tests pin remote paths. The test
`remote_frozen_triggers::closes::a_refused_recorded_fork_starts_no_failure_target`
fails a recorded fork remotely with the refusal of its record. A recorded
fork fires no completion trigger, so no target starts. Its Postgres twin is
`fork_tests::only_a_recorded_fork_suppresses_completion_notifications`. The
test `a_remote_result_inside_the_moved_total_deadline_is_kept` sends a
remote result inside the total deadline that a resume moved. A resume that
moves no deadline of an admitted task fails it. Its Postgres twin is
`pause_tests::resume_shifts_schedule_to_close_at_by_pause_span`.

A SQLite remote success that comes back in a workflow pause no longer
trips the circuit breaker of its serving process. Before, the serving
process compared the result with the total deadline of the publish. A
pause or a resume moves that deadline, and the serving process cannot see
either one. So it counted a retryable failure for a result that the driver
kept, and an open breaker could defer or fail other valid calls. The
serving breaker now counts no total deadline overrun. It hears the result
of the body, and a silent attempt and a start-to-close overrun still count
as failures. The driver of the file alone decides a total deadline
timeout. The new SQLite tests are in `remote_close_pause`. The Postgres
twin `pause_tests::a_result_in_a_pause_past_the_total_deadline_is_kept`
now asserts that the worker breaker counts no failure.

A remote settle no longer starts a completion trigger target with no
limits when the decider could have frozen them. An operator can add a
trigger or change its target type between the publish and the settle. The
decider then froze nothing, and a driver of an older build can lack the
type. Such a start waits in the outbox with the new `awaits_type` mark.
The relay backs off until the driver registers the type, then starts the
target with its quota key, concurrency limit and run timeout. The same
rule holds for a close that the decider did not plan, such as a history cap
failure, when a decider of an older build froze the type for another close
of the trigger.
The wait ends after 10 minutes, because a driver can never register the
type. The relay then starts the target with no declared values, as a
Postgres worker starts a type that it does not register. A trigger that the
decision held, with no frozen target of its type, starts at once in the
same way. The tests are in `remote_frozen_triggers::late`. The Postgres
twin is
`run_defaults_start_paths_tests::an_inline_target_of_a_type_the_worker_does_not_register_takes_no_declared_values`.

A trigger target that waits in the outbox for its type now meets the input
schema of that type. The fire had no schema of the type, so it passed each
input. Once the driver registers the type, the relay checks the input with
the shared fire plan rule `check_target_input`. An input that breaks the
schema starts nothing. The pair keeps no fires row, and the fire counts
`validation_failed`, as a fire that the schema refuses at the terminal. A
wait that ends with no registration has no schema, so the target starts
with no check, as a Postgres worker starts a type that it does not
register. The tests are in `remote_frozen_triggers::late`. The Postgres
twins are `completion_triggers_integration::test_trigger_evaluations_schema_validation`
and
`run_defaults_start_paths_tests::an_inline_target_of_a_type_the_worker_does_not_register_takes_no_declared_values`.

A SQLite remote local attempt that ends in a workflow pause past the run
deadline is now kept. Before, the decider compared the end of the body
with the run deadline of the publish, and dropped the attempt. That
deadline is frozen, and a pause suspends the real one. So the verdict read
as stale, and after the resume the next decision ran the body again, also
with one attempt. The decider now keeps each attempt that ran, and the
driver applies the deadline in force at the settle. A paused run holds the
verdict, and after the resume the moved deadline applies. The local
activity keeps its own attempt budget. The new SQLite tests are
`remote_decision_settle_retry::a_local_attempt_that_ends_in_a_pause_past_the_run_deadline_is_kept`
and `inline_close_pause::no_pause_lands_in_an_inline_local_body`. The
Postgres twin is
`pause_tests::a_local_attempt_in_a_pause_past_the_run_deadline_is_kept`.

A remote verdict now carries the policy of each target type of the held
completion triggers that the decider registers, with no state and no
input. Before, the decider froze a target only for a close that it
planned. A trigger whose state no planned close reaches had none, for
example a `FAILED` trigger of a body that completed and then reached the
history cap of the driver. A driver that lacked the type then started the
target with no quota key, no concurrency limit and no run timeout. The fire
now reads the frozen policy when no frozen target matches. It resolves the
keys of its input with the key expressions of the decider, through the
shared rule of a registered policy, and checks the input with the schema of
the decider. A history cap failure of a failed body now starts its target
at once with that policy too, and no longer waits in the outbox. The new
field `target_types` has a serde default, so a verdict of an older decider
still parses and reads the registry of the driver. A Postgres worker writes
the terminal with its own registry, so it has no such window. The tests
are `remote_frozen_triggers::late::a_history_cap_failure_of_a_completed_body_starts_the_target_with_the_declared_values`
and `remote_frozen_triggers::late::a_history_cap_failure_starts_a_type_that_only_the_decider_registers`.

A SQLite queue hold now holds the remote decisions that the task market
published before the hold. Before, a decider could still claim such a
decision, and a decision that carried an admitted local body ran that body
in the hold. A Postgres claim takes no workflow task of a held queue. Now
the hold withdraws each unpublished decision of the queue, and the market
sync withdraws each pending decision row of a held queue. The driver
refuses the admission of each claim of a held queue. A claim of a decision
with an admitted local body now waits for that admission, as a keyed claim
waits. After the resume, the run publishes again, and each decision decides
once. The new SQLite tests are
`decision_hold_tests::a_decision_published_before_a_hold_is_not_claimed_in_the_hold`,
`decision_hold_tests::a_hold_refuses_the_admission_of_a_claimed_keyed_decision`,
`decision_hold_tests::a_hold_runs_no_admitted_body_of_an_unkeyed_claim`,
`remote_decisions::a_queue_hold_refuses_the_admission_of_a_claimed_body_decision`,
`remote_decisions::a_queue_hold_withdraws_an_unpublished_decision` and
`remote_decision_concurrency::a_queue_hold_refuses_the_admission_of_a_claimed_keyed_decision`
and `remote_decision_concurrency::a_queue_hold_keeps_the_claim_of_an_older_driver`.
A claim that needs no admission, such as one of an older driver, keeps
its decision in the hold, so no body runs twice. The Postgres twin is
`queue_pause_tests::a_queue_pause_holds_the_workflow_tasks_of_the_queue`.

Each failed task of a remote verdict now carries the policy of each target
type too. Before, a body that passed the workflow task budget, a verdict
that did not seal and a decision whose targets did not resolve sent no
policy. A cut at the strike threshold, a pending cancel or a run whose local
body ran then closed the run, and a target type that only the decider
registers started with no quota key, no concurrency limit and no run
timeout. The cut settle and the settle of a verdict that did not seal now
read the frozen policy of each target type, as each other settle does. A
frozen policy holds no payload, so a verdict that did not seal keeps it. A
Postgres worker writes the terminal with its own registry, so it has no
such window. The tests are
`remote_frozen_triggers::failed::a_threshold_cut_starts_the_target_with_the_declared_values`,
`remote_frozen_triggers::failed::an_unsealed_result_under_a_cancel_starts_the_target_with_the_declared_values`
and `remote_frozen_triggers::failed::an_unsealed_local_body_starts_the_target_with_the_declared_values`.

Three follow-ups on the SQLite task market. First, the driver of a file
now counts an attempt past the total deadline of its publish on its own
circuit breakers. The serving process cannot see a pause, so it counts
nothing for such an attempt, and the result says so. A total deadline
timeout of a started body counts one failure at the driver, as the Postgres
timeout enforcer counts a timeout of a started handler. A run that never
paused now trips the breaker again. Second, a remote local body that the
frozen deadline of its decision cut has no result. When a pause moved the
deadline in force past the cut, the settle commits no attempt for it, and
the next decision runs the body again. Before, the cut landed as a failed
attempt. The decider now cuts no body at that deadline, see below. Third, a queue hold now keeps the claim of a
decision that waits for a body admission only, with no admission. A
decider of an older build reads no body admission and can run that body,
so its verdict now waits for the release and settles. The new SQLite tests are
`remote_close_pause::a_remote_success_past_the_deadline_of_a_running_run_trips_the_driver_breaker`,
`remote_close_pause::an_expired_running_claim_trips_the_driver_breaker`,
`remote_close_pause::a_shared_registry_counts_one_failure_for_an_overrun`,
`remote_close_pause::a_failure_in_a_pause_past_the_publish_deadline_counts_at_the_driver`,
`remote_decisions::a_queue_hold_keeps_the_body_claim_of_an_older_decider`
and `decision_hold_tests::a_hold_keeps_the_body_claim_of_an_older_decider`.

A Postgres local attempt that ends in a pause is now kept. The body runs
outside a transaction, so an operator can pause the run while it runs. The
pause took the event id that the attempt expected. The append of the attempt
then failed on that id, and the cycle re-drove. So the attempt was lost, and
the body ran again after the resume, past its attempt budget. Now the append
takes the run row lock and goes after each pause or resume marker, which
replay passes over. Another event on that id still re-drives the cycle. The
SQLite decider keeps such an attempt too. The test is
`pause_tests::a_local_attempt_in_a_pause_past_the_run_deadline_is_kept`. The
test now pauses the run from the test thread while the body waits, so the
pause and the deadline no longer race the claim.

A SQLite remote local body now runs on its own attempt budget. Before, the
decider also bounded the body by the first deadline of the decision. That
deadline is frozen at the publish, and the decider cannot see a pause. So
a pause in the body let the stale deadline cut the body too early, also
within its own attempt timeout. The decider still starts no attempt past
that deadline. The driver applies the deadline in force at the settle: a
run past it ends `TIMED_OUT`, and no result lands. A Postgres local attempt
is bounded by its own budget too, and the timeout scan ends the run. An
inline SQLite attempt still stops at the run deadline, because no pause
lands in an inline body. The SQLite tests are
`remote_decision_settle_retry::a_local_body_that_outlives_the_frozen_deadline_in_a_pause_completes`,
`remote_decision_settle_retry::a_local_body_past_the_run_deadline_with_no_pause_ends_timed_out`,
`remote_decisions::the_chain_deadline_ends_a_run_past_a_remote_local_attempt`
and `remote_decisions::an_earlier_chain_deadline_ends_a_run_past_a_remote_local_attempt`.
The Postgres twin is
`pause_tests::a_local_attempt_in_a_pause_past_the_run_deadline_is_kept`.

The tree read now bounds the relay rows of a child that waits for its
start. Before, each level loaded every such row of its frontier, so one
parent with a large relay backlog made a small `max_nodes` read load and
sort that whole backlog. Each level now reads at most one row past the
remaining budget of these rows from each shard or slot file, in a stable
order. A full window marks the tree as truncated with the reason
`max_nodes`, as a full window of child runs does. The leaf probe now
reads only the parents of these rows. One rule, `FetchWindow` in
`crates/autumn-harvest-plugin/src/lineage.rs`, sets the window for both
backends. The tests are
`a_pending_backlog_past_max_nodes_truncates_the_tree` on each backend,
`the_pending_start_read_stops_at_its_window` on each backend,
`the_pending_start_read_carries_its_window_as_a_limit`,
`the_fetch_window_is_one_row_past_the_remaining_budget` and
`a_full_window_of_pending_starts_truncates_within_the_budget`.

The tree read tests of the relay window now fail when the window is not
passed. The earlier backlog tests pass with an unbounded relay read too,
because the walk itself cuts the rows past the budget.
`the_relay_rows_of_a_level_stop_at_the_fetch_window`, on each backend,
puts a cycle row and the real child in the window and one more row past
it. The tree must report the cut with no parent named. A read past the
window names the parent, and a read without the saturation check reports
no cut.

A pause that lands in a Postgres local attempt now stops the cycle after
that attempt. The attempt goes after the pause marker, as before. When the
pause still holds, the cycle parks the run. Before, the cycle went on in the
pause: a retry ran after its backoff, or the re-drive ran the next local
activity. The resume now runs the next body. The SQLite decider runs one
attempt per decision, and the settle of a paused run holds the verdict, so
the two backends agree. The Postgres tests are
`pause_tests::a_pause_in_a_failed_local_attempt_holds_the_retry` and
`pause_tests::a_pause_in_a_local_attempt_holds_the_next_local_activity`. The
SQLite twins have the same names in `remote_decision_settle_retry`.

A pause that lands in the backoff of a Postgres local retry now holds the
retry too. The failed attempt commits before the pause, so no pause marker
comes before the next attempt. The cycle now reads the run state after the
backoff and parks a paused run before the retry body starts. The SQLite
inline path ends the drive at a backoff, and a paused run runs no cycle. A
pause there lands between two drives only, because the driver holds the
writer lock of its file while an inline body runs. The Postgres test is
`pause_tests::a_pause_in_a_local_backoff_holds_the_retry`. The SQLite
inline twins are in `inline_close_pause`:
`a_pause_in_a_local_backoff_holds_the_retry`,
`no_pause_lands_in_a_local_body_before_the_next_one` and
`no_pause_lands_in_a_failing_local_body_before_its_retry`.

A `/workflows/{id}/children` page now reads at most one window of the
relay rows that wait for their start, on both backends, in page mode and
with `?depth`. It loaded every such row of the parent before. The relay
read takes the page size plus one, the cursor, the name filter and the
order of the page. A status filter without `PendingStart` reads no relay
row. A row whose child a shard holds already drops, and only then does
the page read the next window, so the order, the next cursor and the
filter results stay the same. On Postgres, one query for each target
shard replaces one existence query for each relay row. `PendingPage` in
the plugin lineage module holds the rule for both backends. The SQLite
test `a_children_page_reads_one_window_of_relay_rows` puts a corrupt
relay row past the window, and failed with the old read. Its Postgres
twin has the same name. A view in that twin makes a read of the row past
the window fail, and the twin failed with the old read too. The store
tests are
`the_pending_start_page_read_stops_at_its_window` on each backend and
`the_pending_start_page_read_carries_its_cursor_filter_and_window`.

A `/workflows/{id}/tree` level no longer shows a started child as
`PENDING_START`. The relay creates a child before it marks its relay row.
That child can lie past the bounded window of its level, while its relay
row is inside the relay window. The level took its absence as proof that
the child had not started. The synthetic row also took the record time of
the relay row, so it could take the node of an older real run. Each level
now asks the target shard or slot file of each relay row that it does not
list, with one bounded read for each target. A row whose child the target
holds drops. A target that fails keeps the row and makes the tree
partial. `children_by_target` in the plugin lineage module holds the rule
for both backends. Postgres reuses `load_existing_execution_ids`, and
SQLite adds `existing_executions` with the front op `ProbeExecutions`.
The test `a_tree_level_drops_a_relay_row_whose_child_is_past_its_window`
on each backend proves it. The SQLite test failed on the old code. The
unit tests are `the_unlisted_children_group_by_their_target_shard` and
`the_existence_read_names_the_runs_that_the_file_holds`.

A `/workflows/{id}/tree` level drops a relay row only when the window of
its target shard or slot file came back full. A level reads the child
runs before the relay rows, so the relay can create a child between those
reads. The check then found that child and dropped its row, and the tree
showed no node for it, with `truncated` false. A row whose target window
is not full now stays as `PENDING_START`, as before the check. A full
window marks the level truncated, so a child that a drop hides there
still counts as cut. `cut_by_window` in the plugin lineage module holds
the rule for both backends. The test
`a_tree_level_keeps_a_relay_row_whose_target_window_is_not_full` on each
backend proves it, with the unit test
`only_a_full_target_window_checks_its_relay_rows`. The backend docs no
longer say that the tree never shows a started child as `PENDING_START`.

A remote attempt past the total deadline of its publish now records its
attempt metrics at the driver of its file. The serving process read the
frozen deadline of the publish, and it cannot see a workflow pause. So a
success inside a deadline that a pause moved recorded a failed attempt
and `harvest.activity.failed`, though the settle kept the completion. Now
the serving process records no such attempt. The driver records it after
the finalize, by the deadline in force, with the build of the serving
process. A success inside the moved deadline records one completed
attempt. A success past it records one failed attempt with the timeout
error type, once. A heartbeat and a start-to-close timeout still record
on the serving process. `RemoteResult::served_build` carries the build.
The Postgres worker records one completed attempt for a result in a
pause, and `pause_tests::a_result_in_a_pause_past_the_total_deadline_is_kept`
now checks it. The new SQLite tests are
`remote_close_pause::a_remote_success_inside_the_moved_deadline_records_no_failed_attempt`,
`remote_close_pause::a_remote_success_in_a_pause_records_no_failed_attempt`,
`remote_close_pause::a_remote_success_past_the_moved_deadline_records_one_timed_out_attempt`
and `remote_close_pause::a_remote_failure_inside_the_moved_deadline_records_its_own_error_type`.
Each one failed on the old code. The tests
`remote_close_pause::a_remote_start_to_close_overrun_records_on_the_serving_process`
and `remote_close_pause::a_silent_remote_attempt_records_on_the_serving_process`
keep those timeouts on the serving process.

A SQLite canary probe now starts its run on its probe queue, as on
Postgres. The probe schedule of the SQLite plugin set no queue, so each
probe run went to `default`. With the task market, a process that served
only `default` then decided the probe of another queue. So the probe did
not test the decision path of the queue that it names. Now each probe
schedule stores its queue, and a SQLite file still fires it once per slot.
The SQLite test `canary_parity::a_fired_probe_runs_on_its_probe_queue`
failed on the old code. Its Postgres twin in `canary_integration.rs` has
the same name.

A `/workflows/{id}/children` page no longer loses a child that the relay
created between its two reads. The page reads the child runs before the
relay rows. On Postgres the page then dropped each relay row whose target
shard held its child. A child that the relay created between the reads was
in neither result, and the page said `complete`. On SQLite such a child
showed as `PendingStart` with a stale status. Now each backend reads the
run of that child from its target, in one read for each target. The run
takes the place of its relay row, past the filters and the cursor of the
page. So the order, the next cursor and the filter results stay the same
without the race. `split_held` in the plugin lineage module holds the
rule. `load_workflow_children_by_id` and `SqliteReader::child_runs_by_id`
read the runs. A `?depth` read keeps such a row as `PendingStart`, as a
tree level does. The test
`a_children_page_shows_a_child_that_its_child_read_did_not_list` on each
backend proves it, with the unit test
`a_held_run_takes_the_place_of_its_relay_row`. Both route tests failed on
the old code: Postgres lost the child, and SQLite showed it as
`PendingStart`.

A remote attempt that the market times out at its total deadline now
records its failed attempt on SQLite. The market can expire a started claim
before its result lands. Its serving process read the deadline of the
publish as passed, so it recorded no attempt, and the late result found no
current claim. So the attempt recorded nowhere. The expiry now records one
failed attempt and one `harvest.activity.failed` on the driver, with no
build, as the Postgres timeout enforcer does. The test
`remote_close_pause::an_expired_running_claim_records_one_timed_out_attempt`
failed on the old code.

A SQLite settle that fails no longer counts a remote result twice. The
market keeps a result whose settle fails, and it settles the same result
again. A retryable failure past the deadline of its publish, in a pause,
counted on the breaker of the driver before the finalize. So each failed
settle counted one more failure, and could open the breaker. Now the count
follows the commit of the finalize, as the attempt metrics already did. A
lost claim counts nothing, as on Postgres. The same rule now holds for a
remote cut decision at the threshold. A failed seal of that cut kept the
decision, and its retry added a second strike and a second
`harvest.workflow.task_timeout`. Now the retry seals at the strikes of the
first try. The SQLite tests
`a_failed_settle_of_a_paused_failure_counts_the_driver_breaker_once` and
`a_failed_threshold_seal_counts_the_remote_cut_once` failed on the old
code. A Postgres worker counts its breaker once, after its result write
applies, and a Postgres cut counts one timeout of a decision. So Postgres
needs no change.

The Status of ADR 0026 now names the second limit of slot mode. Each
SQLite file keeps its own fairness weights and build routing, so decision
9 is only partly built. The SQLite metrics docs now say that
`harvest_queue_active_workers` is a fixed `1`, not a count of live
workers. The canary docs no longer say that a SQLite file has no shard.

A remote attempt whose claim a cancel, a reset or an operator fail-now
takes now records its attempt on SQLite. The serving process records no
attempt for a result past the deadline of its publish, and leaves it to
the driver. When such a path took the claim first, the settle found no
current claim, so the attempt recorded nowhere. The driver now records the
outcome of the body, with the build of the serving process, as the
Postgres worker does when such a path takes its claim. The market can
settle one result twice. So the finalize, the market expiry and this
settle each mark the claim in the new column
`harvest_tasks.remote_attempt_recorded`, and the attempt records once. The
SQLite tests `a_cancel_that_takes_a_remote_claim_records_one_attempt`,
`a_reset_that_takes_a_remote_claim_records_one_attempt` and
`a_fail_now_that_takes_a_remote_claim_records_one_attempt` failed on the
old code. The new Postgres suite `lost_claim_attempt_metrics_tests` holds
their twins.

The SQLite test `a_sibling_probe_does_not_block_a_request` no longer reads
a clock. It timed nine reads of a run that a sibling process drives, and
failed on a loaded CI runner. Reads of 64 ms there took no lock retry,
which waits 100 ms. A local count found no held try of the lock in the
nine reads. The new `watch_lock_retries` in `autumn-harvest-sqlite` counts
each try of this process that finds the lock of a file held. The test now
asserts that the count stays at zero. It failed with 45 held tries when
the fleet opened the file with no probe. The unit test
`a_watch_counts_each_held_try_of_an_open` proves the counter.

A `/children` page now counts each held run toward its relay window, on
both backends. A held run is the run of a child whose relay row still
waits. A page showed such a run in place of its row, but counted only the
waiting rows. So a backlog of these rows made a page of one child read
each window of the backlog and keep each run in memory. `PendingPageRows`
in the plugin lineage module now holds the rule for both backends. A run
counts when it sorts at or before the last relay row read. The page keeps
at most one window of runs, so the order and the next cursor stay the
same. The tests `a_children_page_counts_its_held_runs_toward_its_window`
(Postgres and SQLite) failed on the old code: the page read a refused
relay row past its window and turned `partial`. The lineage unit tests
of the same name and
`a_held_run_past_the_last_relay_row_does_not_fill_the_window` prove the
count and the cut.

The `/children` held-run count bounds fewer pages than the paragraph above
says. A run that the cursor or a status filter leaves out is not a row of
the page, so it does not count. A waiting row past it can still be a row of
the page. So with a backlog of relay rows whose runs exist, a page with a
cursor, or with `?status=PendingStart`, can still read many windows. Each
window costs one relay query and one target query. The page result and the
memory bound of one window of runs hold on both backends. The docs of
`PendingPageRows`, `docs/sharding.md` and `docs/sqlite-backend.md` now say
so. The lineage unit tests `a_run_before_the_cursor_does_not_fill_the_window`
and `a_run_that_the_status_filter_leaves_out_does_not_fill_the_window` prove
that such a run does not hide the waiting row past it.

The SQLite test `a_children_page_shows_a_child_that_its_child_read_did_not_list`
failed now and then under load. The drive pass drives each `RUNNING` run,
so a slow pass completed the fixture run of the test mid-test. The fixture
run now has a far retry backoff, so it stays `RUNNING`.
