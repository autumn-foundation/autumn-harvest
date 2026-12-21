## Phase X.Y — SQLite parity: audit export, dead letter routes, replay of a cancelled wait and the fleet fence (issue #2019)

Part of epic #2019. The plan is `docs/design/DESIGN-2019.md`. This PR
follows #3134.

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

**The dead letter routes run on the SQLite plugin (issue #2949).** The
SQLite plugin now serves `GET /dead-letters`, `/dead-letters/aggregate`, the
bulk replay and discard, the single replay and `POST /dlq/redrive`, with the
Postgres bodies, status codes and audit rows. Before, these routes answered
`501`. A tenant route reads and changes the file of its tenant only.
`GET /admin/preflight` runs the Postgres `dlq_read_access` check. A
retention purge now keeps the source of a `FAILED` recorded fork with a dead
letter, as on Postgres. Tests: `dead_letters` and `fork::retention_` in the
SQLite suite, and `dlq_parity` and
`preflight_reports_the_dead_letter_check` in the SQLite plugin suite.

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

**A fleet Harvest file fences each commit (issue #2949).** ADR 0026 records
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

**Shared shard rules (issue #2949).** The new module
`autumn_harvest::shard_rules` has no `db` gate, so each backend can place a
run by the same rules. `plan_start_shard` holds the shard choice of the
Postgres start handler: the pin, the route by key or by workflow id, and the
id mint with its cap. The Postgres start, signal-with-start, batch start,
manual schedule trigger and body-rejection probe call it. Postgres
behaviour does not change. `fleet_slot_shards` gives the fleet slots of a
shard count. `scheduled_fire_exec_id` takes the fire encoding of the
backend. The pure fan-out merge, by-id delivery verdict, continue-as-new
slot checks, worker coverage and worker liveness rules move there too. Their
old paths re-export them. Tests: `shard_rules::tests`, with the start
handler body as the oracle.

**A Harvest file can claim its fleet slot (issue #2949).** A SQLite file
now has a `harvest_shard_identity` row with its slot and key name.
`SqliteRuntime::claim_shard` writes it once. A later claim of another slot
or key answers `SqliteError::ShardMismatch`. A slot outside `0..=65534`
answers `SqliteError::InvalidShardSlot`. A claimed file mints each exec id
on its slot: a start, a retry, a continue-as-new, a fork, a reset, a rerun,
a held start, a schedule fire and a child. With a router from
`SqliteRuntime::set_shard_router`, a start with no business id takes its
workflow id from `plan_start_shard`, so the id routes back to the file. An
unclaimed file keeps `UNENCODED` ids, and its children now do too. They
carried shard 0 before. The workflow context of a SQLite drive gets the
slot as its current shard and an explicit empty router. It never reads the
Postgres process router, so a non-default child placement keeps its
`Config` refusal and writes nothing. Each new history replays with
`ReplaySucceeded`. Tests: `shard_identity` in the SQLite suite and
`shard_identity_parity` in `sqlite_plugin`.

**A minted workflow id always routes back to its shard.** On both
backends, `plan_start_shard` mints a random id until it hashes to the
target shard. The cap was 10000 tries. At 16384 slots that cap failed for
about half of the mints, and the plan then kept an id of another shard. A
later start that named that id missed the run. Now the cap grows with the
shard count (`mint_cap`), and each try stops at the first shard that
outranks the target. A mint that still fails answers
`ShardPlacementError::MintExhausted`: `503` on Postgres `POST
/workflows/{name}/start`, and `SqliteError::MintExhausted`, also `503`, on
SQLite. A batch item with a failed mint is rejected alone. The fork id
derivation uses the same rule. Tests: `shard_rules` and
`fork_plan::request` unit tests, and `shard_identity` in the SQLite suite.

**Slot mode spreads one app over many Harvest files (issue #2949).**
`HarvestPlugin::sqlite_slots(n)` or `[harvest.sqlite.slots] shard_count`
builds a named fleet, `harvest`, with one Harvest file for each slot of
`fleet_slot_shards(n)`. Each slot file claims its slot and opens behind the
write fence. With `[database.fleet.ownership]`, the slot fleet joins the
slot ownership of the app, and a slot of another host answers `421`. A
start on `POST /workflows/{name}/start` takes its slot from
`plan_start_shard`. An exec id routes to its slot file, and `UNENCODED`
routes to the control file. A by-id lookup reads the hash slot first, then
each file. It answers `503`, never a false `404`, when it finds no live run
and a slot could not be read. A read never creates a slot file. The other
routes stay on the control file. Slot files have no replica. The control
database now has a `harvest_fleet_layout` row. A boot that changes the
mode or narrows the shard count fails. The build refuses `sqlite_slots`
with `sqlite_per_tenant()`, and split and external mode refuse it. A tenant
file now claims its routing slot and key name, so tenant runs mint ids on
their slot. Tests: `sqlite_plugin_slots`, and two new tests in
`sqlite_plugin_fleet`.

**Every start surface of slot mode routes to its slot (issue #2949).**
Signal-with-start and update-with-start attach to the live run of the key
on any file, as the Postgres handlers scan each shard. With no live run,
they start on the slot of `plan_start_shard`. A debounced or a batched
start goes to the slot of its key, so the hold and the run it releases
share one file. A batch start checks each item on the control file, then
starts each item on its slot in ascending slot order. An atomic batch is
atomic in each file only, as on Postgres. A slot file that does not open
rejects its items, and an atomic batch then answers the Postgres `409`. A
DAG trigger goes to the home slot of `pick_for_dag`, and the DAG run list
reads that slot and the control file. The MCP tools, the webhooks, the
connectors and the outbox relay pick the file of the matching route. A
start from one of them before the slot fleet runs answers `503`, or backs
off in the outbox. Each activity claim of the SQLite runtime now counts
once on `harvest.shard.dispatched`, under the slot of its file. New runtime
calls: `SqliteRuntime::batch_start_rejections` and
`SqliteRuntime::batch_start_at`. Tests: three new tests and a trigger test
in `sqlite_plugin_slots`, and `a_claim_counts_each_task_on_its_slot` in
the SQLite suite.

**The TLS key exchange policy runs on SQLite (issue #2941).** The SQLite
plugin now serves `GET`, `PUT` and `DELETE /admin/tls/key-exchange-policy`
with the Postgres bodies, status codes and audit rows. Before, these routes
answered `501`. The row lives in the new `harvest_tls_policy` table of the
control file. Each process reads it once per refresh interval, applies a
changed row, and keeps its policy when a read fails. `GET /admin/config`
now reports the stored row in `tls.stored`. The rules of a stored policy
move to the backend-neutral core module `tls_policy_rules`, so both
backends share them. Two Postgres defects are fixed. A change and its
success audit row now commit in one transaction, and the process applies
the policy only after the commit. Before, a failed audit insert left a
stored change with no success row. `GET /admin/preflight` now probes the
write grants on `harvest_tls_policy`. A bad body and a blank actor answer
`400` on both backends. Tests: `tls_policy` in the SQLite suite,
`tls_policy_parity` in the SQLite plugin suite, and
`a_failed_success_audit_leaves_no_stored_change` and
`a_blank_actor_is_an_audited_400` in `tls_policy_integration`.

**A caller-chosen fork or rerun key is checked in every slot file.** In
slot mode, a fork or a rerun with a `workflow_id` read only the file of its
source. So a second live run of one key could start in another slot file.
Now the route reads each other slot file, as Postgres reads each other
shard. The runtime raises that refusal after its own checks, in the
Postgres order, and with the Postgres text. A slot file that cannot be read
refuses the request with `409`. The fork refusal text moves to the core
function `unchecked_key_refusal`, and the rerun texts to `rerun_plan`, so
both backends share them. Tests:
`a_caller_key_held_in_another_slot_refuses_a_fork_and_a_rerun` in
`sqlite_plugin_slots`, and `a_fleet_refusal_binds_a_caller_key_only` and
`a_fleet_refusal_binds_a_new_key_after_the_source_checks` in the SQLite
suite.

**The replay canary runs on SQLite (issue #2946).** The SQLite plugin now
serves `POST /admin/workflows/replay-canary` with the Postgres body,
report and audit row. Before, the route answered `501`. The sample, the
selection and the fold of the reports move to the backend-neutral module
`testing::canary`, so both backends share them. On SQLite each run reads
as a run of the `default` queue. Three Postgres defects are fixed. The
canary now decodes each history and its headers with the codecs of the
registry, not the default codecs. It replays under the history policy of
the registry. A running classic DAG run no longer fails the verdict: the
canary leaves it out of the sample. `truncated` is now also set when one
shard alone holds more running runs than the sample. Tests:
`replay_canary` in the SQLite suite, `replay_canary_parity` in the SQLite
plugin suite, `replay_canary_tests` in the core suite and
`replay_canary_integration`.

**SQLite stores the chain deadline and applies the run ceilings.** Each
SQLite run now stores `chain_execution_timeout` and its chain deadline, and
carries them by the Postgres rules. A retry and a continue-as-new keep the
chain, across types too. A reset and a fork count it again from their own
start. A rerun applies the ceilings again. `SqliteRuntime::set_run_ceilings`
takes the `max_workflow_execution_timeout` and `max_workflow_chain_timeout`
of the builder, and the plugin passes them to each file. **Behaviour change:** a detached SQLite child no
longer takes the run timeout of its type, as on Postgres. A detached child
that timed out before now runs with no run deadline. The core adds
`child_chain_timeout`, the builder getters of both ceilings and
`validate_workflow_durations`, and moves the timeout rules to the ungated
module `timeout_rules`. Tests: `chain_timeout` in the SQLite suite and
`an_out_of_range_chain_timeout_fails_the_build` in `sqlite_plugin`.

**SQLite ends a run at its chain deadline.** A SQLite drive at or past the
chain deadline now ends the run `TIMED_OUT` with the Postgres error
`timeout: WorkflowChain for <name>`. When both deadlines have passed, the
chain wins, as in the Postgres scan. A signal, an update, a cancel and a
start that meet an overdue run check the chain deadline too. A chain
deadline that passes in a retry backoff ends the retry at once. The wake
read reports the chain deadline, so a closed fleet tenant opens at it, and
a run past it leaves the active run count of its schedule. SQLite now
records `harvest.workflow.timeout` and `harvest.workflow.chain_timeout`.
The runtime parity guard drops `WorkflowInfo.chain_execution_timeout`.
Tests: the enforcement tests of `chain_timeout` and
`a_chain_deadline_is_a_deadline` in the SQLite suite.

**A slot fleet refuses a cross-type continuation into a key of another
file.** In slot mode a run that continues as another type stays in its own
file, but the key of the target type can route to another slot. Before,
the driver checked its own file only, so two runs could share one key. Now
a slot file reads the control file and each other slot file, as a Postgres
worker fans out over its shards. A slot file whose target key routes to its
own slot reads the control file. A run in the control file, such as a
schedule fire, reads each slot file. A run of the key fails the
continuation with the Postgres reason. A file that cannot be read, such as
a slot of another host, fails it closed. `SqliteRuntime::set_fleet_occupancy`
takes the probe, and `SlotFileOccupancy` reads the files. The fleet builds
one probe and shares it. The Postgres verdict text moves to
`shard_rules::render_cross_shard_continue_as_new_result`, so both backends
share it. Tests: `continue_as_new::cross_slot` in the SQLite suite, and the
`a_cross_type_continuation_*`, `a_control_file_continuation_*` and
`a_continuation_into_a_key_of_the_own_slot_*` tests in
`sqlite_plugin_slots`.

**The synthetic liveness canary runs on SQLite (issue #2946).** The SQLite
build no longer refuses `HarvestPlugin::synthetic_canary`. It registers the
Postgres probe workflows, activity and retention overrides, with one
interval schedule per queue on the control file and the `default` queue.
`GET /admin/canary` answers the Postgres body from the same pure merge,
with one probe per configured queue on shard `0`, until slot files arrive.
The SQLite runtime records only `harvest.canary.*` for a probe, as on
Postgres. The run list hides the probe runs unless the filter names one,
and the count never counts them. A new partial index serves the read.
The core adds `canary::probe_queue` and `canary::exclude_canary_from_list`,
and the plugin adds `register_canary_on`. Tests: `canary_parity` in
`sqlite_plugin`, the canary tests of `engine_metrics` and `visibility` in
the SQLite suite, and `register_canary_single_writer_shape`.

**The batch history export runs on SQLite (issue #2941).** The SQLite plugin
serves `GET /admin/history/exports` with the Postgres body. The export loop,
the order, the limit, the size cap, the failures and the shard coverage move
to the shared `history_bundle` module, and each backend reads its candidates
through one source trait. `HistoryExportRun` in the core builds the export
request for both backends. The SQLite reader `history_export_rows` orders
runs by the newest event time, and the history comes from the stored replay
input. A `full` export decodes and writes one `payload.decode_read` audit
row. Three Postgres defects are fixed. The candidate read of a shard did not
filter by `shard_id`, so two logical shards on one database exported each
run twice. The fan-out read the configured pools, not the router shards, so
a router shard with no pool was not reported as unavailable. The size error
of the export sample named a route that does not exist. Tests:
`history_export_parity` and `auth_parity` in `sqlite_plugin`,
`history_export` in the SQLite suite, `history_export_integration`, and the
`history_bundle` unit tests.

**The replay sample export runs on SQLite (issue #2941).** The SQLite
plugin serves `GET /admin/history/export-sample` with the Postgres body and
manifest. Before, the route answered `501`. The stratified sample, the byte
budget, the shard population and the manifest move to the shared
`history_bundle` module. The SQLite reader `history_sample_rows` takes the
`RUNNING` and `PAUSED` runs of each type in start order, and leaves the
canary runs out by their core prefix. The file is one shard, so another
`shard_id` reads as unavailable. The cross-shard cases wait for the fleet
fan-out (issue #2949). The replay-drift gate guide named a route that does
not exist for a history over the budget. It now names the single export
route. Tests: `replay_sample_parity` and `auth_parity` in `sqlite_plugin`,
`history_export` in the SQLite suite, and
`replay_sample_export_integration`, which now checks the body shape.

**An external completion no longer deadlocks with the worker on Postgres.**
A run that waits on an external activity and wakes for another reason, such
as a timer, persists its cycle again. That persist holds the execution row.
It then locked the external task row. A completion locks the task row first,
then the execution row. The two orders closed a cycle, and Postgres aborted
one side with `deadlock detected`. When it aborted the completion, the API
caller got the error. The worker now reads the task row with no lock. Each
writer of the task state locks the execution row before it writes, so the
read still sees the committed state. SQLite is not affected: it has one
writer and no row locks. A workflow reset that races an external completion
can still deadlock. The lock-order table in `docs/architecture.md` lists it
as a known cycle, and issue #3156 tracks the fix. Tests:
`the_worker_park_read_never_waits_on_an_external_task_row` and
`the_worker_park_path_takes_no_external_task_row_lock` in
`tx_conflict_retry_tests`.

**The chain deadline now bounds the work of a SQLite drive.** A drive
awaits an activity and a local attempt serially, so no later pass can end
the run while that work runs. The bound was the run deadline only. A run
with a chain cap and no run timeout waited on a hung activity with no end.
A run whose chain deadline came first ran until its later run deadline.
Each bound now takes the first deadline of the run, and the seal names the
kind of that deadline. `RunConfig::earliest_deadline` holds the rule.
Tests: `the_chain_deadline_bounds_a_regular_activity`,
`an_earlier_chain_deadline_bounds_the_drain_before_the_run_deadline`,
`the_chain_deadline_bounds_a_local_activity_attempt` and
`an_earlier_chain_deadline_bounds_a_local_attempt` in `chain_timeout`, and
`earliest_deadline_takes_the_first_deadline_and_its_kind` in `store`.

**SQLite retention now ships each run to the history archiver.** SQLite
accepted `HarvestBuilder::history_archiver` and ignored it, so retention
removed a run with no archive. Each pass now archives each run before it
removes it, as on Postgres. The archive keeps codec ciphertext, inflates
offloaded payloads, and waits at most `archival_timeout_secs`. A failed or
a timed-out archive keeps the run and ends the pass. A dry run archives
nothing. The archive runs off the driver task, so a slow archiver delays no
run. The commit checks each run again, so a hold or a recorded fork that
lands meanwhile keeps it. The embedded API is `purge_with_archiver`, over
`select_archive_batch`, `ArchiveBatch::archive` and `commit_archive_batch`.
Both backends build the document with `HistoryExportRun::archive_request`.
`HarvestPlugin::history_archiver` forwards to the builder. Tests: the
`retention_archive` module and the fork race twins in `fork` of
`autumn-harvest-sqlite`, and `a_builder_archiver_receives_each_purged_run`
and `the_driver_keeps_driving_while_the_archiver_hangs` in `summary_parity`.

**SQLite serves `GET /workflows/{id}/archived-history` and its Vantage
page.** The route answered `501` on SQLite. It now reads the archive of a
removed run, with the Postgres admin gate, statuses, body and read-path
decode. `ui/workflows/{id}/archived-history` renders it, and the `404` page
of a missing run links an admin to it. Both backends share one fetch and
one render. Each archive document now has a `tenant` field, the tenant of
its run. A tenant-bound caller reads only the archives of its tenant on
both backends, and a SQLite tenant route reads only the archives of its
file. An archive of another tenant answers `404`. Before, a tenant-bound
caller got `403` on Postgres. Postgres also served an archive whose
`execution_id` named another run. Both backends now refuse it with `503`
and write no audit row. Tests: `archived_history_parity` in the SQLite
plugin suite, its Postgres twins in `archived_history_api_tests`,
`a_tenant_route_serves_only_the_archives_of_its_tenant` in
`sqlite_plugin_fleet`, and `retention_archive_carries_the_run_tenant` on
both backends.

**A late TLS policy change no longer undoes a newer one.** A handler
applies its change after the commit, so two changes can apply out of
commit order. On SQLite, the refresh skips an unchanged row. A late older
change then held the process on the wrong policy until the next change
or a restart. On Postgres, it held for up to one refresh. Each change
and each refresh now apply through one `RevisionFence` per app, on both
backends. The fence refuses a revision older than the newest one that it
applied. Tests:
`a_late_change_never_undoes_a_newer_revision` and
`the_same_revision_applies_again` in `pq_tls::stored`, and
`a_late_change_never_undoes_a_newer_refresh` in `sqlite::tls_policy` and
`tls_policy_integration`.

**The rules of a run-default override are shared, and SQLite stores the
overrides.** `autumn_harvest::run_default_rules` holds the checks of a
change, the merge, the delete on an empty merge and the row codec. Postgres
and the new `autumn_harvest_sqlite::run_defaults` store both call it, so the
two backends refuse the same change with the same text. The control file
gains `harvest_run_default_overrides` with the Postgres bounds, and an
older file gains it on its next open. A write joins the writer turn of its
caller, so a route can add its audit row to the same turn. No route reads
the SQLite table yet. The run-default cache had a refresh race
on Postgres: a load that started before a write-through could bring back
the old value for up to `RUN_DEFAULTS_TTL`. The workflow map now keeps a
newer write-through, as the activity map did. Tests: `run_defaults` in the
`autumn-harvest-sqlite` suite, the `run_default_rules` unit tests and
`a_workflow_load_older_than_a_write_through_keeps_the_write`.

**Each SQLite start applies the run-default overrides.** A start, a batch
start, a signal-with-start, an update-with-start, a schedule fire, a
backfill, a continue-as-new and a child now take the execution timeout,
the SLA, the chain cap, the concurrency limit and the quota caps of an
override, as on Postgres. The fleet ceilings still cap them. A fork, a
rerun and a reset keep the timeouts of their source, and take the
concurrency and quota overrides. A run in flight keeps its stored values. A standalone runtime
reloads the overrides from its file when they are older than
`RUN_DEFAULTS_TTL`. The plugin installs one cache on each runtime, and the
control driver reloads it from the control file. So a change reaches each
tenant within one TTL. `SqliteRuntime::set_run_defaults`,
`run_defaults` and `refresh_run_defaults` expose the cache. Tests:
`run_defaults_apply` and `policy_guard` in the `autumn-harvest-sqlite`
suite, and `a_control_file_override_reaches_each_tenant_within_one_ttl`.

**Each SQLite failure applies the retry override, and the attempts ceiling
holds.** A failed run now takes the `max_attempts`, `initial_interval` and
`max_interval` of the run-default override over its stored policy, as on
Postgres. So a change reaches the next failure of a run in flight. A retry
stores the policy of its source, so a clear restores the code value. A
schedule run marks its own policy with `_harvest_retry_source`, and the
override does not apply to it. A slot, a manual trigger, a backfill and a
held schedule start mark it, and a rerun keeps the mark. A row from an
older file has no mark and reads as a type policy. Before this change,
SQLite accepted `HarvestBuilder::max_workflow_attempts` and ignored it.
`RunCeilings::max_workflow_attempts` now caps the policy that each start
stores and the attempts of an override at a failure. The plugin passes the
value of its builder. A rerun refuses a stored policy that does not
decode, with the Postgres text. `rerun_plan::unparseable_retry_policy_refusal`
holds that text for both backends, and `workflow_retry::clamp_attempts`
holds the clamp. Tests: `retry_override` in the `autumn-harvest-sqlite`
suite and `the_run_ceilings_of_the_builder_reach_the_start_parts`.

**SQLite serves the run-defaults routes, and a failed audit no longer
stores a change.** `GET` and `PATCH
/admin/workflow-types/{workflow_name}/run-defaults` now answer on the
control router of the SQLite plugin, with the Postgres bodies, refusals
and audit rows. Both backends use one request, view and refusal module.
`recompute_in_flight` moves the SLA of the open runs on the control file
and on each tenant file. A file that does not open is an unavailable
shard. In slot mode only the control file moves, and each slot is an
unavailable shard. A SQLite file reads the concurrency limit at each
claim, so its raise report never has a raised task. Before this change,
the Postgres route committed the change before its success audit row. A
failed audit insert then answered `500` while the change stayed stored.
On both backends the change and its audit row now commit in one
transaction. Tests: `run_defaults_parity` in the SQLite plugin suite,
`a_failed_success_audit_leaves_no_stored_change` in
`run_defaults_integration`, the recompute tests in `run_defaults_apply`,
and the `run_defaults_recompute` tests of the fleet and slot suites.

**The SQLite admin reads report the run-default overrides.** `GET
/admin/overrides` lists each run-default override of the control file with
its actor, reason and time, and `GET /admin/config` counts it.
`GET /admin/quotas` reports the effective caps, names the stored override
and sets `override_source` to `table`. A failed read shows the cache of
the app with `override_source: cache`. Before this change, SQLite reported
`none`, which Postgres never answers. `GET /admin/concurrency` reports the
code limit, the override and the effective limit of each type. A failed
read answers `503`, as on Postgres. Both backends build these bodies with
the same steps of `overrides_api` and `api::quotas`. Shared shape checks in
`tests/support/wire_contract.rs` pin each body. Tests: `run_defaults_parity`
and `admin_read_parity` in the SQLite plugin suite, and
`run_defaults_integration`, `quota_override_integration` and
`concurrency_override_integration`.

**The SQLite runtime stores and applies the activity default overrides.**
The control file holds `harvest_activity_default_overrides`, with the
Postgres columns and table checks. `run_defaults::write_activity` stores a
change, and each reload of the run-default cache loads the activity map
beside the workflow map. A failed load keeps its own map. Each schedule
applies the override, as on Postgres: call site, then override, then code.
A typed call resolves its retry policy and its `start_to_close` in the
workflow context. The task row takes the other values, and a late
registration takes them at its first claim. A scheduled activity keeps its
stored values, and a local activity keeps the values that its event froze.
Both backends check a change, merge a patch and decode a row with the same
steps of `autumn_harvest::activity_defaults`. Tests: `activity_defaults` in the
SQLite integration suite, and
`a_kept_cycle_applies_the_activity_override_to_a_typed_call` in the core
executor.

**The SQLite runtime applies the `max_concurrent` override.** Each schedule
stores the effective cap on its task row, and a late registration stores it
at its first claim. Both backends resolve the cap with
`RunDefaultsCache::effective_activity_cap`, so an engine activity and an
activity that shares its key keep the code cap on each. A run that a
dead-letter replay or redrive puts back schedules its next task under the
current cap. `run_defaults::set_live_activity_caps` sets the cap of the live
rows of the activity in batches, and stops when a newer change replaced the
cap. One writer holds the file, so the pass reports no unresolved row. The
routes follow in a later change. Tests: `activity_cap_override` in the
SQLite integration suite, and
`effective_activity_cap_applies_the_override_only_where_it_can` in the core.

**The SQLite plugin serves the activity defaults routes.** `GET` and `PATCH
/admin/activity-types/{activity_name}/defaults` keep the Postgres paths,
bodies, refusals and audit rows, and both backends share the request, view
and refusal code. A change and its success audit row commit in one write
transaction. A change that names the cap sets the cap of the live task rows
on the control file and on each tenant file, then again at each settle
wait. `GET /admin/overrides` lists the activity overrides, and `GET
/admin/config` counts them. In slot mode the pass names each slot as an
unavailable shard. Tests: `activity_defaults_parity` in the SQLite plugin
suite, the activity cap tests of the fleet and slot suites, and the shared
shape checks in `activity_defaults_integration` and
`activity_cap_override_integration`.

**The stream routes share one core.** `autumn_harvest::progress` holds the
progress chunk types and the durable stream append rules: keep the first
chunk at an offset, never fill a hole, and latch one truncation marker at
the cap. The Postgres append now calls `plan_stream_append`. The plugin
module `stream_core` holds the SSE frames and the producer loops of
`/workflows/{id}/stream`, its `/durable` twin, the execution event stream
and the change stream. Each loop
reads from a source trait, so the SQLite routes can reuse it. The wire
bytes do not change. Tests: the `progress` unit tests in the core, the
`stream_core` unit tests, and the SSE frame checks of `wire_contract` in
the Postgres stream suites.

**The SQLite runtime stores durable progress chunks.** It dropped each
`ctx.publish_durable_progress` chunk before. Each cycle now writes its
chunks to `harvest_stream_chunks` in the cycle transaction, with the
shared `plan_stream_append` rules and the Postgres cap. A failed write
fails the cycle. A terminal or erased run takes no chunk, but the terminal
cycle keeps the chunks that it published before its outcome. A purge
removes the chunks with the run, and an erasure deletes them and reports
`stream_chunks_deleted`. `SqliteRuntime::stream_chunks_after` and
`SqliteReader::stream_chunks_after` read them. The stream routes follow
in a later change. Tests: `durable_stream` in the SQLite integration
suite, and the `bookkeeping` conformance scenario, which now compares the
stored chunks of each run.
