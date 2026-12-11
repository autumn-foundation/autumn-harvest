# Consolidation dispatcher firing: after

1000 running agents over 4 kinds. One agent in 5 is idle. The history fired every 5 minutes with 4 passes. 20000 background runs a day. The firing starts at most 4 passes.

## 7 days of history

| fixture | value |
|---|--:|
| runs | 150064 |
| consolidation passes | 8064 |
| running passes | 20 |
| running agents | 1000 |
| most passes of one agent | 9 |
| runs heap pages | 3567 |

Firing: listed 1000, idle 200, running 20, due 780, unreadable 0, started 4, failed 0.

| total buffers | total calls | WAL bytes | temp blocks written |
|--:|--:|--:|--:|
| 15008 | 7417 | 184206 | 0 |

Last-pass read: 2400 buffers (16.0% of buffers), 800 calls (10.8% of calls), 3.0 buffers per call, 800 result rows.

### Top 10 by buffers

| buffers | % | hit | read | calls | rows | statement |
|--:|--:|--:|--:|--:|--:|---|
| 2860 | 19.1 | 2860 | 0 | 1024 | 812 | `SELECT version, body FROM harvest_agent_store_docs WHERE store = $1 AND scope = $2` |
| 2400 | 16.0 | 2400 | 0 | 800 | 800 | `SELECT state, started_at FROM harvest_workflow_executions WHERE workflow_name = $1 AND (search_attrs -> $3) = $2 ORDER BY (state =` |
| 2040 | 13.6 | 2040 | 0 | 107 | 116 | `WITH worker_info AS ( SELECT COALESCE((SELECT labels FROM harvest_workers WHERE worker_id = $1), '{}'::jsonb) AS labels ), paused_` |
| 1881 | 12.5 | 1881 | 0 | 53 | 53 | `INSERT INTO "harvest_events" ("workflow_exec_id", "event_id", "event_type", "event_data") VALUES ($1, $2, $3, $4) RETURNING txid_c` |
| 877 | 5.8 | 877 | 0 | 13 | 13 | `INSERT INTO "harvest_task_queue" ("id", "queue_name", "task_type", "workflow_exec_id", "activity_name", "activity_id", "input", "p` |
| 445 | 3.0 | 445 | 0 | 4 | 4 | `INSERT INTO "harvest_llm_ledger" ("workflow_exec_id", "event_id", "call_index", "activity_name", "model", "input_tokens", "output_` |
| 291 | 1.9 | 291 | 0 | 20 | 14 | `UPDATE harvest_task_queue SET state = $3, worker_id = $4, started_at = $5, scheduled_at = $2, created_at = clock_timestamp(), acti` |
| 278 | 1.9 | 278 | 0 | 44 | 44 | `SELECT harvest_dead_letter_fold() AS entries` |
| 251 | 1.7 | 251 | 0 | 18 | 18 | `UPDATE "harvest_task_queue" SET "state" = $1, "output" = $2, "heartbeat_details" = $3, "error" = $4, "completed_at" = $5 WHERE (("` |
| 247 | 1.6 | 247 | 0 | 77 | 0 | `SELECT DISTINCT q.activity_name FROM harvest_task_queue q JOIN harvest_rate_limit_buckets b ON b.key = q.rate_limit_key WHERE q.qu` |

### Top 10 by calls

| calls | % | buffers | statement |
|--:|--:|--:|---|
| 2094 | 28.2 | 0 | `SELECT $1` |
| 1024 | 13.8 | 2860 | `SELECT version, body FROM harvest_agent_store_docs WHERE store = $1 AND scope = $2` |
| 800 | 10.8 | 2400 | `SELECT state, started_at FROM harvest_workflow_executions WHERE workflow_name = $1 AND (search_attrs -> $3) = $2 ORDER BY (state =` |
| 509 | 6.9 | 0 | `COMMIT` |
| 354 | 4.8 | 0 | `BEGIN` |
| 225 | 3.0 | 125 | `SELECT to_regclass('harvest_debounce') IS NOT NULL AS present` |
| 156 | 2.1 | 0 | `BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED` |
| 132 | 1.8 | 15 | `SELECT e.id, e.workflow_exec_id, e.event_id, e.event_type, e.event_data, e.timestamp FROM harvest_external_outbox_pending p JOIN L` |
| 112 | 1.5 | 0 | `SET LOCAL enable_bitmapscan = off` |
| 112 | 1.5 | 0 | `SET LOCAL jit = off` |

### Top 10 by WAL bytes

| WAL bytes | calls | statement |
|--:|--:|---|
| 47886 | 53 | `INSERT INTO "harvest_events" ("workflow_exec_id", "event_id", "event_type", "event_data") VALUES ($1, $2, $3, $4) RETURNING txid_c` |
| 20062 | 107 | `WITH worker_info AS ( SELECT COALESCE((SELECT labels FROM harvest_workers WHERE worker_id = $1), '{}'::jsonb) AS labels ), paused_` |
| 19009 | 18 | `UPDATE "harvest_task_queue" SET "state" = $1, "output" = $2, "heartbeat_details" = $3, "error" = $4, "completed_at" = $5 WHERE (("` |
| 17920 | 13 | `INSERT INTO "harvest_task_queue" ("id", "queue_name", "task_type", "workflow_exec_id", "activity_name", "activity_id", "input", "p` |
| 15129 | 20 | `UPDATE harvest_task_queue SET state = $3, worker_id = $4, started_at = $5, scheduled_at = $2, created_at = clock_timestamp(), acti` |
| 13712 | 4 | `UPDATE "harvest_workflow_executions" SET "search_attrs" = $1 WHERE ("harvest_workflow_executions"."id" = $2)` |
| 8322 | 5 | `UPDATE "harvest_workflow_executions" SET "state" = $1, "output" = $2, "error" = $3, "sticky_worker_id" = $4, "completed_at" = $5, ` |
| 7932 | 14 | `WITH candidate AS ( SELECT id, wake_requested FROM harvest_task_queue WHERE id = $1 AND (CASE WHEN task_type = $4 AND state = $5 T` |
| 5466 | 1 | `INSERT INTO "harvest_workflow_executions" ("id", "workflow_name", "workflow_id", "shard_id", "input", "parent_id", "queue_name", "` |
| 5454 | 43 | `INSERT INTO harvest_scanner_leases AS l (shard_id, scanner, holder, epoch, lease_until, acquired_at) VALUES ($1, $2, $3, 1, clock_` |

Statements with temp blocks written: 0.

### pg_stat_user_tables by seq_tup_read (whole window, harness included)

| table | seq_scan | seq_tup_read | idx_scan | idx_tup_fetch |
|---|--:|--:|--:|--:|
| harvest_task_queue | 505 | 4289 | 1125 | 66 |
| harvest_events | 88 | 1441 | 72 | 300 |
| harvest_dead_letter_counts | 50 | 50 | 0 | 0 |
| harvest_workers | 25 | 25 | 1 | 0 |
| harvest_decision_owner_mode | 4 | 4 | 0 | 0 |
| harvest_scanner_leases | 1 | 1 | 50 | 49 |
| harvest_workflow_executions | 0 | 0 | 1354 | 14545 |
| harvest_agent_store_docs | 0 | 0 | 1032 | 816 |
| harvest_decision_owner_candidates | 0 | 0 | 4 | 3 |
| harvest_timers | 24 | 0 | 0 | 0 |

### Wait events of the worker role (10 ms samples)

| wait | samples |
|---|--:|
| CPU | 89 |
| Client:ClientRead | 15 |
| IO:WALSync | 7 |
| LWLock:WALWrite | 1 |
| LWLock:pg_stat_statements | 1 |
| Lock:transactionid | 164 |
| Lock:tuple | 81 |

Equivalence: the two reads agree for all 1000 agents of the fixture.

`idx_harvest_we_consolidation_pass`: idx_scan 800 in the window, 892928 bytes.

### Write cost: 2000 runs started and completed (pg_stat_statements wal_bytes)

| arm | pass runs WAL | per pass run | other runs WAL | per other run |
|---|--:|--:|--:|--:|
| with index | 5811019 | 2906 | 4705689 | 2353 |
| without index | 5126503 | 2563 | 4799994 | 2400 |

## 30 days of history

| fixture | value |
|---|--:|
| runs | 636560 |
| consolidation passes | 34560 |
| running passes | 20 |
| running agents | 1000 |
| most passes of one agent | 35 |
| runs heap pages | 15452 |

Firing: listed 1000, idle 200, running 20, due 780, unreadable 0, started 4, failed 0.

| total buffers | total calls | WAL bytes | temp blocks written |
|--:|--:|--:|--:|
| 15310 | 6307 | 173190 | 0 |

Last-pass read: 3200 buffers (20.9% of buffers), 800 calls (12.7% of calls), 4.0 buffers per call, 800 result rows.

### Top 10 by buffers

| buffers | % | hit | read | calls | rows | statement |
|--:|--:|--:|--:|--:|--:|---|
| 3200 | 20.9 | 2787 | 413 | 800 | 800 | `SELECT state, started_at FROM harvest_workflow_executions WHERE workflow_name = $1 AND (search_attrs -> $3) = $2 ORDER BY (state =` |
| 2860 | 18.7 | 2860 | 0 | 1024 | 812 | `SELECT version, body FROM harvest_agent_store_docs WHERE store = $1 AND scope = $2` |
| 1910 | 12.5 | 1910 | 0 | 53 | 53 | `INSERT INTO "harvest_events" ("workflow_exec_id", "event_id", "event_type", "event_data") VALUES ($1, $2, $3, $4) RETURNING txid_c` |
| 1750 | 11.4 | 1750 | 0 | 76 | 86 | `WITH worker_info AS ( SELECT COALESCE((SELECT labels FROM harvest_workers WHERE worker_id = $1), '{}'::jsonb) AS labels ), paused_` |
| 854 | 5.6 | 854 | 0 | 13 | 13 | `INSERT INTO "harvest_task_queue" ("id", "queue_name", "task_type", "workflow_exec_id", "activity_name", "activity_id", "input", "p` |
| 371 | 2.4 | 371 | 0 | 4 | 4 | `INSERT INTO "harvest_llm_ledger" ("workflow_exec_id", "event_id", "call_index", "activity_name", "model", "input_tokens", "output_` |
| 346 | 2.3 | 346 | 0 | 19 | 15 | `UPDATE harvest_task_queue SET state = $3, worker_id = $4, started_at = $5, scheduled_at = $2, created_at = clock_timestamp(), acti` |
| 313 | 2.0 | 313 | 0 | 25 | 25 | `SELECT harvest_dead_letter_fold() AS entries` |
| 284 | 1.9 | 284 | 0 | 15 | 15 | `WITH candidate AS ( SELECT id, wake_requested FROM harvest_task_queue WHERE id = $1 AND (CASE WHEN task_type = $4 AND state = $5 T` |
| 262 | 1.7 | 262 | 0 | 18 | 18 | `UPDATE "harvest_task_queue" SET "state" = $1, "output" = $2, "heartbeat_details" = $3, "error" = $4, "completed_at" = $5 WHERE (("` |

### Top 10 by calls

| calls | % | buffers | statement |
|--:|--:|--:|---|
| 2042 | 32.4 | 0 | `SELECT $1` |
| 1024 | 16.2 | 2860 | `SELECT version, body FROM harvest_agent_store_docs WHERE store = $1 AND scope = $2` |
| 800 | 12.7 | 3200 | `SELECT state, started_at FROM harvest_workflow_executions WHERE workflow_name = $1 AND (search_attrs -> $3) = $2 ORDER BY (state =` |
| 324 | 5.1 | 0 | `COMMIT` |
| 216 | 3.4 | 0 | `BEGIN` |
| 127 | 2.0 | 150 | `SELECT to_regclass('harvest_start_idempotency') IS NOT NULL AS present` |
| 107 | 1.7 | 0 | `BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED` |
| 82 | 1.3 | 0 | `SET LOCAL enable_bitmapscan = off` |
| 82 | 1.3 | 0 | `SET LOCAL enable_sort = off` |
| 82 | 1.3 | 0 | `SET LOCAL jit = off` |

### Top 10 by WAL bytes

| WAL bytes | calls | statement |
|--:|--:|---|
| 47860 | 53 | `INSERT INTO "harvest_events" ("workflow_exec_id", "event_id", "event_type", "event_data") VALUES ($1, $2, $3, $4) RETURNING txid_c` |
| 20927 | 76 | `WITH worker_info AS ( SELECT COALESCE((SELECT labels FROM harvest_workers WHERE worker_id = $1), '{}'::jsonb) AS labels ), paused_` |
| 19004 | 18 | `UPDATE "harvest_task_queue" SET "state" = $1, "output" = $2, "heartbeat_details" = $3, "error" = $4, "completed_at" = $5 WHERE (("` |
| 17925 | 13 | `INSERT INTO "harvest_task_queue" ("id", "queue_name", "task_type", "workflow_exec_id", "activity_name", "activity_id", "input", "p` |
| 16118 | 19 | `UPDATE harvest_task_queue SET state = $3, worker_id = $4, started_at = $5, scheduled_at = $2, created_at = clock_timestamp(), acti` |
| 8596 | 15 | `WITH candidate AS ( SELECT id, wake_requested FROM harvest_task_queue WHERE id = $1 AND (CASE WHEN task_type = $4 AND state = $5 T` |
| 7697 | 5 | `UPDATE "harvest_workflow_executions" SET "state" = $1, "output" = $2, "error" = $3, "sticky_worker_id" = $4, "completed_at" = $5, ` |
| 5474 | 1 | `INSERT INTO "harvest_workflow_executions" ("id", "workflow_name", "workflow_id", "shard_id", "input", "parent_id", "queue_name", "` |
| 5160 | 4 | `UPDATE "harvest_workflow_executions" SET "search_attrs" = $1 WHERE ("harvest_workflow_executions"."id" = $2)` |
| 3988 | 1 | `INSERT INTO "harvest_task_queue" ("id", "queue_name", "task_type", "workflow_exec_id", "activity_name", "activity_id", "input", "p` |

Statements with temp blocks written: 0.

### pg_stat_user_tables by seq_tup_read (whole window, harness included)

| table | seq_scan | seq_tup_read | idx_scan | idx_tup_fetch |
|---|--:|--:|--:|--:|
| harvest_task_queue | 426 | 3306 | 874 | 71 |
| harvest_events | 77 | 1066 | 65 | 262 |
| harvest_dead_letter_counts | 30 | 30 | 0 | 0 |
| harvest_workers | 26 | 26 | 1 | 0 |
| harvest_decision_owner_mode | 2 | 2 | 0 | 0 |
| harvest_scanner_leases | 1 | 1 | 30 | 29 |
| harvest_workflow_executions | 0 | 0 | 1279 | 41208 |
| harvest_agent_store_docs | 0 | 0 | 1032 | 816 |
| harvest_decision_owner_candidates | 0 | 0 | 2 | 1 |
| harvest_completion_trigger_outbox | 90 | 0 | 0 | 0 |

### Wait events of the worker role (10 ms samples)

| wait | samples |
|---|--:|
| CPU | 71 |
| Client:ClientRead | 8 |
| IO:DataFileExtend | 1 |
| IO:WALSync | 10 |
| LWLock:WALWrite | 8 |
| Lock:transactionid | 3 |
| Lock:tuple | 1 |

Equivalence: the two reads agree for all 1000 agents of the fixture.

`idx_harvest_we_consolidation_pass`: idx_scan 800 in the window, 3653632 bytes.

### Write cost: 2000 runs started and completed (pg_stat_statements wal_bytes)

| arm | pass runs WAL | per pass run | other runs WAL | per other run |
|---|--:|--:|--:|--:|
| with index | 5755744 | 2878 | 4738679 | 2369 |
| without index | 5109561 | 2555 | 4742034 | 2371 |

## 90 days of history

| fixture | value |
|---|--:|
| runs | 1905680 |
| consolidation passes | 103680 |
| running passes | 20 |
| running agents | 1000 |
| most passes of one agent | 104 |
| runs heap pages | 46476 |

Firing: listed 1000, idle 200, running 20, due 780, unreadable 0, started 4, failed 0.

| total buffers | total calls | WAL bytes | temp blocks written |
|--:|--:|--:|--:|
| 14813 | 6304 | 177520 | 0 |

Last-pass read: 3200 buffers (21.6% of buffers), 800 calls (12.7% of calls), 4.0 buffers per call, 800 result rows.

### Top 10 by buffers

| buffers | % | hit | read | calls | rows | statement |
|--:|--:|--:|--:|--:|--:|---|
| 3200 | 21.6 | 2388 | 812 | 800 | 800 | `SELECT state, started_at FROM harvest_workflow_executions WHERE workflow_name = $1 AND (search_attrs -> $3) = $2 ORDER BY (state =` |
| 2860 | 19.3 | 2821 | 39 | 1024 | 812 | `SELECT version, body FROM harvest_agent_store_docs WHERE store = $1 AND scope = $2` |
| 1903 | 12.8 | 1903 | 0 | 53 | 53 | `INSERT INTO "harvest_events" ("workflow_exec_id", "event_id", "event_type", "event_data") VALUES ($1, $2, $3, $4) RETURNING txid_c` |
| 1681 | 11.3 | 1681 | 0 | 73 | 81 | `WITH worker_info AS ( SELECT COALESCE((SELECT labels FROM harvest_workers WHERE worker_id = $1), '{}'::jsonb) AS labels ), paused_` |
| 532 | 3.6 | 532 | 0 | 13 | 13 | `INSERT INTO "harvest_task_queue" ("id", "queue_name", "task_type", "workflow_exec_id", "activity_name", "activity_id", "input", "p` |
| 365 | 2.5 | 362 | 3 | 4 | 4 | `INSERT INTO "harvest_llm_ledger" ("workflow_exec_id", "event_id", "call_index", "activity_name", "model", "input_tokens", "output_` |
| 332 | 2.2 | 332 | 0 | 18 | 15 | `UPDATE harvest_task_queue SET state = $3, worker_id = $4, started_at = $5, scheduled_at = $2, created_at = clock_timestamp(), acti` |
| 265 | 1.8 | 265 | 0 | 15 | 15 | `WITH candidate AS ( SELECT id, wake_requested FROM harvest_task_queue WHERE id = $1 AND (CASE WHEN task_type = $4 AND state = $5 T` |
| 259 | 1.7 | 259 | 0 | 25 | 25 | `SELECT harvest_dead_letter_fold() AS entries` |
| 253 | 1.7 | 253 | 0 | 18 | 18 | `UPDATE "harvest_task_queue" SET "state" = $1, "output" = $2, "heartbeat_details" = $3, "error" = $4, "completed_at" = $5 WHERE (("` |

### Top 10 by calls

| calls | % | buffers | statement |
|--:|--:|--:|---|
| 2037 | 32.3 | 0 | `SELECT $1` |
| 1024 | 16.2 | 2860 | `SELECT version, body FROM harvest_agent_store_docs WHERE store = $1 AND scope = $2` |
| 800 | 12.7 | 3200 | `SELECT state, started_at FROM harvest_workflow_executions WHERE workflow_name = $1 AND (search_attrs -> $3) = $2 ORDER BY (state =` |
| 327 | 5.2 | 0 | `COMMIT` |
| 222 | 3.5 | 0 | `BEGIN` |
| 130 | 2.1 | 125 | `SELECT to_regclass('harvest_debounce') IS NOT NULL AS present` |
| 105 | 1.7 | 0 | `BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED` |
| 80 | 1.3 | 0 | `SET LOCAL enable_sort = off` |
| 80 | 1.3 | 0 | `SET LOCAL plan_cache_mode = force_generic_plan` |
| 80 | 1.3 | 0 | `SET LOCAL jit = off` |

### Top 10 by WAL bytes

| WAL bytes | calls | statement |
|--:|--:|---|
| 47860 | 53 | `INSERT INTO "harvest_events" ("workflow_exec_id", "event_id", "event_type", "event_data") VALUES ($1, $2, $3, $4) RETURNING txid_c` |
| 19479 | 73 | `WITH worker_info AS ( SELECT COALESCE((SELECT labels FROM harvest_workers WHERE worker_id = $1), '{}'::jsonb) AS labels ), paused_` |
| 19069 | 18 | `UPDATE "harvest_task_queue" SET "state" = $1, "output" = $2, "heartbeat_details" = $3, "error" = $4, "completed_at" = $5 WHERE (("` |
| 17925 | 13 | `INSERT INTO "harvest_task_queue" ("id", "queue_name", "task_type", "workflow_exec_id", "activity_name", "activity_id", "input", "p` |
| 16126 | 18 | `UPDATE harvest_task_queue SET state = $3, worker_id = $4, started_at = $5, scheduled_at = $2, created_at = clock_timestamp(), acti` |
| 9631 | 1 | `INSERT INTO "harvest_workflow_executions" ("id", "workflow_name", "workflow_id", "shard_id", "input", "parent_id", "queue_name", "` |
| 8524 | 15 | `WITH candidate AS ( SELECT id, wake_requested FROM harvest_task_queue WHERE id = $1 AND (CASE WHEN task_type = $4 AND state = $5 T` |
| 7697 | 5 | `UPDATE "harvest_workflow_executions" SET "state" = $1, "output" = $2, "error" = $3, "sticky_worker_id" = $4, "completed_at" = $5, ` |
| 5160 | 4 | `UPDATE "harvest_workflow_executions" SET "search_attrs" = $1 WHERE ("harvest_workflow_executions"."id" = $2)` |
| 3988 | 1 | `INSERT INTO "harvest_task_queue" ("id", "queue_name", "task_type", "workflow_exec_id", "activity_name", "activity_id", "input", "p` |

Statements with temp blocks written: 0.

### pg_stat_user_tables by seq_tup_read (whole window, harness included)

| table | seq_scan | seq_tup_read | idx_scan | idx_tup_fetch |
|---|--:|--:|--:|--:|
| harvest_task_queue | 430 | 3260 | 892 | 64 |
| harvest_events | 70 | 832 | 73 | 282 |
| harvest_dead_letter_counts | 32 | 32 | 0 | 0 |
| harvest_workers | 31 | 31 | 1 | 0 |
| harvest_decision_owner_mode | 2 | 2 | 0 | 0 |
| harvest_scanner_leases | 1 | 1 | 32 | 31 |
| harvest_workflow_executions | 0 | 0 | 1296 | 109962 |
| harvest_agent_store_docs | 0 | 0 | 1032 | 816 |
| harvest_decision_owner_candidates | 0 | 0 | 2 | 1 |
| harvest_queue_pauses | 132 | 0 | 0 | 0 |

### Wait events of the worker role (10 ms samples)

| wait | samples |
|---|--:|
| CPU | 75 |
| Client:ClientRead | 2 |
| IO:WALSync | 7 |
| IO:WALWrite | 1 |
| LWLock:WALWrite | 1 |
| Lock:transactionid | 2 |

Equivalence: the two reads agree for all 1000 agents of the fixture.

`idx_harvest_we_consolidation_pass`: idx_scan 800 in the window, 8749056 bytes.

### Write cost: 2000 runs started and completed (pg_stat_statements wal_bytes)

| arm | pass runs WAL | per pass run | other runs WAL | per other run |
|---|--:|--:|--:|--:|
| with index | 5705407 | 2853 | 4658360 | 2329 |
| without index | 5058787 | 2529 | 4684754 | 2342 |

