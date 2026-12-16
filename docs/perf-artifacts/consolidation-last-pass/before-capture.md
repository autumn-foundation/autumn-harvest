# Consolidation dispatcher firing: before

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
| 27619 | 7794 | 178192 | 0 |

Last-pass read: 15008 buffers (54.3% of buffers), 800 calls (10.3% of calls), 18.8 buffers per call, 800 result rows.

### Top 10 by buffers

| buffers | % | hit | read | calls | rows | statement |
|--:|--:|--:|--:|--:|--:|---|
| 15008 | 54.3 | 15008 | 0 | 800 | 800 | `SELECT "harvest_workflow_executions"."state", "harvest_workflow_executions"."started_at" FROM "harvest_workflow_executions" WHERE ` |
| 2860 | 10.4 | 2860 | 0 | 1024 | 812 | `SELECT version, body FROM harvest_agent_store_docs WHERE store = $1 AND scope = $2` |
| 2210 | 8.0 | 2210 | 0 | 113 | 125 | `WITH worker_info AS ( SELECT COALESCE((SELECT labels FROM harvest_workers WHERE worker_id = $1), '{}'::jsonb) AS labels ), paused_` |
| 1878 | 6.8 | 1878 | 0 | 53 | 53 | `INSERT INTO "harvest_events" ("workflow_exec_id", "event_id", "event_type", "event_data") VALUES ($1, $2, $3, $4) RETURNING txid_c` |
| 500 | 1.8 | 500 | 0 | 13 | 13 | `INSERT INTO "harvest_task_queue" ("id", "queue_name", "task_type", "workflow_exec_id", "activity_name", "activity_id", "input", "p` |
| 440 | 1.6 | 440 | 0 | 4 | 4 | `INSERT INTO "harvest_llm_ledger" ("workflow_exec_id", "event_id", "call_index", "activity_name", "model", "input_tokens", "output_` |
| 306 | 1.1 | 306 | 0 | 19 | 15 | `UPDATE harvest_task_queue SET state = $3, worker_id = $4, started_at = $5, scheduled_at = $2, created_at = clock_timestamp(), acti` |
| 276 | 1.0 | 276 | 0 | 51 | 51 | `SELECT harvest_dead_letter_fold() AS entries` |
| 270 | 1.0 | 270 | 0 | 15 | 15 | `WITH candidate AS ( SELECT id, wake_requested FROM harvest_task_queue WHERE id = $1 AND (CASE WHEN task_type = $4 AND state = $5 T` |
| 261 | 0.9 | 261 | 0 | 18 | 18 | `UPDATE "harvest_task_queue" SET "state" = $1, "output" = $2, "heartbeat_details" = $3, "error" = $4, "completed_at" = $5 WHERE (("` |

### Top 10 by calls

| calls | % | buffers | statement |
|--:|--:|--:|---|
| 2106 | 27.0 | 0 | `SELECT $1` |
| 1024 | 13.1 | 2860 | `SELECT version, body FROM harvest_agent_store_docs WHERE store = $1 AND scope = $2` |
| 800 | 10.3 | 15008 | `SELECT "harvest_workflow_executions"."state", "harvest_workflow_executions"."started_at" FROM "harvest_workflow_executions" WHERE ` |
| 572 | 7.3 | 0 | `COMMIT` |
| 405 | 5.2 | 0 | `BEGIN` |
| 260 | 3.3 | 125 | `SELECT to_regclass('harvest_debounce') IS NOT NULL AS present` |
| 168 | 2.2 | 0 | `BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED` |
| 153 | 2.0 | 15 | `SELECT e.id, e.workflow_exec_id, e.event_id, e.event_type, e.event_data, e.timestamp FROM harvest_external_outbox_pending p JOIN L` |
| 117 | 1.5 | 0 | `SET LOCAL enable_sort = off` |
| 117 | 1.5 | 0 | `SET LOCAL jit = off` |

### Top 10 by WAL bytes

| WAL bytes | calls | statement |
|--:|--:|---|
| 47772 | 53 | `INSERT INTO "harvest_events" ("workflow_exec_id", "event_id", "event_type", "event_data") VALUES ($1, $2, $3, $4) RETURNING txid_c` |
| 21415 | 113 | `WITH worker_info AS ( SELECT COALESCE((SELECT labels FROM harvest_workers WHERE worker_id = $1), '{}'::jsonb) AS labels ), paused_` |
| 19195 | 18 | `UPDATE "harvest_task_queue" SET "state" = $1, "output" = $2, "heartbeat_details" = $3, "error" = $4, "completed_at" = $5 WHERE (("` |
| 17861 | 13 | `INSERT INTO "harvest_task_queue" ("id", "queue_name", "task_type", "workflow_exec_id", "activity_name", "activity_id", "input", "p` |
| 16139 | 19 | `UPDATE harvest_task_queue SET state = $3, worker_id = $4, started_at = $5, scheduled_at = $2, created_at = clock_timestamp(), acti` |
| 8522 | 15 | `WITH candidate AS ( SELECT id, wake_requested FROM harvest_task_queue WHERE id = $1 AND (CASE WHEN task_type = $4 AND state = $5 T` |
| 8031 | 5 | `UPDATE "harvest_workflow_executions" SET "state" = $1, "output" = $2, "error" = $3, "sticky_worker_id" = $4, "completed_at" = $5, ` |
| 6466 | 51 | `INSERT INTO harvest_scanner_leases AS l (shard_id, scanner, holder, epoch, lease_until, acquired_at) VALUES ($1, $2, $3, 1, clock_` |
| 5466 | 1 | `INSERT INTO "harvest_workflow_executions" ("id", "workflow_name", "workflow_id", "shard_id", "input", "parent_id", "queue_name", "` |
| 4720 | 4 | `UPDATE "harvest_workflow_executions" SET "search_attrs" = $1 WHERE ("harvest_workflow_executions"."id" = $2)` |

Statements with temp blocks written: 0.

### pg_stat_user_tables by seq_tup_read (whole window, harness included)

| table | seq_scan | seq_tup_read | idx_scan | idx_tup_fetch |
|---|--:|--:|--:|--:|
| harvest_task_queue | 510 | 3954 | 1204 | 83 |
| harvest_events | 85 | 1341 | 80 | 328 |
| harvest_dead_letter_counts | 58 | 58 | 0 | 0 |
| harvest_workers | 25 | 25 | 1 | 0 |
| harvest_decision_owner_mode | 4 | 4 | 0 | 0 |
| harvest_scanner_leases | 1 | 1 | 58 | 57 |
| harvest_workflow_executions | 0 | 0 | 1397 | 20124 |
| harvest_agent_store_docs | 0 | 0 | 1032 | 816 |
| harvest_decision_owner_candidates | 0 | 0 | 4 | 3 |
| harvest_external_outbox_pending | 174 | 0 | 0 | 0 |

### Wait events of the worker role (10 ms samples)

| wait | samples |
|---|--:|
| CPU | 101 |
| Client:ClientRead | 12 |
| IO:WALSync | 13 |
| Lock:transactionid | 244 |
| Lock:tuple | 81 |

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
| 57065 | 6306 | 173110 | 0 |

Last-pass read: 45396 buffers (79.6% of buffers), 800 calls (12.7% of calls), 56.7 buffers per call, 800 result rows.

### Top 10 by buffers

| buffers | % | hit | read | calls | rows | statement |
|--:|--:|--:|--:|--:|--:|---|
| 45396 | 79.6 | 45390 | 6 | 800 | 800 | `SELECT "harvest_workflow_executions"."state", "harvest_workflow_executions"."started_at" FROM "harvest_workflow_executions" WHERE ` |
| 2860 | 5.0 | 2860 | 0 | 1024 | 812 | `SELECT version, body FROM harvest_agent_store_docs WHERE store = $1 AND scope = $2` |
| 1787 | 3.1 | 1787 | 0 | 73 | 90 | `WITH worker_info AS ( SELECT COALESCE((SELECT labels FROM harvest_workers WHERE worker_id = $1), '{}'::jsonb) AS labels ), paused_` |
| 1785 | 3.1 | 1785 | 0 | 53 | 53 | `INSERT INTO "harvest_events" ("workflow_exec_id", "event_id", "event_type", "event_data") VALUES ($1, $2, $3, $4) RETURNING txid_c` |
| 893 | 1.6 | 893 | 0 | 13 | 13 | `INSERT INTO "harvest_task_queue" ("id", "queue_name", "task_type", "workflow_exec_id", "activity_name", "activity_id", "input", "p` |
| 435 | 0.8 | 435 | 0 | 4 | 4 | `INSERT INTO "harvest_llm_ledger" ("workflow_exec_id", "event_id", "call_index", "activity_name", "model", "input_tokens", "output_` |
| 311 | 0.5 | 311 | 0 | 20 | 15 | `UPDATE harvest_task_queue SET state = $3, worker_id = $4, started_at = $5, scheduled_at = $2, created_at = clock_timestamp(), acti` |
| 268 | 0.5 | 268 | 0 | 25 | 25 | `SELECT harvest_dead_letter_fold() AS entries` |
| 235 | 0.4 | 235 | 0 | 15 | 15 | `WITH candidate AS ( SELECT id, wake_requested FROM harvest_task_queue WHERE id = $1 AND (CASE WHEN task_type = $4 AND state = $5 T` |
| 217 | 0.4 | 217 | 0 | 4 | 4 | `UPDATE "harvest_workflow_executions" SET "search_attrs" = $1 WHERE ("harvest_workflow_executions"."id" = $2)` |

### Top 10 by calls

| calls | % | buffers | statement |
|--:|--:|--:|---|
| 2039 | 32.3 | 0 | `SELECT $1` |
| 1024 | 16.2 | 2860 | `SELECT version, body FROM harvest_agent_store_docs WHERE store = $1 AND scope = $2` |
| 800 | 12.7 | 45396 | `SELECT "harvest_workflow_executions"."state", "harvest_workflow_executions"."started_at" FROM "harvest_workflow_executions" WHERE ` |
| 326 | 5.2 | 0 | `COMMIT` |
| 220 | 3.5 | 0 | `BEGIN` |
| 130 | 2.1 | 125 | `SELECT to_regclass('harvest_debounce') IS NOT NULL AS present` |
| 105 | 1.7 | 0 | `BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED` |
| 80 | 1.3 | 0 | `SET LOCAL enable_bitmapscan = off` |
| 80 | 1.3 | 0 | `SET LOCAL enable_sort = off` |
| 80 | 1.3 | 0 | `SET LOCAL jit = off` |

### Top 10 by WAL bytes

| WAL bytes | calls | statement |
|--:|--:|---|
| 47860 | 53 | `INSERT INTO "harvest_events" ("workflow_exec_id", "event_id", "event_type", "event_data") VALUES ($1, $2, $3, $4) RETURNING txid_c` |
| 23551 | 73 | `WITH worker_info AS ( SELECT COALESCE((SELECT labels FROM harvest_workers WHERE worker_id = $1), '{}'::jsonb) AS labels ), paused_` |
| 19067 | 18 | `UPDATE "harvest_task_queue" SET "state" = $1, "output" = $2, "heartbeat_details" = $3, "error" = $4, "completed_at" = $5 WHERE (("` |
| 17925 | 13 | `INSERT INTO "harvest_task_queue" ("id", "queue_name", "task_type", "workflow_exec_id", "activity_name", "activity_id", "input", "p` |
| 16053 | 20 | `UPDATE harvest_task_queue SET state = $3, worker_id = $4, started_at = $5, scheduled_at = $2, created_at = clock_timestamp(), acti` |
| 8605 | 15 | `WITH candidate AS ( SELECT id, wake_requested FROM harvest_task_queue WHERE id = $1 AND (CASE WHEN task_type = $4 AND state = $5 T` |
| 7265 | 5 | `UPDATE "harvest_workflow_executions" SET "state" = $1, "output" = $2, "error" = $3, "sticky_worker_id" = $4, "completed_at" = $5, ` |
| 5474 | 1 | `INSERT INTO "harvest_workflow_executions" ("id", "workflow_name", "workflow_id", "shard_id", "input", "parent_id", "queue_name", "` |
| 4728 | 4 | `UPDATE "harvest_workflow_executions" SET "search_attrs" = $1 WHERE ("harvest_workflow_executions"."id" = $2)` |
| 3988 | 1 | `INSERT INTO "harvest_task_queue" ("id", "queue_name", "task_type", "workflow_exec_id", "activity_name", "activity_id", "input", "p` |

Statements with temp blocks written: 0.

### pg_stat_user_tables by seq_tup_read (whole window, harness included)

| table | seq_scan | seq_tup_read | idx_scan | idx_tup_fetch |
|---|--:|--:|--:|--:|
| harvest_task_queue | 282 | 1191 | 974 | 220 |
| harvest_events | 70 | 836 | 73 | 282 |
| harvest_dead_letter_counts | 31 | 31 | 0 | 0 |
| harvest_workers | 17 | 17 | 1 | 0 |
| harvest_decision_owner_mode | 3 | 3 | 0 | 0 |
| harvest_scanner_leases | 1 | 1 | 31 | 30 |
| harvest_workflow_executions | 0 | 0 | 1251 | 67761 |
| harvest_agent_store_docs | 0 | 0 | 1032 | 816 |
| harvest_decision_owner_candidates | 0 | 0 | 3 | 2 |
| harvest_timers | 24 | 0 | 0 | 0 |

### Wait events of the worker role (10 ms samples)

| wait | samples |
|---|--:|
| CPU | 74 |
| Client:ClientRead | 8 |
| IO:WALSync | 9 |
| LWLock:LockManager | 1 |
| LWLock:WALWrite | 1 |
| Lock:transactionid | 2 |
| Lock:tuple | 3 |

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
| 143522 | 7909 | 182087 | 0 |

Last-pass read: 130940 buffers (91.2% of buffers), 800 calls (10.1% of calls), 163.7 buffers per call, 800 result rows.

### Top 10 by buffers

| buffers | % | hit | read | calls | rows | statement |
|--:|--:|--:|--:|--:|--:|---|
| 130940 | 91.2 | 49853 | 81087 | 800 | 800 | `SELECT "harvest_workflow_executions"."state", "harvest_workflow_executions"."started_at" FROM "harvest_workflow_executions" WHERE ` |
| 2860 | 2.0 | 2820 | 40 | 1024 | 812 | `SELECT version, body FROM harvest_agent_store_docs WHERE store = $1 AND scope = $2` |
| 2303 | 1.6 | 2298 | 5 | 124 | 138 | `WITH worker_info AS ( SELECT COALESCE((SELECT labels FROM harvest_workers WHERE worker_id = $1), '{}'::jsonb) AS labels ), paused_` |
| 1853 | 1.3 | 1838 | 15 | 53 | 53 | `INSERT INTO "harvest_events" ("workflow_exec_id", "event_id", "event_type", "event_data") VALUES ($1, $2, $3, $4) RETURNING txid_c` |
| 498 | 0.3 | 498 | 0 | 13 | 13 | `INSERT INTO "harvest_task_queue" ("id", "queue_name", "task_type", "workflow_exec_id", "activity_name", "activity_id", "input", "p` |
| 375 | 0.3 | 371 | 4 | 4 | 4 | `INSERT INTO "harvest_llm_ledger" ("workflow_exec_id", "event_id", "call_index", "activity_name", "model", "input_tokens", "output_` |
| 338 | 0.2 | 332 | 6 | 19 | 15 | `UPDATE harvest_task_queue SET state = $3, worker_id = $4, started_at = $5, scheduled_at = $2, created_at = clock_timestamp(), acti` |
| 333 | 0.2 | 333 | 0 | 98 | 0 | `SELECT DISTINCT q.activity_name FROM harvest_task_queue q JOIN harvest_rate_limit_buckets b ON b.key = q.rate_limit_key WHERE q.qu` |
| 294 | 0.2 | 287 | 7 | 51 | 51 | `SELECT harvest_dead_letter_fold() AS entries` |
| 255 | 0.2 | 255 | 0 | 15 | 15 | `WITH candidate AS ( SELECT id, wake_requested FROM harvest_task_queue WHERE id = $1 AND (CASE WHEN task_type = $4 AND state = $5 T` |

### Top 10 by calls

| calls | % | buffers | statement |
|--:|--:|--:|---|
| 2120 | 26.8 | 0 | `SELECT $1` |
| 1024 | 12.9 | 2860 | `SELECT version, body FROM harvest_agent_store_docs WHERE store = $1 AND scope = $2` |
| 800 | 10.1 | 130940 | `SELECT "harvest_workflow_executions"."state", "harvest_workflow_executions"."started_at" FROM "harvest_workflow_executions" WHERE ` |
| 585 | 7.4 | 0 | `COMMIT` |
| 406 | 5.1 | 0 | `BEGIN` |
| 261 | 3.3 | 125 | `SELECT to_regclass('harvest_mutex_locks') IS NOT NULL AS present` |
| 180 | 2.3 | 0 | `BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED` |
| 153 | 1.9 | 15 | `SELECT e.id, e.workflow_exec_id, e.event_id, e.event_type, e.event_data, e.timestamp FROM harvest_external_outbox_pending p JOIN L` |
| 129 | 1.6 | 0 | `SET LOCAL enable_bitmapscan = off` |
| 129 | 1.6 | 0 | `SET LOCAL enable_sort = off` |

### Top 10 by WAL bytes

| WAL bytes | calls | statement |
|--:|--:|---|
| 47860 | 53 | `INSERT INTO "harvest_events" ("workflow_exec_id", "event_id", "event_type", "event_data") VALUES ($1, $2, $3, $4) RETURNING txid_c` |
| 22899 | 124 | `WITH worker_info AS ( SELECT COALESCE((SELECT labels FROM harvest_workers WHERE worker_id = $1), '{}'::jsonb) AS labels ), paused_` |
| 19004 | 18 | `UPDATE "harvest_task_queue" SET "state" = $1, "output" = $2, "heartbeat_details" = $3, "error" = $4, "completed_at" = $5 WHERE (("` |
| 17925 | 13 | `INSERT INTO "harvest_task_queue" ("id", "queue_name", "task_type", "workflow_exec_id", "activity_name", "activity_id", "input", "p` |
| 16299 | 19 | `UPDATE harvest_task_queue SET state = $3, worker_id = $4, started_at = $5, scheduled_at = $2, created_at = clock_timestamp(), acti` |
| 9631 | 1 | `INSERT INTO "harvest_workflow_executions" ("id", "workflow_name", "workflow_id", "shard_id", "input", "parent_id", "queue_name", "` |
| 8576 | 15 | `WITH candidate AS ( SELECT id, wake_requested FROM harvest_task_queue WHERE id = $1 AND (CASE WHEN task_type = $4 AND state = $5 T` |
| 7265 | 5 | `UPDATE "harvest_workflow_executions" SET "state" = $1, "output" = $2, "error" = $3, "sticky_worker_id" = $4, "completed_at" = $5, ` |
| 6595 | 52 | `INSERT INTO harvest_scanner_leases AS l (shard_id, scanner, holder, epoch, lease_until, acquired_at) VALUES ($1, $2, $3, 1, clock_` |
| 4728 | 4 | `UPDATE "harvest_workflow_executions" SET "search_attrs" = $1 WHERE ("harvest_workflow_executions"."id" = $2)` |

Statements with temp blocks written: 0.

### pg_stat_user_tables by seq_tup_read (whole window, harness included)

| table | seq_scan | seq_tup_read | idx_scan | idx_tup_fetch |
|---|--:|--:|--:|--:|
| harvest_task_queue | 486 | 3454 | 999 | 53 |
| harvest_events | 94 | 1273 | 60 | 204 |
| harvest_dead_letter_counts | 43 | 43 | 0 | 0 |
| harvest_workers | 20 | 20 | 1 | 0 |
| harvest_decision_owner_mode | 4 | 4 | 0 | 0 |
| harvest_workflow_executions | 0 | 0 | 1301 | 192232 |
| harvest_agent_store_docs | 0 | 0 | 1032 | 816 |
| harvest_scanner_leases | 0 | 0 | 43 | 42 |
| harvest_decision_owner_candidates | 0 | 0 | 4 | 3 |
| harvest_mutex_locks | 47 | 0 | 0 | 0 |

### Wait events of the worker role (10 ms samples)

| wait | samples |
|---|--:|
| CPU | 113 |
| Client:ClientRead | 14 |
| IO:DataFilePrefetch | 4 |
| IO:DataFileRead | 17 |
| IO:WALSync | 9 |
| LWLock:BufferMapping | 1 |
| LWLock:WALWrite | 2 |
| Lock:transactionid | 166 |
| Lock:tuple | 163 |

