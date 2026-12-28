## SQLite slot mode: starts, control children and batch operations (issue #3195)

Part of the SQLite parity follow-ups of issue #2949. This entry does not
close issue #3195.

- **Replay-only starts.** In slot mode a start with a body that does not
  parse, or with an empty `workflow_id`, can only replay a claim. It reads
  the existing slot file of its key, and never creates a slot file. A
  keyed retry with an empty `workflow_id` now replays its claim on the
  slot file of its key, where it used to get `400` from the control file.
  An unkeyed start with a body that does not parse gets its `400` from the
  control file, and creates no empty slot file.
- **Postgres twin.** A keyed retry with an empty `workflow_id` probes the
  shard of its key for a committed claim before the `400`.
- **Control runs place children on slot files.** The control runtime now
  has the shard router of the fleet. It still mints `UNENCODED` ids for its
  own runs. The relay starts each child on its slot file.
- **Batch operations reach every file.** A batch reset, a batch job, a dry
  run, a job read and the job list go to the control file and each slot
  file. A batch job keeps one id in every file. Its view merges the counts
  of each file. The reset cohort cap applies to the sum of every file.
- **Standby admin writes.** A write to every file from a standby process
  reaches the control file through the relay, so it no longer fails with
  `Stopped`.
- **Tests.** New slot-mode tests for the DAG, dead-letter and workers
  pages, and a plugin twin for a key past its window.

Left for a follow-up: search, runtime schedules, preflight and canary
probes still use one file in slot mode.
