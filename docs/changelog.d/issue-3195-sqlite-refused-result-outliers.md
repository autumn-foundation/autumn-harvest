## SQLite parity — refused results in the outlier window (issue #3195)

- A successful activity result that the SQLite finalize refuses now counts
  as a failed attempt, in the outlier window and in the attempt metrics.
  This covers a result past its result cap (`PayloadTooLarge`), a failed
  payload upload and a reserved result key. Postgres counts the attempt
  after its result write, so it already counted these as failures.
- A serving process of the task market applies the same result cap. The
  publish carries the new `RemoteTask::result_offload_bytes`: the size past
  which the driver takes a result out of line. A publish from an older
  process has none, so the serving process applies the cap to each result.

Tests: `task_outcomes` (an inline refusal, a remote refusal and an
offloaded remote result). Both refusal tests fail without the fix.
