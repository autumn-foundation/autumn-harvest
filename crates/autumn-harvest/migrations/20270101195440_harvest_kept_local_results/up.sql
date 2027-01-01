-- The results of local bodies whose attempt did not commit.
--
-- A local body runs outside a transaction. One transaction after the body
-- appends the attempt. When that append fails past its retries, the worker
-- writes the result here. The next claim of the workflow task takes it and
-- appends it, and runs no body. This holds when another process makes the
-- claim. Only a run that resumes a scheduled local activity reads this table.
--
-- `output` holds the payload of a success, encoded as a history payload is.
-- `error` holds the error text of a failure, as `LocalActivityFailed` does.
-- `llm_calls` holds the LLM calls of the body. Their ledger rows need the
-- event id of the append, so they wait for it.
--
-- A row never outlives its run. The append of the result deletes it, and
-- an erasure deletes it too.
--
-- The foreign key takes a SHARE ROW EXCLUSIVE lock on the hot executions
-- table for a moment. A held lock fails the migration after 5 s.
SET LOCAL lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS harvest_kept_local_results (
    id               UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    workflow_exec_id UUID        NOT NULL
        REFERENCES harvest_workflow_executions(id) ON DELETE CASCADE,
    activity_id      UUID        NOT NULL,
    attempt          INTEGER     NOT NULL,
    activity_name    TEXT        NOT NULL,
    succeeded        BOOLEAN     NOT NULL,
    output           JSONB,
    error            TEXT,
    llm_calls        JSONB       NOT NULL DEFAULT '[]'::jsonb,
    kept_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT harvest_kept_local_results_outcome CHECK (
        (succeeded AND output IS NOT NULL AND error IS NULL)
        OR (NOT succeeded AND output IS NULL AND error IS NOT NULL)
    )
);

-- One row for each attempt, and the index of the take.
CREATE UNIQUE INDEX IF NOT EXISTS harvest_kept_local_results_attempt
    ON harvest_kept_local_results (workflow_exec_id, activity_id, attempt);
