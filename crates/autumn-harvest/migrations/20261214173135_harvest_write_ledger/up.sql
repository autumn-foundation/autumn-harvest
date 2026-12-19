-- The write ledger of agent writes (issue #3072, epic #2972 phase 5).
--
-- Three sibling tables hold the opt-in export of agent writes. The phase 5
-- record, `docs/design/DESIGN-2972-5-ledger-export.md` section 5.2, holds
-- the design. The SQLite backend gets the same tables in
-- `crates/autumn-harvest-sqlite/src/schema.rs`.
--
-- - `harvest_write_ledger` holds one row per resolved tool step. A row holds
--   codes, ids, times and keyed 32-byte digests only. Each check refuses
--   free text, so no row holds a payload or JSON.
-- - `harvest_write_ledger_keys` holds the sealed digest key of each run. An
--   erasure deletes the key and leaves a marker row with no key material.
-- - `harvest_write_ledger_cursor` is the delivery cursor of the stream, one
--   row per stream and shard. Its shape follows
--   `harvest_audit_export_cursor`.
--
-- ## Cost when the export is off
--
-- The tables are new and stay empty until an operator turns the export on.
-- No existing table changes, so no insert of another table pays for them
-- (issue #1272). The migration adds no event and no writer of
-- `harvest_events`. No table has a foreign key to a hot table.
--
-- ## Locks
--
-- The migration creates its tables, so no other session can hold a lock on
-- them. It locks no existing table. The `lock_timeout` bounds each lock all
-- the same.
SET LOCAL lock_timeout = '5s';

-- ── The ledger rows ───────────────────────────────────────────────────────
--
-- The key is the attempt of an activity and the position of the entry in
-- that attempt. So a repeated insert of one attempt writes no second row.
--
-- A code is 1 to 64 bytes of `a-z`, `0-9`, `_`, `.`, `:` and `-`. An id is
-- 1 to 128 bytes of ASCII letters, digits, `_`, `.`, `:`, `/` and `-`. A tag
-- is `kind` or `kind=code`. A list column holds at most 16 tags or codes,
-- with one space between two of them. `write_ledger/row.rs` in the core
-- crate holds the same rules.
--
-- `flags` packs four booleans: 1 retriable, 2 confined, 4 reconcilable and
-- 8 truncated. The bits keep the table at 29 columns.
CREATE TABLE harvest_write_ledger (
    workflow_exec_id UUID        NOT NULL,
    activity_id      UUID        NOT NULL,
    attempt          BIGINT      NOT NULL,
    entry_index      INTEGER     NOT NULL,
    step             TEXT        NOT NULL,
    activity_type    TEXT        NOT NULL,
    occurred_at      TIMESTAMPTZ NOT NULL,
    call_exec_id     UUID        NULL,
    call_step        BIGINT      NULL,
    call_id          TEXT        NULL,
    tool             TEXT        NULL,
    outcome          TEXT        NULL,
    unknown_cause    TEXT        NULL,
    unknown_attempt  BIGINT      NULL,
    class_scope      TEXT        NULL,
    class_code       TEXT        NULL,
    class_declared   TEXT        NULL,
    class_basis      TEXT        NULL,
    flags            SMALLINT    NOT NULL,
    residue          TEXT        NOT NULL,
    irreversible     TEXT        NOT NULL,
    violations       TEXT        NOT NULL,
    waiver           TEXT        NULL,
    compensation     TEXT        NULL,
    input_digest     BYTEA       NULL,
    output_digest    BYTEA       NULL,
    -- The stamp of the claim (issue #3074). All three stay NULL until the
    -- claim stamps the row once.
    export_seq       BIGINT      NULL,
    chain_prev       BYTEA       NULL,
    chain_hash       BYTEA       NULL,

    PRIMARY KEY (workflow_exec_id, activity_id, attempt, entry_index),

    CONSTRAINT harvest_write_ledger_numbers_check CHECK (
        attempt BETWEEN 0 AND 4294967295
        AND entry_index BETWEEN 0 AND 63
        AND (call_step IS NULL OR call_step BETWEEN 0 AND 4294967295)
        AND (unknown_attempt IS NULL OR unknown_attempt BETWEEN 0 AND 4294967295)
        AND flags BETWEEN 0 AND 15
    ),
    CONSTRAINT harvest_write_ledger_step_check
        CHECK (step IN ('call', 'compensation', 'timeout', 'cancel')),
    CONSTRAINT harvest_write_ledger_codes_check CHECK (
        activity_type ~ '^[a-z0-9_.:-]{1,64}$'
        AND (outcome IS NULL OR outcome ~ '^[a-z0-9_.:-]{1,64}$')
        AND (unknown_cause IS NULL OR unknown_cause ~ '^[a-z0-9_.:-]{1,64}$')
        AND (class_scope IS NULL OR class_scope ~ '^[a-z0-9_.:-]{1,64}$')
        AND (class_code IS NULL OR class_code ~ '^[a-z0-9_.:-]{1,64}$')
        AND (class_declared IS NULL OR class_declared ~ '^[a-z0-9_.:-]{1,64}$')
        AND (class_basis IS NULL OR class_basis ~ '^[a-z0-9_.:-]{1,64}$')
        AND (waiver IS NULL OR waiver ~ '^[a-z0-9_.:-]{1,64}$')
    ),
    CONSTRAINT harvest_write_ledger_ids_check CHECK (
        (call_id IS NULL OR call_id ~ '^[A-Za-z0-9_.:/-]{1,128}$')
        AND (tool IS NULL OR tool ~ '^[A-Za-z0-9_.:/-]{1,128}$')
    ),
    CONSTRAINT harvest_write_ledger_lists_check CHECK (
        residue ~ '^([a-z0-9_.:-]{1,64}(=[a-z0-9_.:-]{1,64})?( [a-z0-9_.:-]{1,64}(=[a-z0-9_.:-]{1,64})?){0,15})?$'
        AND irreversible ~ '^([a-z0-9_.:-]{1,64}(=[a-z0-9_.:-]{1,64})?( [a-z0-9_.:-]{1,64}(=[a-z0-9_.:-]{1,64})?){0,15})?$'
        AND violations ~ '^([a-z0-9_.:-]{1,64}( [a-z0-9_.:-]{1,64}){0,15})?$'
        AND (compensation IS NULL
             OR compensation ~ '^[a-z0-9_.:-]{1,64}(=[a-z0-9_.:-]{1,64})?$')
    ),
    -- A call reference is whole or absent. So is an unknown outcome and a
    -- class. A class bit needs a class, and the reconcilable bit needs an
    -- unknown outcome.
    CONSTRAINT harvest_write_ledger_groups_check CHECK (
        num_nulls(call_exec_id, call_step, call_id) IN (0, 3)
        AND num_nulls(unknown_cause, unknown_attempt) IN (0, 2)
        AND num_nulls(class_scope, class_code, class_basis) IN (0, 3)
        AND (class_scope IS NOT NULL OR (class_declared IS NULL AND flags & 3 = 0))
        AND (unknown_cause IS NOT NULL OR flags & 4 = 0)
    ),
    -- Only a call step holds a digest, and a digest is 32 bytes.
    CONSTRAINT harvest_write_ledger_digests_check CHECK (
        (input_digest IS NULL OR (step = 'call' AND octet_length(input_digest) = 32))
        AND (output_digest IS NULL OR (step = 'call' AND octet_length(output_digest) = 32))
    ),
    -- The stamp is whole or absent, and its seq starts at 1.
    CONSTRAINT harvest_write_ledger_stamp_check CHECK (
        num_nulls(export_seq, chain_prev, chain_hash) IN (0, 3)
        AND (export_seq IS NULL OR export_seq >= 1)
        AND (chain_prev IS NULL OR octet_length(chain_prev) = 32)
        AND (chain_hash IS NULL OR octet_length(chain_hash) = 32)
    )
);

COMMENT ON TABLE harvest_write_ledger IS
    'The opt-in write ledger of agent writes (issue #3072). Codes, ids, times '
    'and keyed digests only. The claim stamps a row once. See '
    'docs/design/DESIGN-2972-5-ledger-export.md.';

-- The claim scan reads the unstamped rows in time order.
CREATE INDEX harvest_write_ledger_unexported_idx
    ON harvest_write_ledger (occurred_at, workflow_exec_id, activity_id, attempt, entry_index)
    WHERE export_seq IS NULL;

-- The delivery scan reads by seq. The index is unique, so no two rows of
-- one database share a seq.
CREATE UNIQUE INDEX harvest_write_ledger_export_seq_idx
    ON harvest_write_ledger (export_seq)
    WHERE export_seq IS NOT NULL;

-- ── The stamp-once guard ──────────────────────────────────────────────────
--
-- A row changes once: the claim sets the three stamp columns of an
-- unstamped row. Each other `UPDATE` fails. The check compares the whole
-- row with the stamp columns cleared, so a new column is guarded by
-- default. `DELETE` stays open for retention.
CREATE FUNCTION harvest_write_ledger_stamp_once() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path = pg_catalog
AS $harvest_write_ledger_3072$
DECLARE
    probe record;
BEGIN
    IF OLD.export_seq IS NULL AND NEW.export_seq IS NOT NULL THEN
        probe := NEW;
        probe.export_seq := NULL;
        probe.chain_prev := NULL;
        probe.chain_hash := NULL;
        IF probe IS NOT DISTINCT FROM OLD THEN
            RETURN NEW;
        END IF;
    END IF;
    RAISE EXCEPTION 'harvest_write_ledger is append-only: the claim stamps a row once (issue #3072)'
        USING ERRCODE = 'restrict_violation';
END;
$harvest_write_ledger_3072$;

CREATE TRIGGER harvest_write_ledger_stamp_once_trg
    BEFORE UPDATE ON harvest_write_ledger
    FOR EACH ROW EXECUTE FUNCTION harvest_write_ledger_stamp_once();

-- ── The digest keys ───────────────────────────────────────────────────────
--
-- One row per run. A live row holds the key sealed under the deployment root
-- `root_id`. The root is held outside the database, so a copy of this table
-- alone tests no guess against a digest.
--
-- An erasure deletes the live row and adds a marker row with both columns
-- NULL. The marker keeps a later insert from adding a fresh key for the
-- run. Each insert is `ON CONFLICT DO NOTHING`, and a trigger refuses every
-- `UPDATE`.
CREATE TABLE harvest_write_ledger_keys (
    workflow_exec_id UUID        PRIMARY KEY,
    root_id          TEXT        NULL,
    sealed_key       BYTEA       NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT harvest_write_ledger_keys_check CHECK (
        num_nulls(root_id, sealed_key) IN (0, 2)
        AND (root_id IS NULL OR root_id ~ '^[a-z0-9_.:-]{1,64}$')
        AND (sealed_key IS NULL OR octet_length(sealed_key) = 32)
    )
);

COMMENT ON TABLE harvest_write_ledger_keys IS
    'The sealed write ledger digest key of each run (issue #3072). A row with '
    'no key marks a destroyed key. Rows are never updated.';

CREATE FUNCTION harvest_write_ledger_keys_immutable() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path = pg_catalog
AS $harvest_write_ledger_3072$
BEGIN
    RAISE EXCEPTION 'harvest_write_ledger_keys is append-only: a key row never changes (issue #3072)'
        USING ERRCODE = 'restrict_violation';
END;
$harvest_write_ledger_3072$;

CREATE TRIGGER harvest_write_ledger_keys_immutable_trg
    BEFORE UPDATE ON harvest_write_ledger_keys
    FOR EACH ROW EXECUTE FUNCTION harvest_write_ledger_keys_immutable();

-- ── The delivery cursor ───────────────────────────────────────────────────
--
-- One row per stream and shard, in the database of that shard. The exporter
-- provisions it (issue #3074), as it does `harvest_audit_export_cursor`.
--
-- `last_assigned_seq` and `claim_epoch` never move back, so no seq and no
-- epoch is used twice. A row is never deleted. A deleted row would restart
-- the seq at 0 and give a receiver two records under one seq.
CREATE TABLE harvest_write_ledger_cursor (
    stream_id            TEXT        NOT NULL,
    shard_id             INTEGER     NOT NULL,
    last_assigned_seq    BIGINT      NOT NULL DEFAULT 0,
    last_acked_seq       BIGINT      NOT NULL DEFAULT 0,
    claim_epoch          BIGINT      NOT NULL DEFAULT 0,
    lease_until          TIMESTAMPTZ NULL,
    next_attempt_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    consecutive_failures INTEGER     NOT NULL DEFAULT 0,
    last_status          INTEGER     NULL,
    last_error           TEXT        NULL,
    last_delivered_at    TIMESTAMPTZ NULL,
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    retired_at           TIMESTAMPTZ NULL,
    chain_head           BYTEA       NULL,
    chain_start_seq      BIGINT      NULL,
    chain_head_seq       BIGINT      NULL,
    chain_newest_at      TIMESTAMPTZ NULL,
    chain_mac            BYTEA       NULL,

    PRIMARY KEY (stream_id, shard_id),

    CONSTRAINT harvest_write_ledger_cursor_check CHECK (
        stream_id ~ '^[a-z0-9_.:-]{1,64}$'
        AND shard_id >= 0
        AND last_acked_seq >= 0
        AND last_assigned_seq >= 0
        AND claim_epoch >= 0
        AND consecutive_failures >= 0
        AND last_acked_seq <= last_assigned_seq
        AND (chain_head IS NULL OR octet_length(chain_head) = 32)
        AND (chain_mac IS NULL OR octet_length(chain_mac) = 32)
    )
);

COMMENT ON TABLE harvest_write_ledger_cursor IS
    'The delivery cursor of the write ledger export, one row per stream and '
    'shard (issue #3072). Its assigned seq and its epoch never move back, and '
    'a row is never deleted.';

CREATE FUNCTION harvest_write_ledger_cursor_forward() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path = pg_catalog
AS $harvest_write_ledger_3072$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'harvest_write_ledger_cursor: a cursor row is never deleted (issue #3072)'
            USING ERRCODE = 'restrict_violation';
    END IF;
    IF NEW.stream_id IS DISTINCT FROM OLD.stream_id
       OR NEW.shard_id IS DISTINCT FROM OLD.shard_id
       OR NEW.last_assigned_seq < OLD.last_assigned_seq
       OR NEW.claim_epoch < OLD.claim_epoch THEN
        RAISE EXCEPTION 'harvest_write_ledger_cursor never moves back (issue #3072)'
            USING ERRCODE = 'restrict_violation';
    END IF;
    RETURN NEW;
END;
$harvest_write_ledger_3072$;

CREATE TRIGGER harvest_write_ledger_cursor_forward_trg
    BEFORE UPDATE OR DELETE ON harvest_write_ledger_cursor
    FOR EACH ROW EXECUTE FUNCTION harvest_write_ledger_cursor_forward();
