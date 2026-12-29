-- The store of stored DAG definitions (issue #3202).
--
-- A stored DAG is a JSON document that the engine runs without a compile.
-- Each name has immutable versions and one active pointer.
--
-- `harvest_dag_definitions` holds the versions. A version is keyed by the
-- SHA-256 of its canonical JSON, so the same document always gets the same
-- key, and a publish of a stored document changes nothing. `document` is
-- TEXT, not JSONB, because JSONB reorders keys and the hash covers the
-- exact bytes.
--
-- `harvest_dag_definition_heads` holds one row per name. `active_hash` is
-- the pointer. Its foreign key keeps it on a stored version. `epoch` counts
-- the moves of the pointer.
--
-- `harvest_dag_definition_activations` logs each move of the pointer with
-- its actor, in the transaction of the move. It is the audit of who
-- activated which version.
--
-- A run does not read these tables. Its start input carries the whole
-- document, so a move of the pointer changes only new starts.
--
-- Triggers refuse each UPDATE of a version row and of a log row. They stop
-- mistakes. They are not a security boundary: the table owner or a
-- superuser can disable them, and TRUNCATE is not guarded.
--
-- The tables are new and not hot. No other session holds a lock on them.
-- The timeout bounds the triggers and the foreign keys all the same.
SET LOCAL lock_timeout = '5s';

CREATE TABLE harvest_dag_definitions (
    name           TEXT        NOT NULL CHECK (name <> ''),
    hash           TEXT        NOT NULL CHECK (hash ~ '^[0-9a-f]{64}$'),
    schema_version INTEGER     NOT NULL CHECK (schema_version >= 1),
    document       TEXT        NOT NULL,
    published_by   TEXT        NOT NULL CHECK (published_by <> ''),
    published_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (name, hash)
);

CREATE TABLE harvest_dag_definition_heads (
    name        TEXT        PRIMARY KEY,
    active_hash TEXT        NOT NULL,
    epoch       BIGINT      NOT NULL CHECK (epoch >= 1),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (name, active_hash) REFERENCES harvest_dag_definitions (name, hash)
);

CREATE TABLE harvest_dag_definition_activations (
    seq          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name         TEXT        NOT NULL,
    from_hash    TEXT,
    to_hash      TEXT        NOT NULL,
    actor        TEXT        NOT NULL CHECK (actor <> ''),
    activated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (name, to_hash) REFERENCES harvest_dag_definitions (name, hash)
);

CREATE INDEX harvest_dag_definition_activations_name_idx
    ON harvest_dag_definition_activations (name, seq);

CREATE OR REPLACE FUNCTION harvest_dag_definitions_guard_immutable()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $harvest_dag_definitions_3202$
BEGIN
    RAISE EXCEPTION '% is append-only: a stored DAG version never changes', TG_TABLE_NAME
        USING ERRCODE = 'restrict_violation',
              HINT = 'Publish a new version, then activate it.';
END
$harvest_dag_definitions_3202$;

COMMENT ON FUNCTION harvest_dag_definitions_guard_immutable() IS
    'Issue #3202: refuses each UPDATE of a stored DAG version or activation row.';

CREATE TRIGGER harvest_dag_definitions_immutable_trg
    BEFORE UPDATE ON harvest_dag_definitions
    FOR EACH ROW EXECUTE FUNCTION harvest_dag_definitions_guard_immutable();

CREATE TRIGGER harvest_dag_definition_activations_immutable_trg
    BEFORE UPDATE ON harvest_dag_definition_activations
    FOR EACH ROW EXECUTE FUNCTION harvest_dag_definitions_guard_immutable();

COMMENT ON TABLE harvest_dag_definitions IS
    'Issue #3202: immutable stored DAG versions, keyed by (name, content hash).';
COMMENT ON TABLE harvest_dag_definition_heads IS
    'Issue #3202: the active stored DAG version of each name.';
COMMENT ON TABLE harvest_dag_definition_activations IS
    'Issue #3202: the append-only log of stored DAG activations.';
