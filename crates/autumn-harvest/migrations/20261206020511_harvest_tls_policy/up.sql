-- The TLS key exchange policy that an operator stored (issue #2920).
--
-- `[harvest.tls] key_exchange` sets the policy of each process at boot
-- (issue #2866). A stored row beats that config. Each process reads the row
-- every few seconds, so an operator changes a running fleet with no restart.
--
-- One row per database, on the default shard. A NULL `key_exchange` means
-- that the config decides: a reset writes it. `revision` counts every set
-- and reset, so it never goes back. Each change also writes a
-- `harvest_audit_log` row through the admin API.
--
-- The table is new and not hot. The timeout bounds each lock all the same.
SET LOCAL lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS harvest_tls_policy (
    singleton    BOOLEAN     PRIMARY KEY DEFAULT TRUE,
    key_exchange TEXT,
    revision     BIGINT      NOT NULL,
    updated_by   TEXT        NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT harvest_tls_policy_singleton CHECK (singleton),
    CONSTRAINT harvest_tls_policy_key_exchange
        CHECK (key_exchange IN ('prefer-hybrid', 'require-pq')),
    CONSTRAINT harvest_tls_policy_revision CHECK (revision > 0)
);

COMMENT ON TABLE harvest_tls_policy IS
    'The TLS key exchange policy that an operator stored (issue #2920). '
    'It beats [harvest.tls] key_exchange. Each process reads it every few seconds.';
