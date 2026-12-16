//! Conversion of `harvest_events` to the partitioned layout.

#[cfg(feature = "db")]
use super::catalog::detect_layout;
#[cfg(feature = "db")]
use super::catalog::list_partitions;
#[cfg(feature = "db")]
use super::config::EnableMode;
use super::config::EnableOptions;
#[cfg(feature = "db")]
use super::config::EnableReport;
#[cfg(feature = "db")]
use super::config::EventLayout;
use super::constants::BOUNDED_RENAME_FN;
use super::constants::DEFAULT_PARTITION;
use super::constants::EXEC_FK_TRIGGER;
use super::constants::EXEC_FK_TRIGGER_TGTYPE;
use super::constants::LEGACY_PARTITION;
use super::constants::LEGACY_RENAME_SUFFIX;
use super::constants::NOT_HARVEST_FK_SQL;
use super::constants::PARTITION_PREFIX;
use super::constants::WE_CREATED_AT_IDX_OWNERSHIP_TAG;
use super::constants::expected_cohort_ck_def_sql;
use super::constants::not_the_append_only_guard_sql;
#[cfg(feature = "db")]
use super::create::ensure_partitions;
use super::preflight::HARVEST_OWNED_CONSTRAINT_EXEMPTION_SQL;
#[cfg(feature = "db")]
use super::preflight::explicitly_published_by;
#[cfg(feature = "db")]
use super::preflight::incompatible_publications;
#[cfg(feature = "db")]
use super::preflight::refuse_if_dependent_views;
#[cfg(feature = "db")]
use super::preflight::refuse_if_operator_triggers;
#[cfg(feature = "db")]
use super::preflight::refuse_if_row_security;
#[cfg(feature = "db")]
use super::preflight::refuse_if_unique_index_without_cohort;
#[cfg(feature = "db")]
use super::preflight::refuse_if_unreplayable_constraints;
use super::sql::cohort_function_sql;
#[cfg(feature = "db")]
use crate::error::HarvestError;
#[cfg(feature = "db")]
use crate::error::HarvestResult;
#[cfg(feature = "db")]
use diesel_async::AsyncPgConnection;
#[cfg(feature = "db")]
use jiff::Timestamp;

/// Convert this shard's `harvest_events` to the partitioned layout.
///
/// Idempotent: on an already-partitioned shard it reports
/// [`EnableMode::AlreadyPartitioned`] and changes nothing.
///
/// Two paths, chosen by whether the table has rows:
///
/// - **[`EnableMode::Fresh`]** — empty table, recreated as partitioned. Instant.
/// - **[`EnableMode::AttachLegacy`]** — the existing table is attached *whole*
///   as the pre-cutover partition. No row is copied, moved or rewritten; the
///   `cohort` column already carries its `-infinity` sentinel from the
///   migration's metadata-only `ADD COLUMN … DEFAULT`.
///
/// The whole conversion runs in ONE transaction under a bounded `lock_timeout`,
/// so a failure leaves the deployment exactly as it was. A large table can
/// make the in-transaction index builds and constraint validation hold that
/// lock too long. Use [`migration_plan`](super::migration_plan) for it instead. It emits the same
/// algorithm with the expensive steps outside the lock window
/// (`CREATE INDEX CONCURRENTLY`, `NOT VALID` + `VALIDATE CONSTRAINT`).
///
/// # Errors
///
/// [`HarvestError::Config`] for invalid options. [`HarvestError::Database`] if
/// any step fails, including the lock timeout. The timeout is the designed
/// outcome when a long transaction holds `harvest_events`.
///
/// [`HarvestError::Config`] also when a logical-replication publication would
/// break — see [`incompatible_publications`].
#[cfg(feature = "db")]
pub async fn enable_partitioning(
    conn: &mut AsyncPgConnection,
    opts: &EnableOptions,
) -> HarvestResult<EnableReport> {
    opts.validate()?;
    if let EventLayout::Partitioned { cohort_width_secs } = detect_layout(conn).await? {
        return Ok(EnableReport {
            mode: EnableMode::AlreadyPartitioned,
            partitions_created: Vec::new(),
            cohort_width_secs,
        });
    }

    if opts.allow_incompatible_publications {
        // The override above is documented for a FOR ALL
        // TABLES publication. It resolves membership by name, so it
        // covers the new parent this call creates automatically. An
        // EXPLICIT membership does not: it stays pinned to the OID of the
        // relation this call renames away. See `explicitly_published_by`.
        // The override cannot cover that case, so this check still
        // refuses even though the broad one below was skipped.
        let explicit = explicitly_published_by(conn).await?;
        if !explicit.is_empty() {
            return Err(HarvestError::Config(format!(
                "harvest_events is explicitly listed in {}, not merely covered by a FOR \
                 ALL TABLES or FOR TABLES IN SCHEMA publication. allow_incompatible_publications \
                 does not cover this case: explicit membership is pinned to this \
                 relation's OID. This conversion renames it to harvest_events_legacy and \
                 creates a new relation named harvest_events, so the publication stays \
                 attached to the old one and the new parent publishes nothing, even with \
                 publish_via_partition_root = true. Switch {} to a FOR ALL TABLES or FOR \
                 TABLES IN SCHEMA publication, or drop this membership, before converting.",
                explicit.join(", "),
                explicit.join(", ")
            )));
        }
    } else {
        let pubs = incompatible_publications(conn).await?;
        if !pubs.is_empty() {
            return Err(HarvestError::Config(format!(
                "harvest_events is published by {}, and the partitioned layout is not \
                 compatible with a flat logical-replication subscriber. Two separate \
                 breaks: with publish_via_partition_root = false the rows publish under \
                 leaf partition names the standby has no tables for, which stops the \
                 subscription; and reclamation becomes DROP TABLE, which is DDL and is \
                 never replicated, while the execution delete no longer cascades — so the \
                 standby keeps every event forever and `harvest backup verify` reports it \
                 Incoherent (DanglingEventExecution). Setting \
                 publish_via_partition_root = true fixes only the first. Run the \
                 partitioned layout on the subscriber too, with \
                 `ALTER PUBLICATION <name> SET (publish_via_partition_root = true)`, then \
                 set EnableOptions::allow_incompatible_publications to proceed.",
                pubs.join(", ")
            )));
        }
    }

    refuse_if_row_security(conn, "convert").await?;
    refuse_if_unique_index_without_cohort(conn, "convert").await?;
    refuse_if_dependent_views(conn, "convert").await?;
    refuse_if_operator_triggers(conn, "convert").await?;
    refuse_if_unreplayable_constraints(conn, "convert").await?;

    let width = opts.cohort_width_secs;
    let now = Timestamp::now();

    // `enable_sql` is the single implementation of the conversion. The test
    // harness feeds the same string to a container's init SQL. So no second
    // copy of these steps here can drift out of sync with it.
    //
    // Sent through `batch_execute`, not `sql_query`. The script is two
    // statements: the cohort function, then the `DO` block. The extended
    // protocol that `sql_query` uses rejects multiple commands in one prepared
    // statement. `batch_execute` uses the simple query protocol. There a
    // multi-statement string runs as ONE implicit transaction, so the
    // conversion stays atomic. A failure anywhere rolls the whole script back
    // and leaves the deployment exactly as it was.
    diesel_async::SimpleAsyncConnection::batch_execute(conn, &enable_sql(opts))
        .await
        .map_err(|e| HarvestError::Database(format!("partition enable script failed: {e}")))?;

    // Report which path the script took by reading the catalog it produced,
    // not by predicting it. The script decides whether the table had rows,
    // under the lock it holds.
    let mode = match list_partitions(conn)
        .await?
        .into_iter()
        .find(|p| p.name == LEGACY_PARTITION)
    {
        Some(legacy) => EnableMode::AttachLegacy {
            cutover: legacy.upper.unwrap_or(now),
        },
        None => EnableMode::Fresh,
    };

    let (partitions_created, lookahead_blocked) =
        ensure_partitions(conn, now, opts.lookahead_cohorts, opts.lock_timeout).await?;
    if !lookahead_blocked.is_empty() {
        // Not an error: the conversion itself already committed, and
        // `created` is non-empty (the all-blocked case errors inside
        // `ensure_partitions` above). So this is a partial catch-up gap, not
        // a failed enable. Left for the next maintenance tick to close, same
        // as any other tick.
        tracing::warn!(
            blocked = %lookahead_blocked.join(", "),
            "harvest partition enable: the lookahead window is not fully covered; \
             the next maintenance tick will retry the rest"
        );
    }
    Ok(EnableReport {
        mode,
        partitions_created,
        cohort_width_secs: width,
    })
}

/// The complete, self-contained SQL that converts a fresh or small
/// `harvest_events` to the partitioned layout.
///
/// This is the **single implementation** of the conversion.
/// [`enable_partitioning`] executes exactly this script, then reads the
/// resulting catalog to report which path it took. The test harness feeds the
/// same string to a container's `init_sql`. One environment variable then
/// re-runs the entire DB test corpus against the partitioned layout (issue
/// #958, AC2). There is deliberately no second copy of these steps in Rust.
///
/// It introspects, not hard-codes. The index set is read from the catalog and
/// replayed. So a later migration that adds an index to `harvest_events` is
/// carried onto the partitioned parent with no change here.
///
/// Idempotent — a second run against an already-partitioned table returns
/// immediately.
///
/// A large table can make the in-transaction index builds and constraint
/// validation hold `ACCESS EXCLUSIVE` too long. Use [`migration_plan`](super::migration_plan) for it
/// instead: the same algorithm with the expensive steps outside the lock
/// window.
// One `format!` of a SQL script. Splitting it to satisfy a line budget would
// scatter a single readable runbook across helpers that only ever concatenate.
#[allow(clippy::too_many_lines)]
#[must_use]
pub fn enable_sql(opts: &EnableOptions) -> String {
    let width = opts.cohort_width_secs.max(1);
    let lookahead = opts.lookahead_cohorts;
    let lock_ms = opts.lock_timeout.as_millis().max(1);
    let cohort_fn = cohort_function_sql(width);
    let suffix_len = LEGACY_RENAME_SUFFIX.len();
    // Inlined, not run as a following statement. On a shard that was empty,
    // the legacy table is dropped before this block ends. So the ACLs must be
    // read while it still exists.
    let copy_acl = copy_acl_body(LEGACY_PARTITION, "harvest_events");
    let bounded_rename_fn = bounded_rename_fn_sql();
    let expected_cohort_ck_stmt = expected_cohort_ck_def_sql("cutover");
    let not_the_guard = not_the_append_only_guard_sql();
    let create_guard = crate::append_only::create_guard_trigger_sql();
    let guard = crate::append_only::GUARD_TRIGGER;
    let create_projection = crate::entity_state::create_projection_trigger_sql();
    let projection = crate::entity_state::PROJECTION_TRIGGER;
    let create_outbox = crate::external_outbox::create_projection_trigger_sql();
    let outbox = crate::external_outbox::PROJECTION_TRIGGER;
    // The view, trigger and unique-index rechecks below
    // all close the same preflight-to-lock gap for a publication too.
    // See `incompatible_publications` for why a leaf-publishing
    // publication silently stops a logical-replication standby.
    //
    // Narrowed, not omitted, under the override -- mirroring how the Rust
    // preflight above narrows its own publication check. See
    // `explicitly_published_by` for why the override cannot cover an
    // EXPLICIT membership. It stays pinned to the OID of the relation
    // this block is about to rename. So this recheck must still catch
    // one added in the preflight-to-lock gap.
    let publication_recheck = if opts.allow_incompatible_publications {
        format!(
            "    SELECT string_agg(DISTINCT p.pubname, ', ') INTO bad_pub\n      \
             FROM pg_publication p\n     \
             JOIN pg_publication_rel pr ON pr.prpubid = p.oid\n     \
             JOIN pg_class c ON c.oid = pr.prrelid\n     \
             JOIN pg_namespace n ON n.oid = c.relnamespace\n     \
             WHERE n.nspname = current_schema()\n       \
             AND c.relname = '{LEGACY_PARTITION}';\n    \
             IF bad_pub IS NOT NULL THEN\n        \
             RAISE EXCEPTION 'harvest #958: harvest_events is explicitly listed in %, \
             added after the preflight check ran. allow_incompatible_publications does \
             not cover this: explicit membership is pinned to this relation''s OID, so \
             the rename below leaves the publication attached to harvest_events_legacy, \
             and the new partitioned parent publishes nothing. Switch % to a FOR ALL \
             TABLES or FOR TABLES IN SCHEMA publication, or drop this membership, \
             before re-running.', bad_pub, bad_pub;\n    \
             END IF;\n"
        )
    } else {
        format!(
            "    SELECT string_agg(DISTINCT t.pubname, ', ') INTO bad_pub\n      \
             FROM pg_publication_tables t\n     \
             WHERE t.schemaname = current_schema()\n       \
             AND t.tablename = '{LEGACY_PARTITION}';\n    \
             IF bad_pub IS NOT NULL THEN\n        \
             RAISE EXCEPTION 'harvest #958: harvest_events is published by %, added \
             after the preflight check ran but before this transaction''s ACCESS \
             EXCLUSIVE lock. Run the partitioned layout on the subscriber too, or \
             drop the publication, then re-run.', bad_pub;\n    \
             END IF;\n"
        )
    };
    format!(
        r#"-- Issue #958: convert harvest_events to the partitioned layout.
-- Generated by autumn_harvest::partition::enable_sql(); safe to re-run.
DO $harvest_enable_958$
DECLARE
    width_secs  bigint := {width};
    lookahead   int    := {lookahead};
    idx_defs    text[];
    idx_def     text;
    obj         record;
    cutover     timestamptz;
    lo          timestamptz;
    hi          timestamptz;
    step        int;
    had_rows    boolean;
    we_idx_existed boolean;
    bad_view    text;
    bad_trg     text;
    bad_idx     text;
    bad_con     text;
    expected_cohort_ck text;
    bad_rls     text;
    rls_flag    boolean;
    bad_pub     text;
    renamed_fkey text;
    renamed_pkey text;
    renamed_uniq text;
    renamed      text;
{COPY_ACL_DECLARE}
BEGIN
    -- Idempotent: already partitioned, nothing to do.
    IF (SELECT c.relkind
          FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE c.relname = 'harvest_events' AND n.nspname = current_schema()) = 'p'
    THEN
        RETURN;
    END IF;

    -- Fail fast rather than queue: a conversion that cannot get the lock must
    -- not leave every append waiting behind it.
    EXECUTE 'SET LOCAL lock_timeout = ' || quote_literal('{lock_ms}ms');

    -- Review finding: `idx_defs` below used to be captured by a plain read
    -- with no lock at all, which does not conflict with a concurrent
    -- `CREATE UNIQUE INDEX ... (cohort, ...)`. Such an index could commit
    -- in the gap between that read and the rename further down, and would
    -- then be absent from every new partition regardless. An explicit lock
    -- here, mirroring the large-table plan's own `LOCK TABLE` step, closes
    -- the gap without moving the capture past the rename: see the comment
    -- on `idx_defs` below for why the capture must stay on this side of it.
    EXECUTE 'LOCK TABLE harvest_events IN ACCESS EXCLUSIVE MODE';

    -- Deliberately INSIDE the idempotency guard above. Replacing the cohort
    -- function is what changes the partition grid, so running it before the
    -- guard would let `enable --cohort-width-secs X` on an ALREADY-partitioned
    -- shard silently re-cut the grid: `detect_layout` would read back the new
    -- width while every existing partition still had the old bounds, and the
    -- next `ensure_partitions` would get `would overlap` on every cohort --
    -- swallowed as a benign race, so nothing created and nothing reported.
    EXECUTE $harvest_cohort_def${cohort_fn}$harvest_cohort_def$;

    -- The legacy partition covers everything below the current cohort. Every
    -- pre-conversion row carries the migration's `-infinity` sentinel, so all
    -- of them fall inside it with no row touched; every row appended from here
    -- takes the new DEFAULT, whose value is at or after this instant. The two
    -- ranges meet exactly, with no gap and no overlap -- and because wall clock
    -- only advances, no later append can route back into legacy. The legacy
    -- partition is sealed from the moment it is attached.
    cutover := harvest_event_cohort(now());

    -- Review finding: the cohort-CHECK exemption further down used to
    -- match any same-named, same-shaped constraint regardless of its
    -- bound. Computed here, once the real cutover is known, so that
    -- exemption can require an exact match against it instead.
    expected_cohort_ck := {expected_cohort_ck_stmt};

    -- Captured here, already holding ACCESS EXCLUSIVE via the explicit
    -- `LOCK TABLE` above, so no concurrent `CREATE UNIQUE INDEX ...
    -- (cohort, ...)` can commit in the gap between this read and the
    -- rename below. Deliberately still captured BEFORE the rename,
    -- though, and not from `{LEGACY_PARTITION}` after it: every
    -- definition `pg_get_indexdef` returns here names `harvest_events`
    -- verbatim, and it is exactly that name -- freed by the rename below,
    -- then reclaimed by the new parent -- that makes the FOREACH replay
    -- further down land on the new table. Querying by the post-rename
    -- name would bake `{LEGACY_PARTITION}` into every captured
    -- definition instead, and replaying those verbatim recreates each
    -- index on the LEGACY table, not the new parent. Constraint-backed
    -- indexes are excluded: their replacements must include the
    -- partition key and are added explicitly further down.
    SELECT coalesce(array_agg(pg_get_indexdef(i.indexrelid)), ARRAY[]::text[])
      INTO idx_defs
      FROM pg_index i
      JOIN pg_class c ON c.oid = i.indrelid
      JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE c.relname = 'harvest_events' AND n.nspname = current_schema()
       AND NOT EXISTS (SELECT 1 FROM pg_constraint con WHERE con.conindid = i.indexrelid);

    -- Detached so the sequence survives a DROP of an empty legacy table and can
    -- be re-owned by the new parent. The BIGSERIAL cursor must stay continuous
    -- across the conversion: reusing an id already present in the legacy
    -- partition would violate the parent's primary key.
    EXECUTE 'ALTER SEQUENCE harvest_events_id_seq OWNED BY NONE';
    EXECUTE 'ALTER TABLE harvest_events RENAME TO {LEGACY_PARTITION}';

    -- Review finding: the dependent-view and operator-trigger checks run
    -- in Rust, a separate round-trip before this script starts. A session
    -- that created either kind of object in that gap could commit before
    -- the rename above took its lock, and the object would then be
    -- silently stranded on the table the rename just moved out from under
    -- it. Repeat both checks now, holding the ACCESS EXCLUSIVE lock this
    -- rename just acquired. Postgres tracks both dependencies by OID, so
    -- the rename does not hide either one — querying by the new name,
    -- {LEGACY_PARTITION}, still finds them.
    SELECT string_agg(DISTINCT (v_ns.nspname || '.' || v.relname), ', '
                      ORDER BY (v_ns.nspname || '.' || v.relname))
      INTO bad_view
      FROM pg_depend d
      JOIN pg_rewrite r ON r.oid = d.objid
      JOIN pg_class v ON v.oid = r.ev_class
      JOIN pg_namespace v_ns ON v_ns.oid = v.relnamespace
      JOIN pg_class t ON t.oid = d.refobjid
      JOIN pg_namespace t_ns ON t_ns.oid = t.relnamespace
     WHERE t.relname = '{LEGACY_PARTITION}' AND t_ns.nspname = current_schema()
       AND v.relkind IN ('v', 'm');
    IF bad_view IS NOT NULL THEN
        RAISE EXCEPTION 'harvest #958: view(s) depend on harvest_events (%), created after \
the preflight check ran but before this transaction''s ACCESS EXCLUSIVE lock. Drop the view \
(and recreate it against harvest_events afterward), then re-run.', bad_view;
    END IF;

    SELECT string_agg(DISTINCT tg.tgname, ', ' ORDER BY tg.tgname) INTO bad_trg
      FROM pg_trigger tg
      JOIN pg_class c ON c.oid = tg.tgrelid
      JOIN pg_namespace n ON n.oid = c.relnamespace
      JOIN pg_proc p ON p.oid = tg.tgfoid
     WHERE c.relname = '{LEGACY_PARTITION}' AND n.nspname = current_schema()
       AND NOT tg.tgisinternal
       AND NOT (tg.tgname = '{EXEC_FK_TRIGGER}'
                AND p.proname = 'harvest_events_require_execution'
                AND p.pronamespace = c.relnamespace
                AND tg.tgtype = {EXEC_FK_TRIGGER_TGTYPE}
                AND tg.tgnargs = 0
                AND tg.tgqual IS NULL
                AND tg.tgenabled = 'O')
       AND {not_the_guard};
    IF bad_trg IS NOT NULL THEN
        RAISE EXCEPTION 'harvest #958: trigger(s) on harvest_events not carried by CREATE \
TABLE ... (LIKE ...) (%), installed after the preflight check ran but before this \
transaction''s ACCESS EXCLUSIVE lock. Drop the trigger (and recreate it against \
harvest_events afterward), then re-run.', bad_trg;
    END IF;

    -- Review finding: the view and trigger rechecks above closed the
    -- identical preflight-to-lock gap for those two guards, but not for
    -- row security -- `CREATE TABLE ... (LIKE ...)` copies neither
    -- `relrowsecurity`/`relforcerowsecurity` nor any `pg_policy` row.
    SELECT COALESCE(bool_or(c.relrowsecurity OR c.relforcerowsecurity), false) INTO rls_flag
      FROM pg_class c
      JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE c.relname = '{LEGACY_PARTITION}' AND n.nspname = current_schema();
    SELECT string_agg(p.polname, ', ' ORDER BY p.polname) INTO bad_rls
      FROM pg_policy p
      JOIN pg_class c ON c.oid = p.polrelid
      JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE c.relname = '{LEGACY_PARTITION}' AND n.nspname = current_schema();
    IF rls_flag OR bad_rls IS NOT NULL THEN
        RAISE EXCEPTION 'harvest #958: harvest_events has row level security configured \
(policies: %), configured after the preflight check ran but before this transaction''s \
ACCESS EXCLUSIVE lock. Drop the policy (and DISABLE ROW LEVEL SECURITY) if obsolete, or \
reproduce it on the converted layout by hand, then re-run.',
            COALESCE(bad_rls, 'none, but row security is enabled');
    END IF;
{publication_recheck}
    -- Review finding: a constraint-backed unique index -- one an operator
    -- adds with `ALTER TABLE ... ADD CONSTRAINT ... UNIQUE` -- is excluded
    -- from `idx_defs` unconditionally, and nothing replays it. Added
    -- between the Rust-side preflight (a separate round-trip before this
    -- script starts) and the explicit lock this script itself took above,
    -- it would silently vanish from every new partition. Recheck now,
    -- holding that same lock, the same way the view and trigger checks
    -- just did.
    SELECT string_agg(i.indexrelid::regclass::text, ', ' ORDER BY 1) INTO bad_idx
      FROM pg_index i
      JOIN pg_class c ON c.oid = i.indrelid
      JOIN pg_namespace n ON n.oid = c.relnamespace
      JOIN pg_attribute ca
        ON ca.attrelid = c.oid AND ca.attname = 'cohort'
     WHERE c.relname = '{LEGACY_PARTITION}' AND n.nspname = current_schema()
       AND i.indisunique
       AND {HARVEST_OWNED_CONSTRAINT_EXEMPTION_SQL}
       AND (
           EXISTS (SELECT 1 FROM pg_constraint con WHERE con.conindid = i.indexrelid)
           OR NOT EXISTS (
               SELECT 1 FROM generate_series(0, i.indnkeyatts - 1) k
                WHERE i.indkey[k] = ca.attnum
           )
       );
    IF bad_idx IS NOT NULL THEN
        RAISE EXCEPTION 'harvest #958: harvest_events carries a unique index that cannot \
survive conversion unchanged (%), added after the preflight check ran but before this \
transaction''s ACCESS EXCLUSIVE lock. Drop the index or constraint if it is obsolete, or \
recreate it including `cohort` yourself, then re-run.', bad_idx;
    END IF;

    -- Review finding: the view, trigger, row-security, publication and
    -- unique-index rechecks above all close the same preflight-to-lock
    -- gap for a CHECK or foreign-key constraint too -- see
    -- `unreplayable_constraints` for why `CREATE TABLE ... (LIKE ...)`
    -- cannot carry either kind forward.
    SELECT string_agg(DISTINCT con.conname, ', ' ORDER BY con.conname) INTO bad_con
      FROM pg_constraint con
      JOIN pg_class c ON c.oid = con.conrelid
      JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE c.relname = '{LEGACY_PARTITION}' AND n.nspname = current_schema()
       AND con.contype IN ('c', 'f', 'x')
       AND {NOT_HARVEST_FK_SQL}
       AND NOT (
           con.conname IN ('{LEGACY_PARTITION}_cohort_ck', '{LEGACY_PARTITION}_cohort_ck{LEGACY_RENAME_SUFFIX}')
           AND con.contype = 'c'
           AND NOT con.condeferrable
           AND (SELECT array_agg(a.attname::text ORDER BY k)
                  FROM generate_subscripts(con.conkey, 1) k
                  JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = con.conkey[k]
               ) = ARRAY['cohort']
           AND pg_get_constraintdef(con.oid) IN (expected_cohort_ck, expected_cohort_ck || ' NOT VALID')
       );
    IF bad_con IS NOT NULL THEN
        RAISE EXCEPTION 'harvest #958: harvest_events carries a constraint that cannot \
survive conversion unchanged (%), added after the preflight check ran but before this \
transaction''s ACCESS EXCLUSIVE lock. Drop the constraint (and recreate it against \
harvest_events afterward, if it is still needed), then re-run.', bad_con;
    END IF;

    -- Safe only because the explicit `LOCK TABLE` above already holds
    -- ACCESS EXCLUSIVE by this point. Without it, a plain `SELECT EXISTS`
    -- takes only ACCESS SHARE, which does not conflict with a concurrent
    -- INSERT: a workflow that started and wrote its first events in that
    -- gap could commit unseen, `had_rows` would read false, and the ELSE
    -- branch below would DROP the table containing them. Enabling on a
    -- live-but-currently-empty shard is exactly the recommended rollout,
    -- so that window is the common case.
    EXECUTE 'SELECT EXISTS (SELECT 1 FROM {LEGACY_PARTITION})' INTO had_rows;

    -- Renaming a table renames neither its indexes nor its constraints, so
    -- without this the new parent could not reclaim their schema-scoped names.
    --
    -- The rename target is never a bare `obj.n || suffix`. At the 63-byte
    -- identifier limit that renames a name to itself. It never frees it.
    -- See `bounded_rename_fn_sql` for why, and how the safe name is
    -- computed.
    --
    -- `CREATE FUNCTION` is DDL, so it must run through EXECUTE like every
    -- other statement in this block; wrapped in its OWN dollar-quote tag,
    -- distinct from the one the function body uses internally.
    EXECUTE $harvest_br_958_wrap${bounded_rename_fn}$harvest_br_958_wrap$;
    FOR obj IN SELECT conname AS n FROM pg_constraint
                WHERE conrelid = '{LEGACY_PARTITION}'::regclass
                  AND right(conname, {suffix_len}) <> '{LEGACY_RENAME_SUFFIX}'
    LOOP
        renamed := {BOUNDED_RENAME_FN}('constraint', '{LEGACY_PARTITION}'::regclass, obj.n,
                                       '{LEGACY_RENAME_SUFFIX}');
        -- Review finding: the three DROPs below used to assume this
        -- always returns `obj.n || '{LEGACY_RENAME_SUFFIX}'`. It does
        -- not when that name is already taken -- an operator's own
        -- constraint could happen to be named
        -- `harvest_events_pkey{LEGACY_RENAME_SUFFIX}`, for one -- in
        -- which case the function disambiguates to a different name.
        -- A hard-coded DROP would then remove that unrelated operator
        -- constraint and leave the actual renamed original in place,
        -- so `ATTACH PARTITION` later fails on more than one primary
        -- key. Capturing the real returned name here, per built-in
        -- constraint, is what the later DROPs actually target.
        IF obj.n = 'harvest_events_workflow_exec_id_fkey' THEN
            renamed_fkey := renamed;
        ELSIF obj.n = 'harvest_events_pkey' THEN
            renamed_pkey := renamed;
        ELSIF obj.n = 'harvest_events_workflow_exec_id_event_id_key' THEN
            renamed_uniq := renamed;
        END IF;
        EXECUTE format('ALTER TABLE {LEGACY_PARTITION} RENAME CONSTRAINT %I TO %I',
                       obj.n, renamed);
    END LOOP;
    FOR obj IN SELECT indexname AS n FROM pg_indexes
                WHERE schemaname = current_schema() AND tablename = '{LEGACY_PARTITION}'
                  AND right(indexname, {suffix_len}) <> '{LEGACY_RENAME_SUFFIX}'
    LOOP
        EXECUTE format('ALTER INDEX %I RENAME TO %I', obj.n,
                       {BOUNDED_RENAME_FN}('index', NULL, obj.n, '{LEGACY_RENAME_SUFFIX}'));
    END LOOP;
    EXECUTE 'DROP FUNCTION {BOUNDED_RENAME_FN}(text, oid, text, text)';

    -- `LIKE ... INCLUDING DEFAULTS` copies the columns, their NOT NULLs and the
    -- `nextval(...)` id default -- and keeps working when a later migration
    -- adds a column, rather than pinning a hand-written column list that would
    -- silently drop it. Foreign keys are NOT copied, which is the point: the
    -- FK's ON DELETE CASCADE is the row-by-row delete storm being eliminated.
    EXECUTE 'CREATE TABLE harvest_events '
         || '(LIKE {LEGACY_PARTITION} INCLUDING DEFAULTS INCLUDING COMMENTS INCLUDING STORAGE) '
         || 'PARTITION BY RANGE (cohort)';

    -- `LIKE` copies columns, defaults, comments and storage. It does NOT copy
    -- the owner or the ACLs, so on a deployment where migrations run as one
    -- role and the engine connects as another, the runtime's SELECT/INSERT
    -- grants would stay behind on the renamed legacy table and every read and
    -- append would fail from the moment this transaction commits. Replayed
    -- here, while {LEGACY_PARTITION} still exists -- the empty-shard branch
    -- below drops it.
{copy_acl}

    -- Swap the migration's constant `-infinity` sentinel for the live cohort
    -- expression. Metadata-only, and it is what actually routes every
    -- subsequent append: the engine's INSERT statements never mention `cohort`,
    -- so the DEFAULT is always what Postgres uses to pick the partition --
    -- before any row trigger could run.
    --
    -- `clock_timestamp()`, NOT `now()`. `now()` is transaction START time, so a
    -- transaction that began before a cohort boundary and inserts after it
    -- would stamp the PREVIOUS, already-closed cohort -- contradicting the
    -- sealed-partition argument this design rests on, and letting a row appear
    -- in a partition the sweeper has already proved empty.
    -- `append_events_offloaded` holds a transaction across unbounded payload
    -- uploads, so that gap is not hypothetical.
    EXECUTE 'ALTER TABLE harvest_events '
         || 'ALTER COLUMN cohort SET DEFAULT harvest_event_cohort(clock_timestamp())';

    -- Both constraints gain `cohort` because Postgres requires the partition
    -- key in every unique constraint. The second still enforces exactly "one
    -- row per (execution, event_id)": `cohort` comes from a DEFAULT that the
    -- engine never overrides, so it cannot be used to slip a duplicate past it.
    EXECUTE 'ALTER TABLE harvest_events '
         || 'ADD CONSTRAINT harvest_events_pkey PRIMARY KEY (id, cohort)';
    EXECUTE 'ALTER TABLE harvest_events '
         || 'ADD CONSTRAINT harvest_events_workflow_exec_id_event_id_key '
         || 'UNIQUE (workflow_exec_id, event_id, cohort)';

    FOREACH idx_def IN ARRAY idx_defs LOOP
        EXECUTE idx_def;
    END LOOP;

    EXECUTE 'ALTER SEQUENCE harvest_events_id_seq OWNED BY harvest_events.id';

    -- Restores the insert-time half of the FK the partitioned layout cannot
    -- keep. Validate-only: routing has already happened by the time a row
    -- trigger fires, so a trigger that touched the partition key would be
    -- rejected by Postgres outright.
    EXECUTE 'CREATE TRIGGER {EXEC_FK_TRIGGER} BEFORE INSERT ON harvest_events '
         || 'FOR EACH ROW EXECUTE FUNCTION harvest_events_require_execution()';

    -- Issue #1817: `LIKE` copies no triggers, so install the append-only
    -- guard on the new parent. Postgres clones it onto each partition.
    EXECUTE '{create_guard}';
    -- Issue #2259: the entity projection trigger too. Its `WHEN` clause has
    -- quotes, so a dollar quote holds it.
    EXECUTE $harvest_projection_2259${create_projection}$harvest_projection_2259$;
    -- The external outbox trigger too, for the same reason.
    EXECUTE $harvest_outbox_projection${create_outbox}$harvest_outbox_projection$;

    -- The sweeper's tier-1 drop gate reads
    -- `harvest_workflow_executions (created_at)`; without this index that probe
    -- is a sequential scan of the executions table, per cohort, per tick.
    --
    -- Built here rather than in the migration, which is inert on apply: a plain
    -- CREATE INDEX holds SHARE on the executions table for its whole build,
    -- blocking every insert, state update and retention delete, and a
    -- deployment that never opts in would pay that for nothing. This
    -- transaction is the documented fresh/small-table path and already holds
    -- ACCESS EXCLUSIVE on harvest_events; `migration_plan` builds the same
    -- index CONCURRENTLY, outside any lock window, for the large tables where
    -- the difference is felt.
    --
    -- Tagged only when this statement is the one that actually creates the
    -- index -- never when IF NOT EXISTS finds an operator's own index
    -- already at that name. `disable_partitioning` reads the tag back to
    -- decide whether it may drop the index.
    --
    -- Review finding: the existence probe and the CREATE INDEX below are
    -- two separate statements. Without a lock spanning both, a concurrent
    -- session could commit an identically-shaped index between them. This
    -- statement's own IF NOT EXISTS would then skip creation silently, but
    -- `we_idx_existed` was already captured as false, so the index gets
    -- tagged as harvest-owned anyway -- and a later `disable_partitioning`
    -- would drop the OTHER session's index. SHARE UPDATE EXCLUSIVE
    -- conflicts with itself, so it serializes this whole probe-create-tag
    -- sequence against any other session doing the same thing, while still
    -- allowing ordinary reads and writes on the table.
    LOCK TABLE harvest_workflow_executions IN SHARE UPDATE EXCLUSIVE MODE;
    SELECT EXISTS (
        SELECT 1 FROM pg_class c
          JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE c.relname = 'idx_harvest_we_created_at' AND n.nspname = current_schema()
    ) INTO we_idx_existed;
    EXECUTE 'CREATE INDEX IF NOT EXISTS idx_harvest_we_created_at '
         || 'ON harvest_workflow_executions (created_at)';
    IF NOT we_idx_existed THEN
        EXECUTE 'COMMENT ON INDEX idx_harvest_we_created_at IS '
             || quote_literal('{WE_CREATED_AT_IDX_OWNERSHIP_TAG}');
    END IF;

    -- The catch-all, created before any cohort partition so there is never an
    -- instant in which an append could find no partition at all.
    EXECUTE 'CREATE TABLE {DEFAULT_PARTITION} PARTITION OF harvest_events DEFAULT';

    IF had_rows THEN
        -- ATTACH propagates the parent's PRIMARY KEY onto the partition, and a
        -- table may have only one, so the old single-column key must go. `id`
        -- alone can no longer be a key anyway: uniqueness on a partitioned
        -- table has to include the partition column. Global `id` uniqueness is
        -- not lost -- one sequence still feeds every partition.
        --
        -- Dropped by the captured `renamed_*` name, not a hard-coded
        -- `name || suffix`: see the review finding on the rename loop
        -- above for why that guess can target the wrong object. `NULL`
        -- means the original never existed (an operator's own schema
        -- already lacked it), so there is nothing to drop.
        IF renamed_fkey IS NOT NULL THEN
            EXECUTE format('ALTER TABLE {LEGACY_PARTITION} DROP CONSTRAINT %I', renamed_fkey);
        END IF;
        IF renamed_pkey IS NOT NULL THEN
            EXECUTE format('ALTER TABLE {LEGACY_PARTITION} DROP CONSTRAINT %I', renamed_pkey);
        END IF;
        IF renamed_uniq IS NOT NULL THEN
            EXECUTE format('ALTER TABLE {LEGACY_PARTITION} DROP CONSTRAINT %I', renamed_uniq);
        END IF;
        EXECUTE 'CREATE UNIQUE INDEX IF NOT EXISTS {LEGACY_PARTITION}_pk_idx '
             || 'ON {LEGACY_PARTITION} (id, cohort)';
        EXECUTE 'CREATE UNIQUE INDEX IF NOT EXISTS {LEGACY_PARTITION}_exec_event_idx '
             || 'ON {LEGACY_PARTITION} (workflow_exec_id, event_id, cohort)';
        -- The NOT VALID + VALIDATE pair is what lets ATTACH skip its own
        -- full-table verification scan. In one transaction here (fresh/small
        -- scale); migration_plan() splits it out so the validation scan runs
        -- under SHARE UPDATE EXCLUSIVE on a large live table.
        EXECUTE format(
            'ALTER TABLE {LEGACY_PARTITION} ADD CONSTRAINT {LEGACY_PARTITION}_cohort_ck '
            || 'CHECK (cohort < %L) NOT VALID', cutover);
        EXECUTE 'ALTER TABLE {LEGACY_PARTITION} '
             || 'VALIDATE CONSTRAINT {LEGACY_PARTITION}_cohort_ck';
        -- ATTACH clones the parent's append-only guard. It fails if the
        -- partition already has a trigger of that name, so drop the old copy
        -- first. The lock this block holds closes the gap between the two.
        EXECUTE 'DROP TRIGGER IF EXISTS {guard} ON {LEGACY_PARTITION}';
        EXECUTE 'DROP TRIGGER IF EXISTS {projection} ON {LEGACY_PARTITION}';
        EXECUTE 'DROP TRIGGER IF EXISTS {outbox} ON {LEGACY_PARTITION}';
        EXECUTE format(
            'ALTER TABLE harvest_events ATTACH PARTITION {LEGACY_PARTITION} '
            || 'FOR VALUES FROM (MINVALUE) TO (%L)', cutover);
    ELSE
        EXECUTE 'DROP TABLE {LEGACY_PARTITION}';
    END IF;

    -- Pre-create the lookahead window so the engine starts covered. Retention
    -- maintenance extends it every tick from here; no operator cron is needed.
    FOR step IN 0..lookahead LOOP
        lo := harvest_event_cohort(now() + (step * width_secs) * interval '1 second');
        hi := lo + (width_secs * interval '1 second');
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS %I PARTITION OF harvest_events '
            || 'FOR VALUES FROM (%L) TO (%L)',
            '{PARTITION_PREFIX}' || to_char(lo AT TIME ZONE 'UTC', 'YYYYMMDDHH24MISS'),
            lo, hi);
    END LOOP;
END
$harvest_enable_958$;
"#
    )
}

/// SQL defining [`BOUNDED_RENAME_FN`], a transient helper that computes a
/// collision-safe temporary name.
///
/// Both rename loops call it, in [`enable_sql`] and [`migration_plan_steps`].
///
/// # The bug this closes
///
/// Postgres silently truncates an identifier over 63 bytes. The rename loops
/// append a fixed suffix (`__pre958`, `__old`) to reclaim an original name
/// for the replacement relation. But appending a suffix to a name
/// **already** at the 63-byte limit renames it to itself. The
/// schema-scoped name is never freed. Replaying the captured
/// `pg_get_indexdef` / `ADD CONSTRAINT` for the real name onto the
/// replacement then fails with `duplicate_relation` / `duplicate_object`.
/// The conversion is transactional, so this fails safely and loudly. But
/// not at a line that names the cause.
///
/// # The fix
///
/// Truncate the base *before* appending the suffix, so the result always
/// fits. A truncated base can (rarely) collide with another renamed sibling
/// that shares the same 63-byte prefix. So the result is verified against
/// the catalog, and a numeric counter disambiguates it if needed. The rule is
/// "generate, then verify the result is actually free", not "generate and
/// hope".
///
/// Scoped correctly per kind. An index, or any other relation, name has to
/// be unique across the whole schema (`pg_class`). A constraint name only
/// has to be unique among the constraints of `p_relid`
/// (`pg_constraint.conrelid`). A constraint's rename can also rename a
/// backing index, though, so the `'constraint'` case checks `pg_class`
/// too. That is why the function takes a `p_relid`, used only for the
/// `'constraint'` case.
///
/// Created immediately before the rename loops that use it and dropped right
/// after — schema debris a re-run should not leave behind.
#[must_use]
pub(super) fn bounded_rename_fn_sql() -> String {
    format!(
        "CREATE FUNCTION {BOUNDED_RENAME_FN}(p_kind text, p_relid oid, p_base text, p_suffix text)
RETURNS text LANGUAGE plpgsql AS $harvest_bounded_rename_958_fn$
DECLARE
    budget    int;
    keep      int;
    candidate text;
    disambig  int := 0;
    taken     boolean;
BEGIN
    LOOP
        IF disambig = 0 THEN
            budget := 63 - octet_length(p_suffix);
        ELSE
            budget := greatest(63 - octet_length('_' || disambig || p_suffix), 1);
        END IF;
        -- `left()` counts characters, but Postgres's 63 limit is BYTES.
        -- Shrinking one character at a time, checking `octet_length` each
        -- time, never splits a multibyte character mid-codepoint --
        -- `left()` itself only ever cuts on a character boundary.
        keep := length(p_base);
        WHILE keep > 0 AND octet_length(left(p_base, keep)) > budget LOOP
            keep := keep - 1;
        END LOOP;
        IF disambig = 0 THEN
            candidate := left(p_base, keep) || p_suffix;
        ELSE
            candidate := left(p_base, keep) || '_' || disambig || p_suffix;
        END IF;
        IF p_kind = 'constraint' THEN
            -- Review finding: a primary-key or unique constraint's rename
            -- also renames its backing index, per `pg_class`, not just
            -- its `pg_constraint` row. A candidate free among this
            -- table's constraints can still collide with an unrelated
            -- relation's name, and `RENAME CONSTRAINT` then aborts on
            -- that second, implicit rename. Checking both catalogs for
            -- every constraint, indexed or not, costs nothing extra in
            -- the common case. It only adds an occasional disambiguation
            -- round for a plain constraint that shares a name with some
            -- unrelated relation.
            SELECT EXISTS (
                SELECT 1 FROM pg_constraint WHERE conrelid = p_relid AND conname = candidate
            ) OR EXISTS (
                SELECT 1 FROM pg_class c
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = current_schema() AND c.relname = candidate
            ) INTO taken;
        ELSE
            SELECT EXISTS (
                SELECT 1 FROM pg_class c
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = current_schema() AND c.relname = candidate
            ) INTO taken;
        END IF;
        EXIT WHEN NOT taken;
        disambig := disambig + 1;
        IF disambig > 1000 THEN
            RAISE EXCEPTION 'harvest #1270: could not find a free % name for % after 1000 \
attempts', p_kind, p_base;
        END IF;
    END LOOP;
    RETURN candidate;
END;
$harvest_bounded_rename_958_fn$;"
    )
}

/// SQL that replays `source`'s owner and grants onto `target`.
///
/// Every conversion path replaces `harvest_events` with a freshly created
/// table. `CREATE TABLE ... LIKE` copies columns, defaults, comments and
/// storage, but **not** ACLs, and not the owner.
///
/// That is invisible when migrations and the runtime share one role. When
/// they do not, it is a total history outage. The plugin's preflight requires
/// `SELECT` + `INSERT` on `harvest_events` for the runtime role
/// (`HARVEST_WRITE_PRIVILEGE_REQUIREMENTS`). After an uncorrected conversion,
/// those grants sit on the renamed legacy table, and the new parent is
/// unreachable. Reads and appends fail from the instant the conversion
/// commits until someone re-issues the `GRANT`s by hand.
///
/// `ALTER TABLE ... OWNER TO` is always permitted here. Reaching this point
/// required renaming the source table, which requires owning it. That means
/// membership in its owning role.
///
/// Column-level ACLs (`pg_attribute.attacl`) are not replayed. Nothing in this
/// engine grants at column granularity, and a table-level `GRANT` is what the
/// preflight probes.
///
/// [`copy_acl_body`] is the same thing as bare plpgsql statements, for the
/// conversion paths that already run inside a `DO` block. It needs
/// [`COPY_ACL_DECLARE`] in that block's `DECLARE` section.
#[must_use]
pub(super) fn copy_acl_sql(source: &str, target: &str) -> String {
    format!(
        "DO $harvest_acl_958$
DECLARE
{COPY_ACL_DECLARE}
BEGIN
{}
END
$harvest_acl_958$;",
        copy_acl_body(source, target)
    )
}

/// Variables [`copy_acl_body`] needs declared. Prefixed so they cannot collide
/// with the declarations of a block that inlines it.
#[cfg_attr(not(feature = "db"), allow(dead_code))]
const COPY_ACL_DECLARE: &str = "    harvest_acl_row   record;\n    harvest_acl_owner text;";

/// The owner-and-grant replay, as plpgsql statements.
#[must_use]
fn copy_acl_body(source: &str, target: &str) -> String {
    format!(
        "    SELECT pg_get_userbyid(relowner) INTO harvest_acl_owner
      FROM pg_class WHERE oid = '{source}'::regclass;
    EXECUTE format('ALTER TABLE {target} OWNER TO %I', harvest_acl_owner);
    -- Clear what the replacement was BORN with before replaying the source's
    -- grants. `CREATE TABLE` applies the creating role's default privileges
    -- (ALTER DEFAULT PRIVILEGES), which have no relationship to what the
    -- original table actually carried: a default grant added after the original
    -- was created, or a role deliberately REVOKEd from it, would silently
    -- reappear on the replacement. Replaying grants only ADDS, so without this
    -- the conversion — and the revert — can widen who can read event data.
    --
    -- The owner is left alone: revoking from them would strip the privileges
    -- the replay may not restore (a source with a default NULL ACL grants
    -- nothing explicitly), and ownership is being set to the source's owner
    -- immediately above.
    FOR harvest_acl_row IN
        SELECT CASE WHEN e.grantee = 0 THEN 'PUBLIC'
                    ELSE quote_ident(pg_get_userbyid(e.grantee)) END AS grantee
          FROM pg_class c, aclexplode(c.relacl) e
         WHERE c.oid = '{target}'::regclass
           AND e.grantee <> c.relowner
         GROUP BY 1
    LOOP
        EXECUTE format('REVOKE ALL ON TABLE {target} FROM %s', harvest_acl_row.grantee);
    END LOOP;
    FOR harvest_acl_row IN
        SELECT CASE WHEN e.grantee = 0 THEN 'PUBLIC'
                    ELSE quote_ident(pg_get_userbyid(e.grantee)) END AS grantee,
               e.privilege_type AS priv,
               e.is_grantable AS grantable
          FROM pg_class c, aclexplode(c.relacl) e
         WHERE c.oid = '{source}'::regclass
    LOOP
        EXECUTE format('GRANT %s ON TABLE {target} TO %s%s',
                       harvest_acl_row.priv, harvest_acl_row.grantee,
                       CASE WHEN harvest_acl_row.grantable THEN ' WITH GRANT OPTION' ELSE '' END);
    END LOOP;"
    )
}
