#![cfg(feature = "db")]
//! Catalog gate for redundant prefix indexes (issue #2795).
//!
//! Take a b-tree on `(a)` and a b-tree on `(a, b)`. Neither has a predicate,
//! and both have the same operator class on `a`. Then `(a, b)` serves every
//! query that `(a)` can serve.
//! The leading-prefix range of `(a, b)` holds the same tuples. So the shorter
//! index adds only write cost: one more entry, and its WAL, on each insert and
//! each non-HOT update.
//!
//! The Ledger audit of issue #2795 measured that cost. The key index of
//! `harvest_payload_refs` cost 40.5% of the WAL of a payload ref insert. The
//! execution index of `harvest_completion_deliveries` cost 23% of each
//! delivery insert and outcome update. Migration
//! `20261202192955_harvest_drop_redundant_prefix_indexes` drops these two and
//! the two unmeasured ones that the audit found.
//!
//! This gate reads the catalog of a fully migrated database. It fails on any
//! non-unique index that another index on the same table covers. So a new
//! migration cannot add one back.
//!
//! The gate does not flag these shapes, because each can serve a query that
//! the longer index cannot serve as well:
//!
//! - a unique index, which backs a constraint;
//! - a partial index, which holds fewer rows;
//! - an expression index;
//! - an index with `INCLUDE` columns, which can answer an index-only scan;
//! - an index whose prefix has another operator class, collation or sort
//!   order.

use diesel::QueryableByName;
use diesel::sql_types::Text;
use diesel_async::RunQueryDsl;

use crate::claim_bench_support::db as claim_bench_db;

/// Each pair of a redundant index and an index that covers it.
///
/// `int2vector` and `oidvector` cast to arrays with a lower bound of 0. So
/// the slice `[0:n-1]` is the first `n` key columns.
const REDUNDANT_PREFIX_SQL: &str = "\
SELECT r.indrelid::regclass::text AS table_name, \
       r.indexrelid::regclass::text AS redundant, \
       c.indexrelid::regclass::text AS covered_by \
FROM pg_index r \
JOIN pg_index c ON c.indrelid = r.indrelid AND c.indexrelid <> r.indexrelid \
JOIN pg_class rc ON rc.oid = r.indexrelid \
JOIN pg_class cc ON cc.oid = c.indexrelid \
JOIN pg_namespace n ON n.oid = rc.relnamespace \
WHERE n.nspname = current_schema() \
  AND NOT r.indisunique \
  AND r.indpred IS NULL AND c.indpred IS NULL \
  AND r.indexprs IS NULL AND c.indexprs IS NULL \
  AND r.indnatts = r.indnkeyatts \
  AND rc.relam = cc.relam \
  AND r.indnkeyatts <= c.indnkeyatts \
  AND (r.indkey::int2[])[0:r.indnkeyatts - 1] = (c.indkey::int2[])[0:r.indnkeyatts - 1] \
  AND (r.indclass::oid[])[0:r.indnkeyatts - 1] = (c.indclass::oid[])[0:r.indnkeyatts - 1] \
  AND (r.indcollation::oid[])[0:r.indnkeyatts - 1] \
      = (c.indcollation::oid[])[0:r.indnkeyatts - 1] \
  AND (r.indoption::int2[])[0:r.indnkeyatts - 1] = (c.indoption::int2[])[0:r.indnkeyatts - 1] \
ORDER BY 1, 2, 3";

#[derive(QueryableByName, Debug)]
struct RedundantPair {
    #[diesel(sql_type = Text)]
    table_name: String,
    #[diesel(sql_type = Text)]
    redundant: String,
    #[diesel(sql_type = Text)]
    covered_by: String,
}

/// Provision an isolated, fully migrated database.
///
/// A catalog gate that skips itself reports success over the defect it exists
/// to catch. So a database that cannot be provisioned fails the gate.
async fn catalog_gate_db() -> claim_bench_db::BenchDb {
    claim_bench_db::setup_bench_db().await.unwrap_or_else(|r| {
        panic!(
            "the redundant index gate needs an isolated database, from \
             HARVEST_TEST_DATABASE_URL (an admin connection string) or a reachable \
             Docker daemon: {}",
            r.0
        )
    })
}

/// No migrated index is a covered prefix of another index on its table.
#[tokio::test(flavor = "multi_thread")]
async fn no_index_is_a_redundant_prefix_of_another() {
    let bench = catalog_gate_db().await;
    let mut conn = claim_bench_db::connect(&bench.url).await;
    let pairs: Vec<RedundantPair> = diesel::sql_query(REDUNDANT_PREFIX_SQL)
        .load(&mut conn)
        .await
        .expect("read the index catalog");
    let report: Vec<String> = pairs
        .iter()
        .map(|p| {
            format!(
                "{}: {} is a prefix of {}",
                p.table_name, p.redundant, p.covered_by
            )
        })
        .collect();
    assert!(
        report.is_empty(),
        "each index below only adds write cost, because the index after it \
         serves every query it can serve. Drop it in a migration (issue #2795):\n{}",
        report.join("\n")
    );
}

/// The gate query finds a covered prefix, and leaves the exempt shapes alone.
///
/// Without this check, a typo in the catalog query could make the gate pass
/// on every schema.
#[tokio::test(flavor = "multi_thread")]
async fn the_gate_query_finds_a_planted_prefix_and_spares_exempt_shapes() {
    use diesel_async::SimpleAsyncConnection;

    let bench = catalog_gate_db().await;
    let mut conn = claim_bench_db::connect(&bench.url).await;
    conn.batch_execute(
        "CREATE TABLE redundant_gate_probe (a text, b text, c int); \
         CREATE INDEX redundant_gate_probe_ab ON redundant_gate_probe (a, b); \
         CREATE INDEX redundant_gate_probe_a ON redundant_gate_probe (a); \
         CREATE UNIQUE INDEX redundant_gate_probe_a_unique ON redundant_gate_probe (a, c); \
         CREATE INDEX redundant_gate_probe_a_partial ON redundant_gate_probe (a) \
             WHERE c IS NOT NULL; \
         CREATE INDEX redundant_gate_probe_a_include ON redundant_gate_probe (a) INCLUDE (c); \
         CREATE INDEX redundant_gate_probe_a_desc ON redundant_gate_probe (a DESC); \
         CREATE INDEX redundant_gate_probe_a_pattern \
             ON redundant_gate_probe (a text_pattern_ops); \
         CREATE INDEX redundant_gate_probe_lower ON redundant_gate_probe (lower(a));",
    )
    .await
    .expect("create the probe table");
    let pairs: Vec<RedundantPair> = diesel::sql_query(REDUNDANT_PREFIX_SQL)
        .load(&mut conn)
        .await
        .expect("read the index catalog");
    let mut probe: Vec<(&str, &str)> = pairs
        .iter()
        .filter(|p| p.table_name == "redundant_gate_probe")
        .map(|p| (p.redundant.as_str(), p.covered_by.as_str()))
        .collect();
    probe.sort_unstable();
    assert_eq!(
        probe,
        vec![
            ("redundant_gate_probe_a", "redundant_gate_probe_a_include"),
            ("redundant_gate_probe_a", "redundant_gate_probe_a_unique"),
            ("redundant_gate_probe_a", "redundant_gate_probe_ab"),
        ],
        "the gate must flag only the plain prefix index"
    );
}
