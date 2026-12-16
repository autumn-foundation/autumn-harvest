//! Schema parity between the source and the target shard.

use diesel::sql_types::Text;
use diesel_async::{AsyncPgConnection, RunQueryDsl};

use crate::error::{HarvestError, HarvestResult, database_error};

use crate::shard_rebalance::SCHEMA_PARITY_RELATIONS;

// ── Schema parity ────────────────────────────────────────────────────────

const COLUMN_SIGNATURE_SQL: &str = "\
    SELECT COALESCE(string_agg( \
               table_name || '.' || column_name || ':' || data_type \
                 || ':' || COALESCE(udt_name, '') \
                 || ':' || COALESCE(character_maximum_length::text, '') \
                 || ':' || COALESCE(numeric_precision::text, '') \
                 || ':' || COALESCE(numeric_scale::text, '') \
                 || ':' || is_nullable, ',' \
               ORDER BY table_name, ordinal_position), '') AS signature \
    FROM information_schema.columns \
    WHERE table_schema = current_schema() AND table_name = ANY($1)";

#[derive(diesel::QueryableByName)]
struct SignatureRow {
    #[diesel(sql_type = Text)]
    signature: String,
}

/// Refuse to copy between shards whose schemas disagree.
///
/// The copy is deliberately column-list-free (`to_jsonb` on the source,
/// `jsonb_populate_record` on the target). So a new column on
/// `harvest_workflow_executions` can never silently drop out of a
/// migration. The price is the converse hazard. A target shard that is
/// behind on migrations has a row type without the column.
/// `jsonb_populate_record` then **ignores the unknown key silently**, and
/// the value is lost with no error. This guard turns that into a refusal
/// before anything is written.
///
/// # Errors
///
/// [`HarvestError::Config`] when the two shards' copied relations differ,
/// [`HarvestError::Database`] on query failure.
pub async fn assert_schema_parity(
    source: &mut AsyncPgConnection,
    target: &mut AsyncPgConnection,
) -> HarvestResult<()> {
    let relations: Vec<String> = SCHEMA_PARITY_RELATIONS
        .iter()
        .map(|r| (*r).to_string())
        .collect();

    let signature_of = async |conn: &mut AsyncPgConnection| -> HarvestResult<String> {
        let row: SignatureRow = diesel::sql_query(COLUMN_SIGNATURE_SQL)
            .bind::<diesel::sql_types::Array<Text>, _>(&relations)
            .get_result(conn)
            .await
            .map_err(database_error)?;
        Ok(row.signature)
    };

    let source_signature = signature_of(source).await?;
    let target_signature = signature_of(target).await?;

    if source_signature == target_signature {
        return Ok(());
    }
    Err(HarvestError::Config(
        "source and target shards disagree on the schema of the copied relations; \
         run `harvest migrate run` against both shards so they are at the same \
         migration level before rebalancing (a column present on one and not the \
         other would be silently dropped by the copy)"
            .to_string(),
    ))
}
