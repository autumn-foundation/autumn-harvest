//! The child links that a purge keeps with the summary of a parent.
//!
//! Retention can purge a parent into a row of `harvest_execution_summaries`.
//! The purge removes the history of the parent, and that history named each
//! child that the parent started. The relay deletes its row of a child on
//! another shard when it delivers the result. So the purge copies each such
//! child id into `harvest_summary_child_links`, in the transaction of the
//! delete. An erasure of the summary reads the links and reaches each child.
//!
//! # Contract
//!
//! - [`keep`] runs after the purge writes the summary, and before it deletes
//!   the run. It copies only the children whose id names another shard. The
//!   local pass of an erasure finds a child on the same shard by its
//!   `parent_id`.
//! - A row holds two ids and no payload. A repeat writes no second row.
//! - The foreign key removes the links of a summary with the summary.
//! - A parent purged before the links existed has none. An erasure of its
//!   summary does not reach a delivered child on another shard. Erase that
//!   child by its own id.

use diesel::QueryableByName;
use diesel::sql_types::{Array, Nullable, Text, Uuid as SqlUuid};
use diesel_async::{AsyncPgConnection, RunQueryDsl};

use crate::erase::CHILD_START_EVENT_TYPES;
use crate::error::{HarvestResult, database_error};
use crate::types::{ExecutionId, ShardId};

/// The child ids that the child start events of a run name.
const STARTED_CHILDREN_QUERY: &str = "\
    SELECT event_data->'data'->>'child_id' AS child_id FROM harvest_events \
     WHERE workflow_exec_id = $1 AND event_type = ANY($2) \
     ORDER BY event_id";

/// One link row for each id of `$2`. A repeat writes no second row.
const INSERT_LINKS_QUERY: &str = "\
    INSERT INTO harvest_summary_child_links (parent_id, child_id) \
    SELECT $1, child FROM unnest($2::uuid[]) AS child \
    ON CONFLICT DO NOTHING";

/// The links of one summary.
const LINKS_OF_PARENT_QUERY: &str = "\
    SELECT child_id FROM harvest_summary_child_links \
     WHERE parent_id = $1 ORDER BY child_id";

#[derive(QueryableByName)]
struct StartedChild {
    #[diesel(sql_type = Nullable<Text>)]
    child_id: Option<String>,
}

#[derive(QueryableByName)]
struct LinkRow {
    #[diesel(sql_type = SqlUuid)]
    child_id: uuid::Uuid,
}

/// Copy each child of `parent` on a shard other than `own` into the links
/// of its summary. Returns the links written.
///
/// The caller writes the summary of `parent` first, in the same
/// transaction, and deletes the run after this call. A start event whose
/// child id does not parse gives no link. The erasure reports that event
/// when it reads a history that still holds it.
///
/// # Errors
///
/// A database error.
pub async fn keep(
    conn: &mut AsyncPgConnection,
    parent: ExecutionId,
    own: ShardId,
) -> HarvestResult<usize> {
    let started: Vec<StartedChild> = diesel::sql_query(STARTED_CHILDREN_QUERY)
        .bind::<SqlUuid, _>(parent.as_uuid())
        .bind::<Array<Text>, _>(CHILD_START_EVENT_TYPES.as_slice())
        .load(conn)
        .await
        .map_err(database_error)?;
    let mut children: Vec<uuid::Uuid> = Vec::new();
    for row in started {
        let Some(child) = row.child_id.and_then(|id| id.parse::<ExecutionId>().ok()) else {
            tracing::warn!(
                parent = %parent,
                "a child start event names no valid child id; the purge keeps no link for it"
            );
            continue;
        };
        if child.shard() != own && !children.contains(&child.as_uuid()) {
            children.push(child.as_uuid());
        }
    }
    if children.is_empty() {
        return Ok(0);
    }
    diesel::sql_query(INSERT_LINKS_QUERY)
        .bind::<SqlUuid, _>(parent.as_uuid())
        .bind::<Array<SqlUuid>, _>(children)
        .execute(conn)
        .await
        .map_err(database_error)
}

/// The children that the summary of `parent` links, in id order.
///
/// # Errors
///
/// A database error.
pub async fn of_parent(
    conn: &mut AsyncPgConnection,
    parent: ExecutionId,
) -> HarvestResult<Vec<ExecutionId>> {
    let rows: Vec<LinkRow> = diesel::sql_query(LINKS_OF_PARENT_QUERY)
        .bind::<SqlUuid, _>(parent.as_uuid())
        .load(conn)
        .await
        .map_err(database_error)?;
    Ok(rows
        .into_iter()
        .map(|row| ExecutionId::from_uuid(row.child_id))
        .collect())
}
