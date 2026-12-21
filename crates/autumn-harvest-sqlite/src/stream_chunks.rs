//! The durable workflow output stream on `SQLite`.

use autumn_harvest::ExecutionId;
use autumn_harvest::progress::DurableStreamChunk;
use jiff::Timestamp;
use rusqlite::Connection;
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};

/// One stored durable stream chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamChunkRow {
    /// The call ordinal of the chunk, and the resume cursor.
    pub stream_offset: i64,
    /// The chunk.
    pub chunk: Value,
    /// When the chunk was stored.
    pub created_at: Timestamp,
}

/// Store the durable stream chunks of one cycle.
///
/// # Errors
///
/// Returns an error until the store exists.
pub fn append(
    _conn: &Connection,
    _exec: ExecutionId,
    _chunks: &[DurableStreamChunk],
    _max_chunks: u32,
) -> SqliteResult<usize> {
    Err(SqliteError::Unsupported("durable stream".to_string()))
}

/// Load up to `limit` chunks above `after`, in offset order.
///
/// # Errors
///
/// None yet: the store keeps no chunk.
#[allow(clippy::missing_const_for_fn)] // the store reads the file
pub fn load_after(
    _conn: &Connection,
    _exec: ExecutionId,
    _after: Option<i64>,
    _limit: i64,
) -> SqliteResult<Vec<StreamChunkRow>> {
    Ok(Vec::new())
}
