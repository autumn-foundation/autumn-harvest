//! Payload-codec key rotation on a runtime, as the Postgres timeout scanner
//! runs it.
//!
//! [`SqliteRuntime::sweep_codec_reencryption_once`] runs one bounded batch
//! of the sweep under the codecs of the runtime. The plugin driver calls it
//! on its tick, with `WorkerConfig::codec_rotation_batch_size`, as the
//! Postgres timeout scanner does. See
//! [`codec_rotation`](crate::codec_rotation) for the rules.

use autumn_harvest::codec_key_state::adopt_active_key;
use autumn_harvest::codec_rotation::{ShardRotationProgress, active_key_would_decrypt};
use autumn_harvest::payload_codec::PayloadCodecs;

use crate::SqliteReader;
use crate::codec_rotation as stored;
use crate::error::SqliteResult;

use super::SqliteRuntime;

impl SqliteRuntime {
    /// Run one bounded batch of the re-encryption sweep, as the Postgres
    /// `sweep_codec_reencryption_once` does. Returns the rows and cells that
    /// the batch rewrote.
    ///
    /// The sweep moves each envelope under another key onto the active key
    /// of the codecs. Only the ciphertext changes, so each history decodes
    /// and replays as before. It is resumable, idempotent and bounded:
    /// `batch_limit` rows at most per call, and `0` or less turns it off.
    ///
    /// With no keyed codec, or with the identity codec as the active key,
    /// the call sends no statement.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when a
    /// read or a write fails. A row that does not decode is not an error.
    /// It stays as it is, and the pass does not complete over it.
    pub fn sweep_codec_reencryption_once(&mut self, batch_limit: i64) -> SqliteResult<usize> {
        let codecs = self.payload_codecs.clone();
        if batch_limit <= 0 || !codecs.has_keyed_codecs() || active_key_would_decrypt(&codecs) {
            return Ok(0);
        }
        let now = (self.now_fn)();
        let batch = stored::sweep_once(
            &mut self.conn,
            &codecs,
            batch_limit,
            &mut self.codec_column_cursor,
            now,
        )?;
        // The decoded events stay the same, but the cache also holds the
        // stored bytes of each row.
        for exec in &batch.execs {
            if let Ok(exec) = exec.parse() {
                self.history_cache.forget(exec);
            }
        }
        if batch.rewritten > 0 {
            self.metrics.record_codec_reencrypted(
                &stored::SHARD.to_string(),
                u64::try_from(batch.rewritten).unwrap_or(u64::MAX),
            );
        }
        Ok(batch.rewritten)
    }

    /// Set the rows of one batch of [`sweep_codec_reencryption`](Self::sweep_codec_reencryption),
    /// as `WorkerConfig::codec_rotation_batch_size` sets it on Postgres.
    /// `0` or less turns the sweep off.
    pub const fn set_codec_rotation_batch_size(&mut self, rows: i64) {
        self.codec_rotation_batch_size = rows;
    }

    /// Run one batch of the sweep with the batch size of the runtime. The
    /// plugin driver calls it once per tick, as the Postgres timeout scanner
    /// does.
    ///
    /// # Errors
    ///
    /// As [`sweep_codec_reencryption_once`](Self::sweep_codec_reencryption_once).
    pub fn sweep_codec_reencryption(&mut self) -> SqliteResult<usize> {
        self.sweep_codec_reencryption_once(self.codec_rotation_batch_size)
    }

    /// Make the active key of the file the active key of the codecs, as the
    /// Postgres `refresh_active_codec_key` does. Returns `true` when the
    /// call changed the active key.
    ///
    /// The plugin driver calls it on each tick, before the sweep, as the
    /// Postgres timeout scanner does. So an activation through
    /// [`CodecKeyFiles`](crate::codec_keys::CodecKeyFiles) reaches each
    /// process that drives the file. A key that the codecs do not hold
    /// stays out, and the call logs a warning.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
    /// read fails.
    pub fn refresh_active_codec_key(&mut self) -> SqliteResult<bool> {
        let durable = crate::codec_keys::active_key(&self.conn)?;
        Ok(adopt_active_key(&self.payload_codecs, durable.as_deref()))
    }

    /// The rotation progress of the file against the active key of the
    /// codecs, as the Postgres `load_shard_rotation_progress` reads it.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when a
    /// read fails.
    pub fn codec_rotation_progress(&self) -> SqliteResult<ShardRotationProgress> {
        self.codec_rotation_progress_against(&self.payload_codecs.active_key_id())
    }

    /// The rotation progress of the file against `active_key_id`, as the
    /// Postgres `load_shard_rotation_progress_against` reads it.
    ///
    /// A report that pins its key before a read cannot show a finished
    /// rotation beside a new key. It only reads.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when a
    /// read fails.
    pub fn codec_rotation_progress_against(
        &self,
        active_key_id: &str,
    ) -> SqliteResult<ShardRotationProgress> {
        stored::progress(&self.conn, &self.payload_codecs, active_key_id)
    }
}

impl SqliteReader {
    /// The rotation progress of the file against `active_key_id`, as
    /// [`SqliteRuntime::codec_rotation_progress_against`] reads it.
    ///
    /// `codecs` decides whether a census runs: with no keyed codec, the
    /// answer is empty. A file with no cursor table reports no cursor.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when a
    /// read fails.
    pub fn codec_rotation_progress_against(
        &self,
        codecs: &PayloadCodecs,
        active_key_id: &str,
    ) -> SqliteResult<ShardRotationProgress> {
        stored::progress(&self.conn, codecs, active_key_id)
    }
}
