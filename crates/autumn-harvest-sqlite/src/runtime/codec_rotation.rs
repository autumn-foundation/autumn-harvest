//! Payload-codec key rotation on a runtime.

use autumn_harvest::codec_rotation::ShardRotationProgress;
use autumn_harvest::payload_codec::PayloadCodecs;

use crate::SqliteReader;
use crate::error::{SqliteError, SqliteResult};

use super::SqliteRuntime;

impl SqliteRuntime {
    /// Run one bounded batch of the re-encryption sweep.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Unsupported`] for now.
    pub fn sweep_codec_reencryption_once(&mut self, _batch_limit: i64) -> SqliteResult<usize> {
        Err(SqliteError::Unsupported("codec key rotation".to_owned()))
    }

    /// The rotation progress of the file against the active key.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Unsupported`] for now.
    pub fn codec_rotation_progress(&self) -> SqliteResult<ShardRotationProgress> {
        self.codec_rotation_progress_against(&self.payload_codecs.active_key_id())
    }

    /// The rotation progress of the file against `active_key_id`.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Unsupported`] for now.
    pub fn codec_rotation_progress_against(
        &self,
        _active_key_id: &str,
    ) -> SqliteResult<ShardRotationProgress> {
        Err(SqliteError::Unsupported("codec key rotation".to_owned()))
    }
}

impl SqliteReader {
    /// The rotation progress of the file against `active_key_id`.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Unsupported`] for now.
    pub fn codec_rotation_progress_against(
        &self,
        _codecs: &PayloadCodecs,
        _active_key_id: &str,
    ) -> SqliteResult<ShardRotationProgress> {
        Err(SqliteError::Unsupported("codec key rotation".to_owned()))
    }
}
