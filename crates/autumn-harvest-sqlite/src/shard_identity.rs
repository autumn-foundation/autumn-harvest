//! The slot identity of a Harvest file.
//!
//! A fleet opens one Harvest file for each slot. The file stores its slot
//! and its key name in a one-row table, `harvest_shard_identity`. A fleet
//! claims the file before it drives it, with
//! [`SqliteRuntime::claim_shard`](crate::SqliteRuntime::claim_shard). A claim
//! as another slot or key name is refused. So an operator who copies a slot
//! file to the path of another slot cannot serve the runs of one slot as
//! those of another.
//!
//! Each id that a claimed file mints encodes its slot, as a Postgres shard
//! encodes its shard. A start, an admission, a retry, a continue-as-new, a
//! fork, a reset, a rerun, a schedule fire and a `ParentShard` child each
//! mint one. An unclaimed file mints `UNENCODED` ids, as before.

use autumn_harvest::ExecutionId;
use autumn_harvest::shard::{ShardPlacement, ShardPlacementError, ShardRouter};
use autumn_harvest::shard_rules::{StartPlacementInput, plan_start_shard};
use autumn_harvest::types::ShardId;
use rusqlite::{Connection, OptionalExtension as _, params};

use crate::error::{SqliteError, SqliteResult};

/// The slot and the key name that a Harvest file belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardIdentity {
    /// The fleet slot of the file. Each id that the file mints encodes it.
    pub slot: ShardId,
    /// The fleet key name of the file.
    pub key_name: String,
}

/// The identity of the file behind `conn`, or `None` for an unclaimed file.
pub(crate) fn read(conn: &Connection) -> SqliteResult<Option<ShardIdentity>> {
    let row: Option<(i32, String)> = conn
        .prepare_cached("SELECT slot, key_name FROM harvest_shard_identity WHERE id = 1")?
        .query_row([], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    Ok(row.map(|(slot, key_name)| ShardIdentity {
        slot: ShardId::new(slot),
        key_name,
    }))
}

/// Claim the file behind `conn` for `slot` and `key_name`, and return the
/// stored identity.
///
/// The first claim stores the identity. A later claim of the same identity
/// changes nothing.
///
/// # Errors
///
/// - [`SqliteError::InvalidShardSlot`] for a slot that no id can encode.
/// - [`SqliteError::ShardMismatch`] when the file holds another identity.
pub(crate) fn claim(
    conn: &Connection,
    slot: ShardId,
    key_name: &str,
) -> SqliteResult<ShardIdentity> {
    let raw = slot.as_i32();
    // An id holds 16 bits of slot, and the top value is the UNENCODED mark.
    if !(0..i32::from(u16::MAX)).contains(&raw) {
        return Err(SqliteError::InvalidShardSlot { slot: raw });
    }
    conn.prepare_cached(
        "INSERT INTO harvest_shard_identity (id, slot, key_name) VALUES (1, ?1, ?2) \
         ON CONFLICT (id) DO NOTHING",
    )?
    .execute(params![raw, key_name])?;
    let stored = read(conn)?
        .ok_or_else(|| SqliteError::Corrupt("the shard identity row is missing".to_string()))?;
    if stored.slot != slot || stored.key_name != key_name {
        return Err(SqliteError::ShardMismatch {
            stored_slot: stored.slot.as_i32(),
            stored_key: stored.key_name,
            claimed_slot: raw,
            claimed_key: key_name.to_string(),
        });
    }
    Ok(stored)
}

/// How a runtime mints the ids of a new run.
///
/// It holds the slot of the file and the router of the runtime. Both are
/// optional, so an unclaimed file mints as before.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct IdMint<'a> {
    /// The slot of the file. `None` mints `UNENCODED` ids.
    pub(crate) slot: Option<ShardId>,
    /// The router that plans a workflow id. `None` plans none.
    pub(crate) router: Option<&'a ShardRouter>,
}

impl<'a> IdMint<'a> {
    /// The mint of a file with `identity` and a runtime with `router`.
    pub(crate) fn new(identity: Option<&ShardIdentity>, router: Option<&'a ShardRouter>) -> Self {
        Self {
            slot: identity.map(|identity| identity.slot),
            router,
        }
    }

    /// A fresh execution id on the slot of the file.
    pub(crate) fn exec_id(self) -> ExecutionId {
        self.slot
            .map_or_else(ExecutionId::new, ExecutionId::new_for_shard)
    }

    /// The slot of the schedule key of a fire. See
    /// [`schedule_key`](crate::schedule::schedule_key).
    ///
    /// It is `None` on the default slot of the router and on a file with no
    /// slot or no router. A tenant file has no router, so its key is the
    /// workflow name.
    pub(crate) fn schedule_slot(self) -> Option<ShardId> {
        let router = self.router?;
        self.slot.filter(|slot| *slot != router.default_shard())
    }

    /// The shard that a drive reports to the workflow context.
    ///
    /// A `ParentShard` child mints its id on it. An unclaimed file reports
    /// `UNENCODED`, so its children keep `UNENCODED` ids too.
    pub(crate) fn context_shard(self) -> i64 {
        i64::from(self.context_shard_id().as_i32())
    }

    /// [`Self::context_shard`] as a [`ShardId`], for a context that a
    /// replay builds without a drive.
    pub(crate) fn context_shard_id(self) -> ShardId {
        self.slot.unwrap_or(ShardId::UNENCODED)
    }

    /// The workflow id of a start of `workflow_name` with no business id,
    /// planned onto the slot of the file.
    ///
    /// It is `Some` only for a claimed file with a router. The plan mints a
    /// random id until it hashes to the slot, as a Postgres start mints its
    /// id onto its target shard. A later start that names the id then routes
    /// to this file. A slot that the router does not know gives `None`.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::MintExhausted`] when no minted id hashes to the
    /// slot. The start must fail then. An id of another slot routes a later
    /// start to another file, so that start would miss this run.
    pub(crate) fn planned_workflow_id(self, workflow_name: &str) -> SqliteResult<Option<String>> {
        let (Some(slot), Some(router)) = (self.slot, self.router) else {
            return Ok(None);
        };
        let placement = ShardPlacement::Shard(slot);
        let input = StartPlacementInput {
            workflow_name,
            workflow_id: None,
            idempotency_key: None,
            placement: &placement,
        };
        match plan_start_shard(router, &input) {
            Ok(plan) => Ok(Some(plan.workflow_id)),
            Err(ShardPlacementError::MintExhausted { attempts, .. }) => {
                Err(SqliteError::MintExhausted {
                    slot: slot.as_i32(),
                    attempts,
                })
            }
            Err(_) => Ok(None),
        }
    }

    /// The workflow id of a run `exec` of `workflow_name` that a start with
    /// no business id creates.
    ///
    /// An unclaimed file keeps the exec id, so the id is unique per run. A
    /// claimed file takes the planned id. With no router, it takes a random
    /// id, not one that names the slot.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::MintExhausted`] as
    /// [`Self::planned_workflow_id`] does.
    pub(crate) fn workflow_id(
        self,
        workflow_name: &str,
        exec: ExecutionId,
    ) -> SqliteResult<String> {
        if self.slot.is_none() {
            return Ok(exec.to_string());
        }
        Ok(self
            .planned_workflow_id(workflow_name)?
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()))
    }
}
