//! The layout row of a SQLite deployment on the control database.
//!
//! A deployment keeps its runs in one of three layouts. The single layout
//! has one Harvest file. The tenant layout has one file for each fleet
//! tenant. The slot layout has one file for each slot of the `harvest`
//! fleet. The
//! row `harvest_fleet_layout` records the mode and the shard count of the
//! first boot that spread the runs. A later boot reads it before it opens a
//! file.
//!
//! ```text
//! no row ─────────── single ──► no write
//!          └──────── tenant, slot(n) ──► write the row
//! row: tenant ────── tenant ──► no write; any other mode is refused
//! row: slot(n) ───── slot(m), m > n ──► record m
//!                    slot(n) ──► no write
//!                    slot(m), m < n ──► refused
//!                    any other mode ──► refused
//! ```
//!
//! A narrowing would strand the files of the dropped slots. Another mode
//! would strand every file of the old mode. So both refusals stop the boot
//! before it serves a request. A doubling keeps every old slot, so it is
//! recorded.

use autumn_web::db::RuntimeConnection;
use diesel::sql_types::{BigInt, Text};
use diesel_async::pooled_connection::deadpool::Pool;

/// DDL of the layout table on the control database. It holds one row.
pub const SCHEMA_SQL: &str = "\
CREATE TABLE IF NOT EXISTS harvest_fleet_layout (
    id          INTEGER PRIMARY KEY CHECK (id = 1),
    mode        TEXT NOT NULL,
    shard_count INTEGER NOT NULL DEFAULT 0
)";

/// The stored row.
const READ_SQL: &str = "SELECT mode, shard_count FROM harvest_fleet_layout WHERE id = 1";

/// Store the layout of this boot.
const UPSERT_SQL: &str = "INSERT INTO harvest_fleet_layout (id, mode, shard_count) \
     VALUES (1, ?, ?) ON CONFLICT (id) DO UPDATE \
     SET mode = excluded.mode, shard_count = excluded.shard_count";

/// How a deployment spreads its runs over Harvest files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Layout {
    /// One Harvest file.
    Single,
    /// One Harvest file for each tenant of the app fleet.
    Tenant,
    /// One Harvest file for each slot of `shard_count` slots.
    Slot(u32),
}

impl Layout {
    /// The value of the `mode` column.
    const fn mode(self) -> &'static str {
        match self {
            Self::Single => "single",
            Self::Tenant => "tenant",
            Self::Slot(_) => "slot",
        }
    }

    /// The value of the `shard_count` column.
    const fn shard_count(self) -> u32 {
        match self {
            Self::Slot(count) => count,
            Self::Single | Self::Tenant => 0,
        }
    }
}

/// The stored row: its mode and its shard count.
#[derive(diesel::QueryableByName)]
struct Stored {
    #[diesel(sql_type = Text)]
    mode: String,
    #[diesel(sql_type = BigInt)]
    shard_count: i64,
}

/// Whether this boot may run with `wanted`, given the stored row.
///
/// Returns the layout to store, or `None` when the row stays as it is.
///
/// # Errors
///
/// Returns a message for a mode change and for a narrowed shard count.
pub fn decide(stored: Option<(&str, i64)>, wanted: Layout) -> Result<Option<Layout>, String> {
    let Some((mode, shard_count)) = stored else {
        return Ok((wanted != Layout::Single).then_some(wanted));
    };
    if mode != wanted.mode() {
        return Err(format!(
            "harvest_fleet_layout records mode {mode:?}, but this boot runs mode {:?}. The \
             runs of a deployment stay in the files of its first mode, so a boot in another \
             mode would strand them",
            wanted.mode()
        ));
    }
    let wanted_count = i64::from(wanted.shard_count());
    if wanted_count < shard_count {
        return Err(format!(
            "harvest_fleet_layout records shard_count {shard_count}, but this boot sets \
             shard_count {wanted_count}. A narrowing strands the files of the dropped slots, so \
             keep shard_count at {shard_count} or above"
        ));
    }
    Ok((wanted_count > shard_count).then_some(wanted))
}

/// Check the layout of this boot against the stored row, and store it.
///
/// The read, the check and the write run in one immediate transaction. So
/// two boots that start at once cannot both pass on an old row.
///
/// # Errors
///
/// Returns the refusal of [`decide`], or a database error, as text.
pub async fn check_layout(pool: &Pool<RuntimeConnection>, wanted: Layout) -> Result<(), String> {
    let mut conn = pool
        .get()
        .await
        .map_err(|error| format!("layout check: no connection: {error}"))?;
    conn.spawn_blocking(move |conn| {
        conn.immediate_transaction(|conn| {
            diesel::RunQueryDsl::execute(diesel::sql_query(SCHEMA_SQL), conn)?;
            let stored: Option<Stored> =
                diesel::RunQueryDsl::load::<Stored>(diesel::sql_query(READ_SQL), conn)?
                    .into_iter()
                    .next();
            let decided = decide(
                stored
                    .as_ref()
                    .map(|row| (row.mode.as_str(), row.shard_count)),
                wanted,
            );
            match decided {
                Ok(Some(layout)) => {
                    diesel::RunQueryDsl::execute(
                        diesel::sql_query(UPSERT_SQL)
                            .bind::<Text, _>(layout.mode())
                            .bind::<BigInt, _>(i64::from(layout.shard_count())),
                        conn,
                    )?;
                    Ok(Ok(()))
                }
                Ok(None) => Ok(Ok(())),
                Err(refusal) => Ok(Err(refusal)),
            }
        })
    })
    .await
    .map_err(|error: diesel::result::Error| format!("layout check: {error}"))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_first_spread_boot_records_its_layout() {
        assert_eq!(decide(None, Layout::Single), Ok(None));
        assert_eq!(decide(None, Layout::Tenant), Ok(Some(Layout::Tenant)));
        assert_eq!(decide(None, Layout::Slot(4)), Ok(Some(Layout::Slot(4))));
    }

    #[test]
    fn a_doubling_is_recorded_and_a_narrowing_is_refused() {
        assert_eq!(decide(Some(("slot", 4)), Layout::Slot(4)), Ok(None));
        assert_eq!(
            decide(Some(("slot", 4)), Layout::Slot(8)),
            Ok(Some(Layout::Slot(8)))
        );
        let narrowed = decide(Some(("slot", 8)), Layout::Slot(4)).unwrap_err();
        assert!(narrowed.contains("shard_count"), "{narrowed}");
    }

    #[test]
    fn a_mode_change_is_refused() {
        for (stored, wanted) in [
            ("slot", Layout::Tenant),
            ("slot", Layout::Single),
            ("tenant", Layout::Slot(4)),
            ("tenant", Layout::Single),
        ] {
            let refused = decide(Some((stored, 0)), wanted).unwrap_err();
            assert!(refused.contains("mode"), "{refused}");
        }
        assert_eq!(decide(Some(("tenant", 0)), Layout::Tenant), Ok(None));
    }
}
