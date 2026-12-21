//! The completion triggers of this file and their fires rows.

/// The fires row of one `(source run, trigger)` pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerFire {
    /// `None` for a fire. Another value names a resolved skip.
    pub outcome: Option<String>,
    /// The shard of the target at fire time.
    pub target_shard: Option<i32>,
    /// The target type at fire time.
    pub target_workflow_name: Option<String>,
    /// The time of the fire in epoch microseconds.
    pub fired_at_us: i64,
}
