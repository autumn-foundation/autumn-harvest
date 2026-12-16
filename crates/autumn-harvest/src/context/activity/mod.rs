//! The activity context and its helpers.

mod cancellation;
mod config;
mod deadline;
mod fan_out_wave;
mod heartbeat;
mod identity;
mod info;
mod transaction;

#[cfg(feature = "db")]
pub(in crate::context) use cancellation::ActivityCancellationCheck;
#[cfg(feature = "db")]
pub use cancellation::TransactionalState;
#[cfg(all(test, feature = "db"))]
pub(in crate::context) use cancellation::should_check_durable_cancellation;
#[cfg(feature = "db")]
pub use deadline::attempt_deadline;
pub(in crate::context) use fan_out_wave::{
    FailureLimit, classify_fan_out_slot, fan_out_item, join_fan_out_wave,
};
pub use heartbeat::{AutoHeartbeatGuard, HeartbeatSink, StampedHeartbeat};
pub use identity::{ActivityExecutionInfo, ActivityIdentity};
