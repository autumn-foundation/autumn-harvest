//! The database surface of the DR fence (feature `db`).

mod checked_pass;
mod fence_assert;
mod fence_group;
mod fenced_conn;
mod generation;
mod heartbeat;
mod lag;
mod markers;
mod pass_backends;
mod pass_guard;
mod pin;
mod sequences;

pub use checked_pass::{begin_fenced_pass_at, begin_fenced_pass_on, freeze_generation_rows_on};
use checked_pass::{connect_guard, lock_checked_pass};
use fence_assert::assert_generation;
pub use fence_assert::{
    assert_decision_fence, assert_fence, assert_generation_fence, start_fence_covers,
};
pub use fence_group::{
    assert_database_fence, assert_fence_group, begin_fenced_group, begin_fenced_groups,
    begin_fenced_tick,
};
use fence_group::{assert_no_unpinned_rows, generation_shard_ids};
pub use fenced_conn::{
    CheckoutElapsed, FencedConn, PassMember, abandon_fenced_pass, fenced_acquire,
    fenced_acquire_with_retries, fenced_checkout, fenced_get_within, fenced_wait, join_fenced_pass,
    join_fenced_pass_direct,
};
use generation::GenerationRow;
pub use generation::{bump_generation, current_generation, ensure_generation_row};
#[cfg(test)]
pub(super) use heartbeat::heartbeat_lock_key;
pub use heartbeat::{measure_rpo, record_replication_heartbeat};
pub use lag::query_replication_status;
use markers::{TableRow, probe_pool};
pub use markers::{assert_admin_write_authority, probe_dr_markers};
pub use pass_backends::FENCED_CHECKOUT_BOUND;
use pass_backends::{
    BackendHome, FENCE_LOCK_WAIT_SQL, FENCE_PASS_ABANDONED, FENCE_PASS_LOCK_EXCLUSIVE,
    FENCE_PASS_LOCK_SHARED, FENCE_PASS_LOST, HeldBackend, PASS_SCOPE, PASS_STOP_BOUND, PassScope,
};
pub(super) use pass_backends::{PROVISION_LOCK_KEY, fence_pass_lock_key};
use pass_guard::{
    BUMP_WRITER_GRACE, FENCE_GUARD_IDLE_SQL, FENCE_PASS_CONNECT_TIMEOUT, FENCE_PASS_KEEPALIVE,
    FENCE_PASS_PING_BOUND, GuardSlot, guard_slots,
};
pub use pass_guard::{
    FENCE_GUARD_LIMIT, FencePassGuard, begin_fenced_pass, begin_shard_tick, run_fenced_pass,
};
pub use pin::{pin_process_fence, pin_worker_fence, resolve_held};
pub use sequences::advance_sequences_after_promotion;
