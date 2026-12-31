//! A pipelined workflow start gives the result of the sequential start.
//!
//! The first pipeline opens the transaction, takes the admission lock and
//! probes the business key. The second pipeline inserts the run, its start
//! event and its first task. A writer that does not take the admission lock
//! can occupy the key between the two. The run insert then returns no row.
//!
//! The run insert does not see a reconciled `MIGRATED` seal. Two reuse
//! policies must refuse or attach to one. So the probe must report such a
//! seal, and `seal_is_reported` states that duty.
//!
//! It models `crates/autumn-harvest/src/execution/start_pipeline.rs`, which
//! does I/O. So no function is mirrored. `tx_pipeline.rs` proves that the
//! transaction itself is atomic.

use vstd::prelude::*;

verus! {

/// The reply of the run insert, `ON CONFLICT DO NOTHING RETURNING`.
pub enum RunReply {
    /// The server wrote the run.
    Row,
    /// Another run holds the key or the id. The server wrote nothing.
    NoRow,
    /// The insert failed, on the server or in the client.
    Fault,
}

/// The rows that one start adds.
pub struct Rows {
    pub runs: int,
    pub events: int,
    pub tasks: int,
}

/// How a start ends.
pub enum End {
    /// The run, the event and the task are committed.
    Created,
    /// The start resolved against the run that holds the key.
    Existing,
    /// The caller gets an error.
    Failed,
}

/// The facts that a start meets. No client can choose them.
pub struct World {
    /// The probe of the first pipeline found the key free.
    pub probe_vacant: bool,
    /// A reconciled seal decides this start. The insert does not see it.
    pub seal: bool,
    /// Another run holds the key or the id when the insert runs.
    pub occupied: bool,
    /// The run insert fails.
    pub run_fault: bool,
    /// The event insert is good.
    pub event_good: bool,
    /// The task insert is good.
    pub task_good: bool,
}

pub open spec fn nothing() -> Rows {
    Rows { runs: 0, events: 0, tasks: 0 }
}

pub open spec fn whole() -> Rows {
    Rows { runs: 1, events: 1, tasks: 1 }
}

pub open spec fn run_reply(w: World) -> RunReply {
    if w.run_fault {
        RunReply::Fault
    } else if w.occupied {
        RunReply::NoRow
    } else {
        RunReply::Row
    }
}

/// The rows that the transaction holds after the second pipeline.
///
/// The event and the task can go in with no new run. The id of the start can
/// name a run that exists, so the foreign key of the event does not stop it.
pub open spec fn staged(w: World) -> Rows {
    Rows {
        runs: if run_reply(w) is Row { 1int } else { 0int },
        events: if w.event_good { 1int } else { 0int },
        tasks: if w.task_good { 1int } else { 0int },
    }
}

/// The duty of the probe. It never reports a key with such a seal as free.
pub open spec fn seal_is_reported(w: World) -> bool {
    w.seal ==> !w.probe_vacant
}

/// The sequential start. Each write waits for the reply before it. It reads
/// a seal under its row lock before the run insert.
pub open spec fn sequential(w: World) -> (Rows, End) {
    if w.seal {
        (nothing(), End::Existing)
    } else if run_reply(w) is Fault {
        (nothing(), End::Failed)
    } else if run_reply(w) is NoRow {
        (nothing(), End::Existing)
    } else if w.event_good && w.task_good {
        (whole(), End::Created)
    } else {
        (nothing(), End::Failed)
    }
}

/// The pipelined start, as the engine runs it.
///
/// The reply of the run insert decides first. `NoRow` rolls the pipeline
/// back, and the sequential form runs in a new transaction.
pub open spec fn pipelined(w: World) -> (Rows, End) {
    if !w.probe_vacant {
        sequential(w)
    } else if run_reply(w) is Fault {
        (nothing(), End::Failed)
    } else if run_reply(w) is NoRow {
        sequential(w)
    } else if w.event_good && w.task_good {
        (staged(w), End::Created)
    } else {
        (nothing(), End::Failed)
    }
}

/// A start that commits when the last two replies are good, and does not look
/// at the run reply.
pub open spec fn blind(w: World) -> Rows {
    if w.event_good && w.task_good {
        staged(w)
    } else {
        nothing()
    }
}

/// The two forms agree, also when the probe is stale about the run that
/// holds the key.
pub proof fn theorem_the_pipelined_start_equals_the_sequential_start(w: World)
    requires
        seal_is_reported(w),
    ensures
        pipelined(w) == sequential(w),
{
}

/// A start leaves its three rows or none of them.
pub proof fn theorem_a_start_is_whole_or_absent(w: World)
    ensures
        pipelined(w).1 is Created <==> pipelined(w).0 == whole(),
        !(pipelined(w).1 is Created) <==> pipelined(w).0 == nothing(),
{
}

/// With no seal, the probe is a hint. Its value never changes the result.
pub proof fn theorem_the_probe_never_changes_the_result(w: World, probe: bool)
    requires
        !w.seal,
    ensures
        pipelined(World { probe_vacant: probe, ..w }) == pipelined(w),
{
}

/// The duty of the probe is needed. A probe that misses a seal creates a
/// second run.
pub proof fn theorem_a_missed_seal_creates_a_second_run()
    ensures
        exists|w: World| w.seal && (#[trigger] pipelined(w)).1 is Created,
{
    let w = World {
        probe_vacant: true,
        seal: true,
        occupied: false,
        run_fault: false,
        event_good: true,
        task_good: true,
    };
    assert(pipelined(w).1 is Created);
}

/// The run reply must decide. Without that, a start can add an event and a
/// task to the run of another start.
pub proof fn theorem_a_blind_commit_writes_into_another_run()
    ensures
        exists|w: World| (#[trigger] blind(w)).runs == 0 && blind(w).events == 1,
{
    let w = World {
        probe_vacant: true,
        seal: false,
        occupied: true,
        run_fault: false,
        event_good: true,
        task_good: true,
    };
    assert(blind(w).runs == 0 && blind(w).events == 1);
}

} // verus!
