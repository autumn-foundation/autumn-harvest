//! A pipelined transaction applies all of its writes or none of them.
//!
//! `TxStart` sends `BEGIN` in one pipeline with the first reads. The writes go
//! out in a second pipeline, after those replies. `COMMIT` goes out alone,
//! after every reply. Any statement can fail on the server, or in the client
//! before it is sent.
//!
//! It models `crates/autumn-harvest/src/tx_pipeline.rs`, which does I/O. So no
//! function is mirrored. `theorem_the_transaction_is_atomic` proves that a
//! fault never leaves a part of the writes. Two more theorems prove that the
//! rules are needed. A write in the pipeline of `BEGIN` can escape. A `COMMIT`
//! in the pipeline of the writes can keep a part.

use vstd::prelude::*;

verus! {

/// How one statement ends.
pub enum Reply {
    /// The server ran it.
    Good,
    /// The server refused it.
    ServerFault,
    /// The client failed before it sent the statement.
    ClientFault,
}

/// The state of one session on the server.
pub struct Session {
    /// A `BEGIN` succeeded, and the transaction has not ended.
    pub open: bool,
    /// The open transaction saw an error. It ignores each statement.
    pub aborted: bool,
    /// The writes of the open transaction.
    pub staged: int,
    /// The committed writes.
    pub durable: int,
}

pub open spec fn fresh() -> Session {
    Session { open: false, aborted: false, staged: 0, durable: 0 }
}

/// `BEGIN`. On a fault the session stays in autocommit.
pub open spec fn begin(s: Session, reply: Reply) -> Session {
    if reply is Good {
        Session { open: true, aborted: false, staged: 0, ..s }
    } else {
        s
    }
}

/// One read or row lock. It changes no row, but a fault aborts an open
/// transaction.
pub open spec fn read(s: Session, reply: Reply) -> Session {
    if reply is ServerFault && s.open {
        Session { aborted: true, ..s }
    } else {
        s
    }
}

/// One write. Outside a transaction it commits on its own.
pub open spec fn write(s: Session, reply: Reply) -> Session {
    if reply is ClientFault {
        s
    } else if reply is ServerFault {
        if s.open {
            Session { aborted: true, ..s }
        } else {
            s
        }
    } else if !s.open {
        Session { durable: s.durable + 1, ..s }
    } else if s.aborted {
        s
    } else {
        Session { staged: s.staged + 1, ..s }
    }
}

/// `COMMIT`. The server turns it into a rollback after an error.
pub open spec fn commit(s: Session) -> Session {
    if s.open && !s.aborted {
        Session { open: false, aborted: false, staged: 0, durable: s.durable + s.staged }
    } else {
        rollback(s)
    }
}

pub open spec fn rollback(s: Session) -> Session {
    Session { open: false, aborted: false, staged: 0, ..s }
}

pub open spec fn reads(s: Session, replies: Seq<Reply>) -> Session
    decreases replies.len(),
{
    if replies.len() == 0 {
        s
    } else {
        read(reads(s, replies.drop_last()), replies.last())
    }
}

pub open spec fn writes(s: Session, replies: Seq<Reply>) -> Session
    decreases replies.len(),
{
    if replies.len() == 0 {
        s
    } else {
        write(writes(s, replies.drop_last()), replies.last())
    }
}

pub open spec fn all_good(replies: Seq<Reply>) -> bool
    decreases replies.len(),
{
    replies.len() == 0 || (all_good(replies.drop_last()) && replies.last() is Good)
}

/// The transaction as the engine runs it. `applies` is the verdict of the
/// first reads: the activity is pending. `held` is the verdict of the claim
/// write.
pub open spec fn run(
    begin_reply: Reply,
    first: Seq<Reply>,
    applies: bool,
    then: Seq<Reply>,
    held: bool,
) -> Session {
    let opened = reads(begin(fresh(), begin_reply), first);
    if !(begin_reply is Good) || !all_good(first) || !applies {
        rollback(opened)
    } else {
        let written = writes(opened, then);
        if all_good(then) && held {
            commit(written)
        } else {
            rollback(written)
        }
    }
}

proof fn lemma_reads_keep_the_rows(s: Session, replies: Seq<Reply>)
    ensures
        reads(s, replies).durable == s.durable,
        reads(s, replies).staged == s.staged,
        reads(s, replies).open == s.open,
        all_good(replies) ==> reads(s, replies).aborted == s.aborted,
    decreases replies.len(),
{
    if replies.len() > 0 {
        lemma_reads_keep_the_rows(s, replies.drop_last());
    }
}

proof fn lemma_writes_in_a_transaction_only_stage(s: Session, replies: Seq<Reply>)
    requires
        s.open,
    ensures
        writes(s, replies).open,
        writes(s, replies).durable == s.durable,
        all_good(replies) && !s.aborted ==> !writes(s, replies).aborted,
        all_good(replies) && !s.aborted ==> writes(s, replies).staged == s.staged + replies.len(),
    decreases replies.len(),
{
    if replies.len() > 0 {
        lemma_writes_in_a_transaction_only_stage(s, replies.drop_last());
    }
}

/// For each fault of each statement, all writes commit or none does. All of
/// them commit exactly when every reply is good and both verdicts hold.
pub proof fn theorem_the_transaction_is_atomic(
    begin_reply: Reply,
    first: Seq<Reply>,
    applies: bool,
    then: Seq<Reply>,
    held: bool,
)
    ensures
        ({
            let good = begin_reply is Good && all_good(first) && applies && all_good(then) && held;
            let end = run(begin_reply, first, applies, then, held);
            &&& good ==> end.durable == then.len()
            &&& !good ==> end.durable == 0
            &&& !end.open
        }),
{
    let opened = begin(fresh(), begin_reply);
    lemma_reads_keep_the_rows(opened, first);
    if begin_reply is Good {
        lemma_writes_in_a_transaction_only_stage(reads(opened, first), then);
    }
}

/// Rule 1. A write in the pipeline of a failed `BEGIN` commits on its own.
pub proof fn theorem_a_write_with_begin_can_escape()
    ensures
        rollback(write(begin(fresh(), Reply::ServerFault), Reply::Good)).durable == 1,
{
}

/// Rule 3. A `COMMIT` in the pipeline of the writes keeps the first write when
/// the client fails on the second one.
pub proof fn theorem_a_commit_with_the_writes_can_keep_a_part()
    ensures
        ({
            let opened = begin(fresh(), Reply::Good);
            commit(write(write(opened, Reply::Good), Reply::ClientFault)).durable == 1
        }),
{
}

} // verus!
