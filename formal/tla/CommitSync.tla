----------------------------- MODULE CommitSync -----------------------------
(***************************************************************************)
(* Grouped commit syncs of the SQLite drive (ADR 0027).                    *)
(*                                                                         *)
(* The WAL is one sequence of commits. A synced commit makes each earlier  *)
(* commit durable, and a power loss keeps at least that prefix. The drive  *)
(* leaves the decision of a run unsynced while a later run decides, and    *)
(* it leaves the result of an activity unsynced. A barrier syncs them.     *)
(*                                                                         *)
(* BodyBarrier = TRUE models CommitSync::before_body. FALSE runs a body    *)
(* under an activity id that a power loss can remove from history.         *)
(* ExitBarrier = TRUE models the sync at the exit of each drive call.      *)
(* Poison = TRUE models commit_sync::Refusal. A failed sync is not         *)
(* repeatable: the kernel can drop the pages and report success for the    *)
(* next sync. FALSE lets the runtime go on after it.                       *)
(* OpenCheckpoint = TRUE models the checkpoint of CommitSync::group. An    *)
(* open after a failed sync can read commits that only the page cache      *)
(* holds. The checkpoint writes them again, into the database file. FALSE  *)
(* goes on with them.                                                      *)
(*                                                                         *)
(* The model does not have the time limit of an unsynced result, the       *)
(* checkpoint of a long WAL, or a claim commit.                            *)
(***************************************************************************)
EXTENDS Naturals, Sequences

CONSTANTS
    Runs,         \* The workflow runs of one file.
    MaxId,        \* The number of activity ids that the model gives out.
    MaxLosses,    \* The number of power losses.
    BodyBarrier,
    ExitBarrier,
    Poison,
    OpenCheckpoint

ASSUME {BodyBarrier, ExitBarrier, Poison, OpenCheckpoint} \subseteq BOOLEAN

VARIABLES
    log,       \* The commits of the WAL, in order.
    durable,   \* The commits that the disk holds.
    broken,    \* A sync failed, so no later sync makes a commit durable.
    lost,      \* The runtime refuses each commit until a new open.
    nextId,    \* The id of the next scheduled activity.
    ran,       \* The ids whose body ran. The outside saw them.
    returned,  \* The commits that the caller of a drive call relies on.
    losses,    \* The power losses so far.
    dropped    \* A power loss removed a result.

vars == <<log, durable, broken, lost, nextId, ran, returned, losses, dropped>>

Commit == [run : Runs, kind : {"decision", "result"}, id : 1..MaxId]

TypeOK ==
    /\ log \in Seq(Commit)
    /\ durable \in 0..Len(log)
    /\ {broken, lost, dropped} \subseteq BOOLEAN
    /\ nextId \in 1..(MaxId + 1)
    /\ ran \subseteq 1..MaxId
    /\ returned \in 0..Len(log)
    /\ losses \in 0..MaxLosses

Init ==
    /\ log = <<>>
    /\ durable = 0
    /\ broken = FALSE
    /\ lost = FALSE
    /\ nextId = 1
    /\ ran = {}
    /\ returned = 0
    /\ losses = 0
    /\ dropped = FALSE

-----------------------------------------------------------------------------
(* Helpers *)

Own(r) == {k \in 1..Len(log) : log[k].run = r}
Last(r) == CHOOSE k \in Own(r) : \A j \in Own(r) : j <= k
Waits(r) == Own(r) /= {} /\ log[Last(r)].kind = "decision"

\* The prefix that the disk holds after a sync of a log of `n` commits.
Synced(n) == IF broken THEN durable ELSE n

-----------------------------------------------------------------------------
(* Actions *)

\* A cycle commits its commands under a fresh activity id. A pass may leave
\* the commit unsynced.
Decide(r, synced) ==
    /\ ~lost
    /\ nextId <= MaxId
    /\ ~Waits(r)
    /\ log' = Append(log, [run |-> r, kind |-> "decision", id |-> nextId])
    /\ nextId' = nextId + 1
    /\ durable' = IF synced THEN Synced(Len(log) + 1) ELSE durable
    /\ UNCHANGED <<broken, lost, ran, returned, losses, dropped>>

\* A body runs. Its effect is outside the file, so it is never undone.
Body(r) ==
    /\ ~lost
    /\ Waits(r)
    /\ durable' = IF BodyBarrier THEN Synced(Len(log)) ELSE durable
    /\ ran' = ran \cup {log[Last(r)].id}
    /\ UNCHANGED <<log, broken, lost, nextId, returned, losses, dropped>>

\* The result of a body that ran lands. It is not synced.
Result(r) ==
    /\ ~lost
    /\ Waits(r)
    /\ log[Last(r)].id \in ran
    /\ log' = Append(log, [log[Last(r)] EXCEPT !.kind = "result"])
    /\ UNCHANGED <<durable, broken, lost, nextId, ran, returned, losses, dropped>>

\* A drive call returns. Its caller relies on each commit.
Return ==
    /\ ~lost
    /\ durable' = IF ExitBarrier THEN Synced(Len(log)) ELSE durable
    /\ returned' = Len(log)
    /\ UNCHANGED <<log, broken, lost, nextId, ran, losses, dropped>>

\* A synced commit fails. It rolls back. The unsynced commits before it
\* stay readable, but no later sync writes them.
SyncFails ==
    /\ ~lost
    /\ ~broken
    /\ durable < Len(log)
    /\ broken' = TRUE
    /\ lost' = Poison
    /\ UNCHANGED <<log, durable, nextId, ran, returned, losses, dropped>>

\* A new process opens the file with no power loss. It reads each commit,
\* also one that the disk does not hold.
Open ==
    /\ lost
    /\ lost' = FALSE
    /\ durable' = IF OpenCheckpoint THEN Len(log) ELSE durable
    /\ broken' = (broken /\ ~OpenCheckpoint)
    /\ UNCHANGED <<log, nextId, ran, returned, losses, dropped>>

\* A power loss, and the open after it. It keeps the durable prefix, and it
\* can keep more.
PowerLoss ==
    /\ losses < MaxLosses
    /\ \E n \in durable..Len(log) :
        /\ log' = SubSeq(log, 1, n)
        /\ durable' = n
        /\ returned' = IF returned > n THEN n ELSE returned
        /\ dropped' = (dropped \/ \E k \in (n + 1)..Len(log) : log[k].kind = "result")
    /\ broken' = FALSE
    /\ lost' = FALSE
    /\ losses' = losses + 1
    /\ UNCHANGED <<nextId, ran>>

Next ==
    \/ \E r \in Runs, synced \in BOOLEAN : Decide(r, synced)
    \/ \E r \in Runs : Body(r)
    \/ \E r \in Runs : Result(r)
    \/ Return
    \/ SyncFails
    \/ Open
    \/ PowerLoss

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Safety invariants *)

\* The disk holds the decision of each body that ran. So no power loss
\* leaves an effect under an activity id that history does not hold.
BodyHasADurableDecision ==
    \A i \in ran : \E k \in 1..durable : log[k].kind = "decision" /\ log[k].id = i

\* The disk holds each commit that a drive call returned.
ReturnedIsDurable == returned <= durable

-----------------------------------------------------------------------------
(* Reachability witness. CommitSyncReach.cfg expects TLC to violate it.    *)
(* The violation proves that the model reaches the price of the grouping:  *)
(* a power loss removes a result, and the body runs again.                 *)

NoResultIsDropped == ~dropped

=============================================================================
