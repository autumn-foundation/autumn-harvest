------------------------ MODULE AgentWorkspaceRetention ------------------------
(***************************************************************************)
(* Workspace retention across the ops and lives of a durable agent (issue  *)
(* #2274).                                                                 *)
(*                                                                         *)
(* docs/agent-adapter.md, section "Workspaces", is the prose spec.         *)
(* docs/testing/formal-methods.md says how to run this model.              *)
(* AgentWorkspace.tla models the calls of one op. This model has several   *)
(* ops, up to Calls calls per op, and lives.                               *)
(*                                                                         *)
(* An op begins at the next generation. Each call writes a snapshot, and   *)
(* history records the result, so the snapshot becomes the head. The head  *)
(* before the call is the before-image of the workspace token of the call  *)
(* (issue #3043). An undo within the op moves the head back to the before- *)
(* image of a call, in one move. It drops the tokens of that call and of   *)
(* each newer call. A restore of the first call moves the head back to the *)
(* op-start head, which has an older generation. The op ends. When its     *)
(* head changed, it runs a retention activity with the head as its input,  *)
(* and the tokens of the op end there. An op can instead reset the         *)
(* workspace, which runs a reset activity. The workflow waits for the      *)
(* first completed attempt of each activity before the next op. An older   *)
(* attempt can still run at any later time, also after a newer op. That is *)
(* a stale attempt whose lease the engine reclaimed.                       *)
(*                                                                         *)
(* A delete ends a life. The next life starts with no head and with its    *)
(* generation at a floor.                                                  *)
(*                                                                         *)
(* Four switches give the design and its broken forms:                     *)
(*   KeyBy    "generation" is the design: the key of a snapshot holds the  *)
(*            generation of its op. Retention deletes each key but its     *)
(*            input head of that generation or older. A reset deletes the  *)
(*            keys below its bound and leaves a marker at the bound.       *)
(*            "content" keys a snapshot by its content only. Retention     *)
(*            then deletes every key but its input head, and a reset       *)
(*            deletes all.                                                 *)
(*   FloorBy  "store" is the design: a new life starts at the highest key  *)
(*            or marker in the store, or at the clock when that is higher. *)
(*            "clock" starts it at the clock alone, which can read low.    *)
(*   MarkReset TRUE is the design: a reset leaves a marker at its bound,   *)
(*            so the store floor still holds after a reset empties it.     *)
(*   TokenEnd "retain" is the design: the tokens of an op end when the op  *)
(*            ends and starts its retention (K7 of the hub, no pins).      *)
(*            "never" keeps them across ops, as a cross-op undo with no    *)
(*            pin would.                                                   *)
(*                                                                         *)
(* A put is atomic here. The directory store writes a scratch file         *)
(* first. Retention and a reset delete a scratch file by the generation    *)
(* of its key, with the rule of this model. The unit tests in              *)
(* workspace.rs prove that (issue #2315).                                  *)
(***************************************************************************)
EXTENDS Naturals, Sequences

CONSTANTS
    Ops,
    Calls,
    Contents,
    KeyBy,
    FloorBy,
    MarkReset,
    TokenEnd

ASSUME KeyBy \in {"generation", "content"}
ASSUME FloorBy \in {"store", "clock"}
ASSUME MarkReset \in BOOLEAN
ASSUME TokenEnd \in {"retain", "never"}
ASSUME Calls \in Nat \ {0}

\* No head: an empty workspace.
None == <<0, "none">>

\* The content of the marker that a reset leaves.
Marker == "marker"

\* The key of a snapshot with content v at generation g.
Key(g, v) == IF KeyBy = "generation" THEN <<g, v>> ELSE <<0, v>>

Max(a, b) == IF a >= b THEN a ELSE b

VARIABLES
    op,        \* The ops that ran. Ops bounds the behaviours.
    gen,       \* The generation of the last op of this life.
    blobs,     \* The keys in the store.
    head,      \* The head of the agent.
    tasks,     \* The retention and reset activities that ops started.
    pending,   \* The activity of the last op, until its first attempt ends.
    staleRan,  \* An attempt ran after a newer op.
    open,      \* An op runs its calls.
    calls,     \* The calls of the op that runs.
    opStart,   \* The head when the op began.
    befores,   \* The before-image of each live token, oldest first.
    oldRestore \* An undo moved the head to an older generation.

vars == <<op, gen, blobs, head, tasks, pending, staleRan, open, calls, opStart,
          befores, oldRestore>>

\* The highest generation of a key in the store, or 0.
HighestGen ==
    IF blobs = {} THEN 0
    ELSE CHOOSE m \in {b[1] : b \in blobs} : \A b \in blobs : m >= b[1]

Init ==
    /\ op = 0
    /\ gen = 0
    /\ blobs = {}
    /\ head = None
    /\ tasks = {}
    /\ pending = {}
    /\ staleRan = FALSE
    /\ open = FALSE
    /\ calls = 0
    /\ opStart = None
    /\ befores = <<>>
    /\ oldRestore = FALSE

\* An op begins at the next generation. Under TokenEnd "never" the tokens
\* of earlier ops stay live.
Begin ==
    /\ op < Ops
    /\ ~open
    /\ pending = {}
    /\ open' = TRUE
    /\ calls' = 0
    /\ gen' = gen + 1
    /\ opStart' = head
    /\ op' = op + 1
    /\ UNCHANGED <<blobs, head, tasks, pending, staleRan, befores, oldRestore>>

\* A call writes a snapshot with content v at the generation of the op, and
\* history records it. The head before the call is the before-image of its
\* token. History holds it, because the request records it.
Write(v) ==
    /\ open
    /\ calls < Calls
    /\ blobs' = blobs \union {Key(gen, v)}
    /\ head' = Key(gen, v)
    /\ befores' = Append(befores, head)
    /\ calls' = calls + 1
    /\ UNCHANGED <<op, gen, tasks, pending, staleRan, open, opStart, oldRestore>>

\* A suffix undo back to the token at i is one head move (issue #3043). The
\* head goes back to the before-image of that token, and the token and each
\* newer one end. The before-image of the first token of an op is the
\* op-start head, which has an older generation.
Undo(i) ==
    /\ open
    /\ head' = befores[i]
    /\ befores' = SubSeq(befores, 1, i - 1)
    /\ oldRestore' = (oldRestore \/ befores[i][1] < gen)
    /\ UNCHANGED <<op, gen, blobs, tasks, pending, staleRan, open, calls, opStart>>

\* The op ends. An op that moved the head starts a retention of it. An
\* empty head is a reset at the generation of the op, as
\* `AgentHarness::workspace_retain` does. Under TokenEnd "retain" the
\* tokens of the op end here.
End ==
    LET t == IF head = None
             THEN [kind |-> "reset", keep |-> None, bound |-> gen, at |-> op]
             ELSE [kind |-> "retain", keep |-> head, bound |-> gen, at |-> op]
    IN /\ open
       /\ open' = FALSE
       /\ IF head = opStart
          THEN UNCHANGED <<tasks, pending>>
          ELSE /\ tasks' = tasks \union {t}
               /\ pending' = {t}
       /\ befores' = IF TokenEnd = "retain" THEN <<>> ELSE befores
       /\ UNCHANGED <<op, gen, blobs, head, staleRan, calls, opStart, oldRestore>>

\* The op resets the workspace at the next generation. Each later snapshot
\* of this life is above the bound.
Reset ==
    LET g == gen + 1
        t == [kind |-> "reset", keep |-> None, bound |-> g, at |-> op + 1]
    IN /\ op < Ops
       /\ ~open
       /\ pending = {}
       /\ head' = None
       /\ gen' = g
       /\ tasks' = tasks \union {t}
       /\ pending' = {t}
       /\ op' = op + 1
       /\ befores' = <<>>
       /\ UNCHANGED <<blobs, staleRan, open, calls, opStart, oldRestore>>

\* A delete ends the life. The new life starts at a floor. The clock of a
\* worker can read any value, so it is a free choice.
NewLife ==
    \E clock \in 0..Ops :
        /\ op < Ops
        /\ ~open
        /\ pending = {}
        /\ head' = None
        /\ gen' = IF FloorBy = "store" THEN Max(HighestGen, clock) ELSE clock
        /\ op' = op + 1
        /\ befores' = <<>>
        /\ UNCHANGED <<blobs, tasks, pending, staleRan, open, calls, opStart, oldRestore>>

\* What one attempt of task t leaves in the store.
After(t) ==
    IF KeyBy = "generation"
    THEN IF t.kind = "retain"
         THEN {b \in blobs : b = t.keep \/ b[1] > t.keep[1]}
         ELSE {b \in blobs : b[1] >= t.bound}
              \union (IF MarkReset THEN {<<t.bound, Marker>>} ELSE {})
    ELSE IF t.kind = "retain"
         THEN blobs \intersect {t.keep}
         ELSE {}

\* The first attempt of the activity of the last op ends.
Complete(t) ==
    /\ t \in pending
    /\ blobs' = After(t)
    /\ pending' = {}
    /\ UNCHANGED <<op, gen, head, tasks, staleRan, open, calls, opStart, befores,
                   oldRestore>>

\* An attempt of an earlier activity runs again, at any time, also while an
\* op runs and after an undo.
Run(t) ==
    /\ t \in tasks
    /\ blobs' = After(t)
    /\ staleRan' = (staleRan \/ t.at < op)
    /\ UNCHANGED <<op, gen, head, tasks, pending, open, calls, opStart, befores,
                   oldRestore>>

Next ==
    \/ Begin
    \/ \E v \in Contents : Write(v)
    \/ \E i \in 1..Len(befores) : Undo(i)
    \/ End
    \/ Reset
    \/ NewLife
    \/ \E t \in pending : Complete(t)
    \/ \E t \in tasks : Run(t)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------

\* The head is in the store, so the next call can load it.
HeadPresent == head = None \/ head \in blobs

\* The before-image of each live token is in the store, so an undo can move
\* the head to it (issue #3043). No retention or reset attempt, a stale one
\* included, deletes it.
BeforeImagesPresent ==
    \A i \in 1..Len(befores) : befores[i] = None \/ befores[i] \in blobs

\* A reachability witness: an attempt of an older op's activity runs after
\* a newer op. TLC must violate it.
NoStaleRun == ~staleRan

\* A reachability witness: an undo moves the head back to an older
\* generation, the op-start head. TLC must violate it.
NoOldRestore == ~oldRestore

=============================================================================
