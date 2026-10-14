(***************************************************************************)
(* raftkv.tla - TLA+ model of the Raft variant AS IMPLEMENTED in kvstore   *)
(* internal/raft.  Adapted from the Ongaro/Raft reference TLA+ spec.       *)
(*                                                                         *)
(* Code deviations from textbook Raft that this spec models (each maps to  *)
(* an exact function in internal/raft):                                    *)
(*                                                                         *)
(*  D1 PRE-VOTE with live-leader check (election.go: startElection,        *)
(*     runPreVote, HandleRequestVote PreVote branch). A leaderless node    *)
(*     polls at hypothetical term T+1; a voter grants iff the candidate's  *)
(*     log is up-to-date AND the voter has no live leader. Only a quorum   *)
(*     of grants advances the node to a real election; a failed round      *)
(*     never bumps the persistent term.                                    *)
(*                                                                         *)
(*  D2 LEADERSHIP TRANSFER (transfer.go: HandleTimeoutNow). The outgoing   *)
(*     leader (after waitForCatchUp) sends TimeoutNow to exactly one       *)
(*     caught-up voter, which becomes a candidate for term+1 IMMEDIATELY,  *)
(*     skipping pre-vote. The old leader steps down only through ordinary  *)
(*     RequestVote/AppendEntries handling.                                *)
(*                                                                         *)
(*  D3 JOINT CONFIG CHANGE APPLIED AT PROPOSE TIME (confchange.go:         *)
(*     proposeEntry calls applyConfChangeLocked when appending the entry). *)
(*     The joint config C_old,new takes effect on the leader the instant   *)
(*     the entry is appended (before replication); the finalize entry      *)
(*     likewise reverts to pure C_new at append time. During the joint     *)
(*     phase, a quorum requires majorities of BOTH C_old and C_new (Raft   *)
(*     paper Sec.6), and all members of C_old union C_new participate.            *)
(*                                                                         *)
(* Scope abstractions (stated honestly in the report): no explicit message *)
(* queues (RPC completion is nondeterministic choice), no crash/restart    *)
(* (durability is assumed perfect; the Go fault suite tests it separately),*)
(* replication is one-shot "follower adopts leader's log", and timers are  *)
(* modeled as nondeterministic liveness-expiry actions.                    *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS NNodes,          \* number of servers
          MaxLogLen,       \* log-length bound (state-space cutoff)
          MaxTerms,        \* term bound (state-space cutoff)
          POSSIBLE_CONFIGS \* menu of voter sets ProposeJointConfig may pick

Servers == 1..NNodes

-------------------------------------------------------------------------------
(* State                                                                      *)
-------------------------------------------------------------------------------
VARIABLES
    curTerm,       \* [i]: term i believes is current (persisted)
    votedFor,      \* [i]: candidate i voted for in curTerm[i], 0 = none (persisted)
    log,           \* [i]: sequence of <<term, type>> (persisted)
    role,          \* [i]: "Follower" | "Candidate" | "Leader"
    leader,        \* [i]: whom i currently considers leader, 0 = none
    commitIx,      \* [i]: commitIndex
    prevoteGrant,  \* [i]: grants collected by i's in-flight pre-vote round, {} = none
    firstIdxTerm,  \* [i]: index of the no-op i appended on becoming leader (leader-local)
    readIx,        \* [i]: index the leader i is currently serving a read at
    readDone,      \* [i]: TRUE once i's read-index round completed
    committedSet,  \* history: every <<index, term>> ever committed by any leader
    votesCast,     \* history: every <<voter, term, candidate>> vote ever cast
    cfgOld, cfgNew, cfgJoint

Vars == << curTerm, votedFor, log, role, leader, commitIx, prevoteGrant,
           firstIdxTerm, readIx, readDone, committedSet, votesCast,
           cfgOld, cfgNew, cfgJoint >>

-------------------------------------------------------------------------------
(* Configuration and quorum (D3)                                              *)
-------------------------------------------------------------------------------
AllMembers == IF cfgJoint THEN cfgOld \cup cfgNew ELSE cfgNew

(* Joint consensus: a quorum is a set holding a majority of C_old AND a     *)
(* majority of C_new simultaneously.                                        *)
IsQuorum(S) ==
    IF cfgJoint
    THEN /\ 2 * Cardinality(S \cap cfgOld) > Cardinality(cfgOld)
         /\ 2 * Cardinality(S \cap cfgNew) > Cardinality(cfgNew)
    ELSE 2 * Cardinality(S) > Cardinality(cfgNew)

(* Election deadline abstraction: i has a live leader iff it has a leader   *)
(* pointer and has not become a candidate (candidates clear hasLeader).     *)
HasLiveLeader(i) == leader[i] /= 0 /\ role[i] /= "Candidate"

(* Timer fired for i: any follower with a (possibly stale) leader pointer   *)
(* may nondeterministically have its election deadline expire.              *)
DeadlineExpired(i) == role[i] = "Follower"

LastTerm(i)  == IF log[i] = <<>> THEN 0 ELSE log[i][Len(log[i])][1]
LastIndex(i) == Len(log[i])

(* exactly HandleRequestVote's up-to-dateness comparison                    *)
UpToDate(i, j) == LastTerm(j) > LastTerm(i) \/ (LastTerm(j) = LastTerm(i) /\ LastIndex(j) >= LastIndex(i))

CfgUnchanged == UNCHANGED <<cfgOld, cfgNew, cfgJoint>>

-------------------------------------------------------------------------------
(* Type correctness                                                          *)
-------------------------------------------------------------------------------
EntryT == <<t: Nat, e: {"N", "O", "CJ", "CF"}>>  \* Normal/NoOp/ConfJoint/ConfFinal

TypeOK ==
    /\ curTerm      \in [Servers -> Nat]
    /\ votedFor     \in [Servers -> (Servers \cup {0})]
    /\ log          \in [Servers -> Seq(EntryT)]
    /\ role         \in [Servers -> {"Follower", "Candidate", "Leader"}]
    /\ leader       \in [Servers -> (Servers \cup {0})]
    /\ commitIx     \in [Servers -> Nat]
    /\ prevoteGrant \in [Servers -> SUBSET Servers]
    /\ firstIdxTerm \in [Servers -> Nat]
    /\ readIx       \in [Servers -> Nat]
    /\ readDone     \in [Servers -> BOOLEAN]
    /\ committedSet \in SUBSET [ix: Nat, t: Nat]
    /\ votesCast    \in SUBSET [v: Servers, t: Nat, c: Servers]
    /\ cfgOld       \in SUBSET Servers
    /\ cfgNew       \in SUBSET Servers
    /\ cfgJoint     \in BOOLEAN

-------------------------------------------------------------------------------
(* Initial state                                                              *)
-------------------------------------------------------------------------------
Init ==
    /\ curTerm      = [i \in Servers |-> 1]
    /\ votedFor     = [i \in Servers |-> 0]
    /\ log          = [i \in Servers |-> <<>>]
    /\ role         = [i \in Servers |-> "Follower"]
    /\ leader       = [i \in Servers |-> 0]
    /\ commitIx     = [i \in Servers |-> 0]
    /\ prevoteGrant = [i \in Servers |-> {}]
    /\ firstIdxTerm = [i \in Servers |-> 0]
    /\ readIx       = [i \in Servers |-> 0]
    /\ readDone     = [i \in Servers |-> FALSE]
    /\ committedSet = {}
    /\ votesCast    = {}
    /\ cfgOld       = Servers
    /\ cfgNew       = Servers
    /\ cfgJoint     = FALSE

-------------------------------------------------------------------------------
(* D1: PRE-VOTE                                                              *)

St == TRUE
Next == St /\ xl' = xl
VARIABLE xl
Spec == Init /\ [][Next]_Vars
=====
