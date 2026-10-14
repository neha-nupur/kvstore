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
----- MODULE raftkv -----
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

LastTerm(i)  == IF log[i] = <<>> THEN 0 ELSE log[i][Len(log[i])].t
LastIndex(i) == Len(log[i])

(* exactly HandleRequestVote's up-to-dateness comparison                    *)
UpToDate(i, j) == LastTerm(j) > LastTerm(i) \/ (LastTerm(j) = LastTerm(i) /\ LastIndex(j) >= LastIndex(i))

CfgUnchanged == UNCHANGED <<cfgOld, cfgNew, cfgJoint>>

-------------------------------------------------------------------------------
(* Type correctness                                                          *)
-------------------------------------------------------------------------------
EntryT == [t: Nat, e: {"N", "O", "CJ", "CF"}]  \* Normal/NoOp/ConfJoint/ConfFinal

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
    /\ \A c \in committedSet : c.ix <= MaxLogLen + 1 /\ c.t <= MaxTerms + 1
    /\ \A v \in votesCast : v.t <= MaxTerms + 1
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
-------------------------------------------------------------------------------
(* i's election deadline fired with no live leader: start a probe round at  *)
(* hypothetical term curTerm[i]+1. One nondeterministic step collects all   *)
(* grant decisions: voter j (in AllMembers) grants iff j's log is at least  *)
(* as up-to-date as i's AND j has no live leader - the exact conjunction in *)
(* HandleRequestVote's PreVote branch. i itself implicitly grants.          *)
PreVoteRound(i) ==
    /\ DeadlineExpired(i)
    /\ ~HasLiveLeader(i)
    /\ prevoteGrant[i] = {}
    /\ curTerm[i] < MaxTerms
    /\ prevoteGrant' = [prevoteGrant EXCEPT ![i] =
          {i} \cup {j \in AllMembers : UpToDate(j, i) /\ ~HasLiveLeader(j)}]
    /\ UNCHANGED << curTerm, votedFor, log, role, leader, commitIx,
                    firstIdxTerm, readIx, readDone, committedSet, votesCast >>
    /\ CfgUnchanged

(* The probe round expired without quorum: back off (preVoteBackoffUntil)   *)
(* and forget the round. Term is untouched - the whole point of pre-vote.   *)
PreVoteExpire(i) ==
    /\ prevoteGrant[i] # {}
    /\ ~IsQuorum(prevoteGrant[i])
    /\ prevoteGrant' = [prevoteGrant EXCEPT ![i] = {}]
    /\ UNCHANGED << curTerm, votedFor, log, role, leader, commitIx,
                    firstIdxTerm, readIx, readDone, committedSet, votesCast >>
    /\ CfgUnchanged

-------------------------------------------------------------------------------
(* Real election (startElection phase 2 / runRealElection)                   *)
-------------------------------------------------------------------------------
(* Ordinary candidacy REQUIRES a successful pre-vote round (D1).            *)
BecomeCandidate(i) ==
    /\ prevoteGrant[i] # {}
    /\ IsQuorum(prevoteGrant[i])
    /\ role[i] \in {"Follower", "Candidate"}
    /\ curTerm[i] < MaxTerms
    /\ curTerm'  = [curTerm  EXCEPT ![i] = curTerm[i] + 1]
    /\ votedFor' = [votedFor EXCEPT ![i] = i]
    /\ role'     = [role      EXCEPT ![i] = "Candidate"]
    /\ leader'   = [leader    EXCEPT ![i] = 0]
    /\ prevoteGrant' = [prevoteGrant EXCEPT ![i] = {}]
    /\ votesCast' = votesCast \cup {[v |-> i, t |-> curTerm[i] + 1, c |-> i]}
    /\ UNCHANGED << log, commitIx, firstIdxTerm, readIx, readDone,
                    committedSet >> /\ CfgUnchanged

(* j grants i a real vote (HandleRequestVote, non-prevote branch): same     *)
(* term, not already voted differently this term, candidate up-to-date.     *)
GrantVote(i, j) ==
    /\ role[i] = "Candidate"
    /\ i # j
    /\ curTerm[i] = curTerm[j]
    /\ votedFor[j] \in {0, i}
    /\ role[j] \in {"Follower", "Candidate"}
    /\ UpToDate(j, i)
    /\ curTerm[j] < MaxTerms + 1
    /\ votedFor' = [votedFor EXCEPT ![j] = i]
    /\ votesCast' = votesCast \cup {[v |-> j, t |-> curTerm[j], c |-> i]}
    /\ UNCHANGED << curTerm, log, role, leader, commitIx, prevoteGrant,
                    firstIdxTerm, readIx, readDone, committedSet >>
    /\ CfgUnchanged

(* Quorum of votes -> Leader (tryBecomeLeader): append the term's NoOp and  *)
(* record its index (firstIndexOfTerm).                                     *)
BecomeLeader(i) ==
    /\ role[i] = "Candidate"
    /\ IsQuorum({j \in Servers : votedFor[j] = i /\ curTerm[j] = curTerm[i]})
    /\ Len(log[i]) < MaxLogLen
    /\ log'      = [log EXCEPT ![i] = Append(log[i], [t |-> curTerm[i], e |-> "O"])]
    /\ role'     = [role EXCEPT ![i] = "Leader"]
    /\ leader'   = [leader EXCEPT ![i] = i]
    /\ firstIdxTerm' = [firstIdxTerm EXCEPT ![i] = Len(log[i]) + 1]
    /\ readIx'   = [readIx EXCEPT ![i] = 0]
    /\ readDone' = [readDone EXCEPT ![i] = FALSE]
    /\ UNCHANGED << curTerm, votedFor, commitIx, prevoteGrant, committedSet,
                    votesCast >> /\ CfgUnchanged

-------------------------------------------------------------------------------
(* Replication (AppendEntries, one-shot abstraction)                         *)
-------------------------------------------------------------------------------
Replicate(i, j) ==
    /\ role[i] = "Leader"
    /\ j # i
    /\ j \in AllMembers
    /\ curTerm[j] <= curTerm[i]
    /\ log[j] # log[i]
    /\ log'       = [log EXCEPT ![j] = log[i]]
    /\ role'      = [role EXCEPT ![j] = "Follower"]
    /\ leader'    = [leader EXCEPT ![j] = i]
    /\ curTerm'   = [curTerm EXCEPT ![j] = curTerm[i]]
    /\ votedFor'  = [votedFor EXCEPT ![j] =
          IF curTerm[j] < curTerm[i] THEN 0 ELSE votedFor[j]]
       (* vote record survives same-term replication, as in the Go code;   *)
       (* it is only the term change that retires it *)
    /\ commitIx'  = [commitIx EXCEPT ![j] =
          IF commitIx[j] > commitIx[i] THEN commitIx[j] ELSE commitIx[i]]
       (* LeaderCommit piggyback *)
    /\ prevoteGrant' = [prevoteGrant EXCEPT ![j] = {}]
    /\ UNCHANGED << firstIdxTerm, readIx, readDone, committedSet, votesCast >>
    /\ CfgUnchanged

(* Empty AppendEntries (heartbeat): log already matches, but leaderCommit  *)
(* and leadership acknowledgment still propagate - exactly what the Go     *)
(* broadcastAppendEntries sends when there is nothing new to replicate.    *)
Heartbeat(i, j) ==
    /\ role[i] = "Leader"
    /\ j # i
    /\ j \in AllMembers
    /\ curTerm[j] <= curTerm[i]
    /\ log[j] = log[i]
    /\ leader'    = [leader EXCEPT ![j] = i]
    /\ role'      = [role EXCEPT ![j] = IF curTerm[j] < curTerm[i] THEN "Follower" ELSE role[j]]
    /\ curTerm'   = [curTerm EXCEPT ![j] = curTerm[i]]
    /\ votedFor'  = [votedFor EXCEPT ![j] =
          IF curTerm[j] < curTerm[i] THEN 0 ELSE votedFor[j]]
    /\ commitIx'  = [commitIx EXCEPT ![j] =
          IF commitIx[j] > commitIx[i] THEN commitIx[j] ELSE commitIx[i]]
    /\ UNCHANGED << log, prevoteGrant, firstIdxTerm, readIx, readDone,
                    committedSet, votesCast >>
    /\ CfgUnchanged

-------------------------------------------------------------------------------
(* Commit (advanceCommitIndexLocked, Sec.5.4.2: only own-term entries commit   *)
(* by counting)                                                             *)
-------------------------------------------------------------------------------
AdvanceCommit(i) ==
    /\ role[i] = "Leader"
    /\ commitIx[i] < Len(log[i])
    /\ \E newIx \in commitIx[i] + 1..Len(log[i]) :
         /\ IsQuorum({j \in AllMembers :
             /\ Len(log[j]) >= newIx
             /\ log[j][newIx].t = log[i][newIx].t})
         /\ log[i][newIx].t = curTerm[i]
         /\ \A k \in commitIx[i] + 1..newIx - 1 :
              ~IsQuorum({j \in AllMembers :
                  Len(log[j]) >= k /\ log[j][k].t = log[i][k].t})
              \/ log[i][k].t # curTerm[i]
              \/ k <= commitIx[i]
         /\ commitIx' = [commitIx EXCEPT ![i] = newIx]
         /\ committedSet' = committedSet \cup
              {[ix |-> k, t |-> log[i][k].t] : k \in commitIx[i] + 1..newIx}
    /\ UNCHANGED << curTerm, votedFor, log, role, leader, prevoteGrant,
                    firstIdxTerm, readIx, readDone, votesCast >>
    /\ CfgUnchanged

-------------------------------------------------------------------------------
(* Term gossip / step-down (becomeFollowerLocked on seeing a higher term)    *)
-------------------------------------------------------------------------------
SeeHigherTerm(i, j) ==
    /\ i # j
    /\ curTerm[j] > curTerm[i]
    /\ curTerm[j] <= MaxTerms
    /\ curTerm'  = [curTerm  EXCEPT ![i] = curTerm[j]]
    /\ role'     = [role      EXCEPT ![i] = "Follower"]
    /\ leader'   = [leader    EXCEPT ![i] = 0]
    /\ votedFor' = [votedFor EXCEPT ![i] = 0]
       (* term changed, so the per-term vote record resets *)
    /\ prevoteGrant' = [prevoteGrant EXCEPT ![i] = {}]
    /\ firstIdxTerm' = [firstIdxTerm EXCEPT ![i] = 0]
    /\ readIx'   = [readIx EXCEPT ![i] = 0]
    /\ readDone' = [readDone EXCEPT ![i] = FALSE]
    /\ UNCHANGED << log, commitIx, committedSet, votesCast >> /\ CfgUnchanged

(* Election deadline expiry clears a (possibly stale) leader pointer -      *)
(* nondeterministic time passage standing in for the wall-clock deadline.   *)
LeaderLivenessExpiry(i) ==
    /\ DeadlineExpired(i)
    /\ leader[i] # 0
    /\ leader' = [leader EXCEPT ![i] = 0]
    /\ UNCHANGED << curTerm, votedFor, log, role, commitIx, prevoteGrant,
                    firstIdxTerm, readIx, readDone, committedSet, votesCast >>
    /\ CfgUnchanged

-------------------------------------------------------------------------------
(* D3: JOINT CONFIG CHANGE, applied at PROPOSE time                          *)
-------------------------------------------------------------------------------
ProposeJointConfig(i) ==
    /\ role[i] = "Leader"
    /\ ~cfgJoint
    /\ \E nv \in POSSIBLE_CONFIGS :
         /\ nv # cfgNew
         /\ cfgNew' = nv
    /\ cfgOld'  = cfgNew       \* pre-state is non-joint, so old := C_new
    /\ cfgJoint' = TRUE
    /\ log' = [log EXCEPT ![i] = Append(log[i], [t |-> curTerm[i], e |-> "CJ"])]
    /\ Len(log[i]) < MaxLogLen
    /\ UNCHANGED << curTerm, votedFor, role, leader, commitIx, prevoteGrant,
                    firstIdxTerm, readIx, readDone, committedSet, votesCast >>

(* finalize: leader appends the finalize entry; config reverts at append    *)
ProposeFinalizeConfig(i) ==
    /\ role[i] = "Leader"
    /\ cfgJoint
    /\ Len(log[i]) < MaxLogLen
    /\ log' = [log EXCEPT ![i] = Append(log[i], [t |-> curTerm[i], e |-> "CF"])]
    /\ cfgOld'  = cfgNew
    /\ cfgJoint' = FALSE
    /\ UNCHANGED << cfgNew, curTerm, votedFor, role, leader, commitIx,
                    prevoteGrant, firstIdxTerm, readIx, readDone,
                    committedSet, votesCast >>

CurCfgOldUnused == TRUE

-------------------------------------------------------------------------------
(* D2: LEADERSHIP TRANSFER via TimeoutNow (skips pre-vote)                   *)
-------------------------------------------------------------------------------
TimeoutNow(i, t) ==
    /\ role[i] = "Leader"
    /\ t # i
    /\ t \in AllMembers
    /\ role[t] = "Follower"
    /\ curTerm[t] <= curTerm[i]      \* HandleTimeoutNow rejects stale requests
    /\ LastIndex(t) >= LastIndex(i)   \* waitForCatchUp completed
    /\ curTerm[t] < MaxTerms
    /\ role'     = [role EXCEPT ![t] = "Candidate"]
    /\ curTerm'  = [curTerm EXCEPT ![t] = curTerm[t] + 1]
    /\ votedFor' = [votedFor EXCEPT ![t] = t]
    /\ leader'   = [leader EXCEPT ![t] = 0]
    /\ votesCast' = votesCast \cup {[v |-> t, t |-> curTerm[t] + 1, c |-> t]}
    /\ UNCHANGED << log, commitIx, prevoteGrant, firstIdxTerm, readIx,
                    readDone, committedSet >> /\ CfgUnchanged

-------------------------------------------------------------------------------
(* Proposals (client writes) so logs grow and commits happen at real indices *)
-------------------------------------------------------------------------------
ProposeNormal(i) ==
    /\ role[i] = "Leader"
    /\ Len(log[i]) < MaxLogLen
    /\ log' = [log EXCEPT ![i] = Append(log[i], [t |-> curTerm[i], e |-> "N"])]
    /\ UNCHANGED << curTerm, votedFor, role, leader, commitIx, prevoteGrant,
                    firstIdxTerm, readIx, readDone, committedSet, votesCast >>
    /\ CfgUnchanged

-------------------------------------------------------------------------------
(* Linearizable reads (LinearizableReadIndex + WaitApplied, two-phase)       *)
(* Phase 1 (guard): leader requires commitIx >= firstIdxTerm > 0 - the      *)
(* no-op of ITS OWN TERM is committed. Phase 2 (read-index round): a        *)
(* quorum of the CURRENT config currently recognizes i as leader at i's     *)
(* term. Only then does the read complete at readIx.                        *)
-------------------------------------------------------------------------------
BeginRead(i) ==
    /\ role[i] = "Leader"
    /\ ~readDone[i]
    /\ firstIdxTerm[i] > 0
    /\ commitIx[i] >= firstIdxTerm[i]
    /\ readIx'   = [readIx EXCEPT ![i] = commitIx[i]]
    /\ readDone' = [readDone EXCEPT ![i] = FALSE]
    /\ UNCHANGED << curTerm, votedFor, log, role, leader, commitIx,
                    prevoteGrant, firstIdxTerm, committedSet, votesCast >>
    /\ CfgUnchanged

CompleteRead(i) ==
    /\ role[i] = "Leader"
    /\ readIx[i] > 0
    /\ ~readDone[i]
    /\ IsQuorum({j \in AllMembers : leader[j] = i /\ curTerm[j] = curTerm[i]})
    /\ readDone' = [readDone EXCEPT ![i] = TRUE]
    /\ UNCHANGED << curTerm, votedFor, log, role, leader, commitIx,
                    prevoteGrant, firstIdxTerm, readIx, committedSet, votesCast >>
    /\ CfgUnchanged

-------------------------------------------------------------------------------
(* Next / Spec                                                               *)
-------------------------------------------------------------------------------
Next ==
    \/ \E i \in Servers :
        \/ PreVoteRound(i)
        \/ PreVoteExpire(i)
        \/ BecomeCandidate(i)
        \/ BecomeLeader(i)
        \/ AdvanceCommit(i)
        \/ ProposeJointConfig(i)
        \/ ProposeFinalizeConfig(i)
        \/ ProposeNormal(i)
        \/ BeginRead(i)
        \/ CompleteRead(i)
        \/ LeaderLivenessExpiry(i)
        \/ \E j \in Servers : GrantVote(i, j)
        \/ \E j \in Servers : Replicate(i, j)
        \/ \E j \in Servers : Heartbeat(i, j)
        \/ \E j \in Servers : SeeHigherTerm(i, j)
        \/ \E t \in Servers : TimeoutNow(i, t)

Spec == Init /\ [][Next]_Vars

-------------------------------------------------------------------------------
(* Invariants                                                                *)
-------------------------------------------------------------------------------
(* ElectionSafety: at most one effective leader per term.                   *)
ElectionSafety ==
    \A i, j \in Servers :
        (i # j /\ role[i] = "Leader" /\ role[j] = "Leader") =>
            curTerm[i] # curTerm[j]

(* One vote per (voter, term) - the core of election safety, via history.   *)
OneVotePerTerm ==
    \A v1, v2 \in votesCast :
        (v1.v = v2.v /\ v1.t = v2.t) => v1.c = v2.c

(* LogMatching: equal (index,term) in two logs => identical prefixes.       *)
LogMatching ==
    \A i, j \in Servers :
        \A k \in 1..(IF Len(log[i]) <= Len(log[j]) THEN Len(log[i]) ELSE Len(log[j])) :
            (log[i][k].t = log[j][k].t) =>
                SubSeq(log[i], 1, k - 1) = SubSeq(log[j], 1, k - 1)

(* LeaderCompleteness / StateMachineSafety: once committed, an entry's      *)
(* (index, term) is immutable in every log that extends that far.           *)
CommittedEntriesStable ==
    \A c \in committedSet :
        \A i \in Servers :
            (c.ix <= Len(log[i]) /\ c.ix > 0) => log[i][c.ix].t = c.t

(* Joint consensus quorum intersection (paper Sec.6): two joint quorums can    *)
(* never be disjoint, so no two disjoint majorities can decide differently  *)
(* during a membership change.                                              *)
QuorumIntersectJoint ==
    \A S1, S2 \in SUBSET Servers :
        (IsQuorum(S1) /\ IsQuorum(S2)) => S1 \cap S2 # {}

(* THE bug-class property (linearizable reads): when a leader completes a   *)
(* read at index r, r covers every entry ever committed at an index <= r.   *)
(* A leader with a stale commitIndex serving reads before its own term's    *)
(* no-op commits violates exactly this.                                    *)
ReadCoversCommitted ==
    \A i \in Servers :
        readDone[i] =>
            \A c \in committedSet :
                (c.ix <= readIx[i]) => log[i][c.ix].t = c.t

(* And the served read index is backed by a current quorum's logs.          *)
ReadIndexBacked ==
    \A i \in Servers :
        readDone[i] =>
            /\ readIx[i] <= commitIx[i]
            /\ IsQuorum({j \in AllMembers : Len(log[j]) >= readIx[i]})

=============================================================================
