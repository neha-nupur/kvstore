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
----- MODULE t2 -----
VARIABLE x
Init == x = 0
Next == x' = x
=====
