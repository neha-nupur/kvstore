----- MODULE raftkv -----
EXTENDS Naturals, Sequences, FiniteSets, TLC
CONSTANTS NNodes, MaxLogLen, MaxTerms, POSSIBLE_CONFIGS
Servers == 1..NNodes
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
VARIABLE xl
St == TRUE
Next == xl' = xl
=====
