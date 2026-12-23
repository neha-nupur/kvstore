package raft

import (
	"context"

	"kvstore/internal/hlc"
)

type RequestVoteArgs struct {
	Term         uint64
	CandidateID  NodeID
	LastLogIndex uint64
	LastLogTerm  uint64
	PreVote      bool
}

type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     NodeID
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []LogEntry
	LeaderCommit uint64
	HLC          hlc.Timestamp
}

type AppendEntriesReply struct {
	Term          uint64
	Success       bool
	ConflictIndex uint64
	ConflictTerm  uint64
	MatchIndex    uint64
	HLC           hlc.Timestamp
}

type InstallSnapshotArgs struct {
	Term              uint64
	LeaderID          NodeID
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Configuration     Configuration
	Data              []byte
}

type InstallSnapshotReply struct {
	Term    uint64
	Success bool
}

// TimeoutNowArgs asks the recipient to stop waiting out its normal
// randomized election timeout and start an election immediately. It's only
// ever sent by a current leader that has verified the recipient's log is
// fully caught up, as part of TransferLeadership — see transfer.go.
type TimeoutNowArgs struct {
	Term uint64 // the sender's term at the moment of sending, for staleness checks
}

type TimeoutNowReply struct {
	Accepted bool
}

type Transport interface {
	RequestVote(ctx context.Context, target NodeID, addr string, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, target NodeID, addr string, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	InstallSnapshot(ctx context.Context, target NodeID, addr string, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
	TimeoutNow(ctx context.Context, target NodeID, addr string, args *TimeoutNowArgs) (*TimeoutNowReply, error)
}
