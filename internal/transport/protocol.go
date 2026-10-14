package transport

import "kvstore/internal/raft"

type ClientOpKind byte

const (
	OpGet ClientOpKind = iota
	OpPut
	OpDelete
	OpTxn
	OpStatus
	// OpPrepareTxn, OpCommitPreparedTxn, and OpAbortPreparedTxn are the
	// three RPCs a cross-shard transaction coordinator (cmd/kvgateway)
	// uses to drive two-phase commit against each shard it touches. A
	// kvnode receiving these behaves purely as a 2PC participant — it has
	// no idea whether the transaction spans other shards, only that it
	// must hold (or release) a lock on the given keys until told the
	// outcome. See internal/mvcc's Intent/PrepareTxn doc comments and
	// cmd/kvgateway's coordinator for the full protocol.
	OpPrepareTxn
	OpCommitPreparedTxn
	OpAbortPreparedTxn
)

type KVOp struct {
	Kind  ClientOpKind
	Key   string
	Value []byte
}

type ClientRequest struct {
	Op    ClientOpKind
	Key   string
	Value []byte
	Ops   []KVOp

	// TxnID identifies a cross-shard transaction for OpPrepareTxn,
	// OpCommitPreparedTxn, and OpAbortPreparedTxn. It is opaque to the
	// shard — the coordinator is responsible for generating one globally
	// unique ID per distributed transaction and using it consistently
	// across every shard and every phase.
	TxnID uint64
}

type ClientReply struct {
	Value      []byte
	Found      bool
	CommitTs   string
	LeaderHint string
	NotLeader  bool
	Err        string
	StatusText string

	// Prepared and ConflictKeys carry OpPrepareTxn's vote: Prepared=true
	// means this shard has locked every key in the request's Ops on the
	// coordinator's behalf; Prepared=false means it hasn't (and never
	// will, for this txnID) and ConflictKeys names why.
	Prepared     bool
	ConflictKeys []string
}

type Envelope struct {
	Kind            byte
	RequestVote     *raft.RequestVoteArgs
	AppendEntries   *raft.AppendEntriesArgs
	InstallSnapshot *raft.InstallSnapshotArgs
	TimeoutNow      *raft.TimeoutNowArgs
	ClientRequest   *ClientRequest
}

const (
	KindRequestVote byte = iota
	KindAppendEntries
	KindInstallSnapshot
	KindClientRequest
	KindTimeoutNow
)

type EnvelopeReply struct {
	RequestVoteReply     *raft.RequestVoteReply
	AppendEntriesReply   *raft.AppendEntriesReply
	InstallSnapshotReply *raft.InstallSnapshotReply
	TimeoutNowReply      *raft.TimeoutNowReply
	ClientReply          *ClientReply
	Err                  string
}
