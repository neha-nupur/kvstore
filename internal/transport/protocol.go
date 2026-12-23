package transport

import (
	"kvstore/internal/explorer"
	"kvstore/internal/hlc"
	"kvstore/internal/raft"
)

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
	OpExplore
)

type KVOp struct {
	Kind        ClientOpKind
	Key         string
	Value       []byte
	ExpiresAtNs int64
}

type ExploreKind string

const (
	ExploreInspectKey      ExploreKind = "inspect_key"
	ExploreQueryKeys       ExploreKind = "query_keys"
	ExploreKeyVersion      ExploreKind = "key_version"
	ExploreCompareVersions ExploreKind = "compare_versions"
	ExploreShardStats      ExploreKind = "shard_stats"
	ExploreParticipantTxns ExploreKind = "participant_txns"
)

type ExploreRequest struct {
	Kind              ExploreKind
	Key               string
	Consistency       explorer.ConsistencyMode
	AsOf              hlc.Timestamp
	IncludeHistory    bool
	IncludeValue      bool
	IncludeFull       bool
	MaxVersions       int
	MaxPreviewBytes   int
	Prefix            string
	StartKey          string
	EndKey            string
	IncludeStart      bool
	IncludeEnd        bool
	AfterKey          string
	Limit             int
	MaxScanKeys       int
	IncludeTombstones bool
	IncludeExpired    bool
	VersionID         string
	CompareLeftID     string
	CompareRightID    string
	ShardID           string
	TopologyVersion   uint64
}

type ExploreReply struct {
	Inspection  *explorer.KeyInspection       `json:"inspection,omitempty"`
	KeyList     *explorer.KeyListResult       `json:"key_list,omitempty"`
	Version     *explorer.VersionSummary      `json:"version,omitempty"`
	Comparison  *explorer.VersionComparison   `json:"comparison,omitempty"`
	Stats       *explorer.ShardStatistics     `json:"stats,omitempty"`
	Txns        []explorer.TransactionInspection `json:"txns,omitempty"`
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

	// ExpiresAtNs optionally sets a deterministic Unix-nanosecond expiration
	// timestamp for OpPut writes.
	ExpiresAtNs int64

	// Explore carries read-only Data Explorer queries for OpExplore.
	Explore *ExploreRequest

	// HLC optionally carries the sender's Hybrid Logical Clock timestamp for
	// cross-node causal ordering. Zero indicates a legacy/unstamped sender.
	HLC hlc.Timestamp
}

type ShardMemberSummary struct {
	NodeID uint64
	Addr   string
	Role   string // "voter" | "old_voter" | "learner"
}

type ShardStatusSummary struct {
	NodeID    uint64
	Role      string
	Term      uint64
	Leader    uint64
	HasLeader bool
	Joint     bool
	Voters    []ShardMemberSummary
	OldVoters []ShardMemberSummary
	Learners  []ShardMemberSummary
}

type ClientReply struct {
	Value      []byte
	Found      bool
	CommitTs   string
	LeaderHint string
	NotLeader  bool
	Err        string
	StatusText string
	StatusInfo *ShardStatusSummary

	// Prepared and ConflictKeys carry OpPrepareTxn's vote: Prepared=true
	// means this shard has locked every key in the request's Ops on the
	// coordinator's behalf; Prepared=false means it hasn't (and never
	// will, for this txnID) and ConflictKeys names why.
	Prepared     bool
	ConflictKeys []string

	// Explore carries structured read-only Data Explorer results for OpExplore.
	Explore *ExploreReply

	// HLC carries the responder's causal timestamp after executing/observing
	// the request so callers advance their local clock accordingly.
	HLC hlc.Timestamp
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
