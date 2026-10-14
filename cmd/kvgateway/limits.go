package main

// Request-size caps for the gateway's HTTP surface, mirroring
// internal/httpapi's limits.go: keys/values flow into shard raft logs, so
// a cap at the gateway edge is also consensus-log hygiene. The limits are
// deliberately the same numbers as the per-node server so a request that
// passes the gateway can't be rejected (or silently re-buffered) at the
// shard behind it for size reasons.
const (
	maxKeyBytes     = 256
	maxValueBytes   = 64 << 10 // 64 KiB
	maxKVBodyBytes  = 1 << 20  // 1 MiB
	maxTxnBodyBytes = 4 << 20  // 4 MiB
	maxTxnOps       = 128
)
