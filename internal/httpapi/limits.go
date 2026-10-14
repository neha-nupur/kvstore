package httpapi

import "strconv"

// Request-size caps for the HTTP surface. These exist because every JSON
// decode in this package used to read an unbounded r.Body — a single
// oversized request could balloon node memory — and because keys/values
// flow into the raft log and every follower's memory, so a cap at the
// HTTP edge is also a consensus-log hygiene cap.
const (
	// maxKeyBytes caps the key in the URL path for every /api/v1/kv op.
	maxKeyBytes = 256
	// maxValueBytes caps a single stored value (KV put, txn op, and the
	// AI plan executor shares the same ceiling).
	maxValueBytes = 64 << 10 // 64 KiB
	// maxKVBodyBytes caps the raw JSON body of a single KV put.
	maxKVBodyBytes = 1 << 20 // 1 MiB
	// maxTxnBodyBytes caps the raw JSON body of a txn request.
	maxTxnBodyBytes = 4 << 20 // 4 MiB
	// maxTxnOps caps the number of ops in one txn.
	maxTxnOps = 128
	// maxAIQueryText caps the natural-language query text sent to the AI
	// engine (rule engine or LLM backend alike).
	maxAIQueryText = 8 << 10 // 8 KiB
	// maxListLimit clamps every user-supplied list size (keys limit,
	// insights n, forecast horizon).
	maxListLimit = 1000
)

// clampLimit parses a user-supplied limit parameter, falling back to
// def for absent/invalid values and clamping to [1, maxListLimit].
func clampLimit(raw string, def int) int {
	n := def
	if raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
			n = parsed
		}
	}
	if n > maxListLimit {
		return maxListLimit
	}
	return n
}
