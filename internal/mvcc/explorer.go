package mvcc

import (
	"bytes"
	"encoding/base64"
	"errors"
	"sort"
	"strings"
	"time"

	"kvstore/internal/explorer"
	"kvstore/internal/hlc"
)

var (
	ErrVersionNotFound = errors.New("mvcc: requested version not found")
)

// InspectKeyOptions controls read-only exact-key inspection.
type InspectKeyOptions struct {
	Key             string
	AsOf            hlc.Timestamp
	NowNs           int64
	IncludeHistory  bool
	IncludeValue    bool
	IncludeFull     bool
	MaxVersions     int
	MaxPreviewBytes int
	ShardID         string
	TopologyVersion uint64
	Consistency     explorer.ConsistencyMode
	ReadIndex       uint64
	AppliedIndex    uint64
	Term            uint64
}

// KeyQueryOptions controls bounded read-only prefix/range key queries.
type KeyQueryOptions struct {
	Prefix            string
	StartKey          string
	EndKey            string
	IncludeStart      bool
	IncludeEnd        bool
	AfterKey          string
	Limit             int
	MaxScanKeys       int
	MaxPreviewBytes   int
	IncludeTombstones bool
	IncludeExpired    bool
	AsOf              hlc.Timestamp
	NowNs             int64
	ShardID           string
	TopologyVersion   uint64
	Consistency       explorer.ConsistencyMode
}

func effectiveClockNs(asOf hlc.Timestamp, nowNs int64) int64 {
	if nowNs > 0 {
		return nowNs
	}
	if !asOf.IsZero() && asOf.Physical > 0 {
		return asOf.Physical
	}
	return time.Now().UnixNano()
}

// EvalTTL computes read-only TTL classification for a committed version.
func EvalTTL(v Version, checkNs int64) explorer.TTLMetadata {
	if v.Deleted {
		return explorer.TTLMetadata{
			HasTTL:               v.ExpiresAtNs > 0,
			State:                explorer.TTLTombstone,
			ExpiresAtNs:          v.ExpiresAtNs,
			VisibleToNormalReads: false,
		}
	}
	if v.ExpiresAtNs <= 0 {
		return explorer.TTLMetadata{
			HasTTL:               false,
			State:                explorer.TTLNone,
			VisibleToNormalReads: true,
		}
	}
	expired := checkNs >= v.ExpiresAtNs
	var remMS int64
	if !expired {
		remMS = (v.ExpiresAtNs - checkNs) / int64(time.Millisecond)
		if remMS == 0 && v.ExpiresAtNs > checkNs {
			remMS = 1
		}
	}
	state := explorer.TTLActive
	if expired {
		state = explorer.TTLExpiredPendingCleanup
	}
	return explorer.TTLMetadata{
		HasTTL:                true,
		State:                 state,
		ExpiresAtNs:           v.ExpiresAtNs,
		ExpiresAt:             time.Unix(0, v.ExpiresAtNs).UTC().Format(time.RFC3339Nano),
		RemainingMS:           remMS,
		Expired:               expired,
		ExpiredPendingCleanup: expired,
		VisibleToNormalReads:  !expired,
	}
}

func summarizeVersion(v Version, currentVisible bool, checkNs int64, maxPreview int, includeFull bool) explorer.VersionSummary {
	var raw []byte
	if !v.Deleted && len(v.Value) > 0 {
		raw = append([]byte(nil), v.Value...)
	}
	return explorer.VersionSummary{
		VersionID:      explorer.FormatVersionID(v.Ts),
		CommitTs:       v.Ts,
		CommitTsText:   v.Ts.String(),
		TxnID:          v.TxnID,
		Deleted:        v.Deleted,
		CurrentVisible: currentVisible,
		Value:          explorer.RenderValue(raw, maxPreview, includeFull),
		TTL:            EvalTTL(v, checkNs),
	}
}

func visibleVersionIndexLocked(versions []Version, asOf hlc.Timestamp) int {
	if len(versions) == 0 {
		return -1
	}
	if asOf.IsZero() {
		return len(versions) - 1
	}
	for i := len(versions) - 1; i >= 0; i-- {
		if versions[i].Ts.LessEq(asOf) {
			return i
		}
	}
	return -1
}

// InspectKey returns a read-only snapshot of exact key value, MVCC history, and TTL status.
func (s *Store) InspectKey(opts InspectKeyOptions) explorer.KeyInspection {
	if opts.MaxVersions <= 0 {
		opts.MaxVersions = explorer.DefaultHistoryLimit
	}
	if opts.MaxVersions > explorer.MaxHistoryLimit {
		opts.MaxVersions = explorer.MaxHistoryLimit
	}
	if opts.Consistency == "" {
		opts.Consistency = explorer.ConsistencyLocal
	}
	checkNs := effectiveClockNs(opts.AsOf, opts.NowNs)

	s.mu.RLock()
	defer s.mu.RUnlock()

	versions := s.data[opts.Key]
	gcCollected := s.gcCollected
	_, hasPendingIntent := s.keyLocks[opts.Key]
	fencedBy, _ := s.isKeyFencedLocked(opts.Key)

	meta := explorer.KeyMetadata{
		Key:                  opts.Key,
		KeyBase64:            base64.StdEncoding.EncodeToString([]byte(opts.Key)),
		Status:               explorer.StatusMissing,
		ShardID:              opts.ShardID,
		TopologyVersion:      opts.TopologyVersion,
		Consistency:          opts.Consistency,
		ReadIndex:            opts.ReadIndex,
		AppliedIndex:         opts.AppliedIndex,
		Term:                 opts.Term,
		AsOf:                 opts.AsOf,
		Encoding:             explorer.EncodingEmpty,
		TTL:                  explorer.TTLMetadata{State: explorer.TTLNone},
		RetainedVersionCount: len(versions),
		GCCollectedTotal:     gcCollected,
		HasPendingIntent:     hasPendingIntent,
		FencedByMigration:    fencedBy,
	}
	if !opts.AsOf.IsZero() {
		meta.AsOfText = opts.AsOf.String()
	}

	idx := visibleVersionIndexLocked(versions, opts.AsOf)
	if idx < 0 {
		if gcCollected > 0 {
			meta.HistoryMayBeCompacted = true
		}
		return explorer.KeyInspection{KeyMetadata: meta}
	}

	cur := versions[idx]
	meta.CurrentVersionID = explorer.FormatVersionID(cur.Ts)
	meta.CommitTs = cur.Ts
	meta.CommitTsText = cur.Ts.String()
	meta.TxnID = cur.TxnID
	meta.TTL = EvalTTL(cur, checkNs)

	var renderedValue *explorer.RenderedValue
	if cur.Deleted {
		meta.Status = explorer.StatusTombstone
		meta.Exists = false
		rv := explorer.RenderValue(nil, opts.MaxPreviewBytes, false)
		if opts.IncludeValue {
			renderedValue = &rv
		}
	} else if meta.TTL.Expired {
		meta.Status = explorer.StatusExpired
		meta.Exists = false
		rv := explorer.RenderValue(cur.Value, opts.MaxPreviewBytes, opts.IncludeFull)
		meta.ByteLength = rv.ByteLength
		meta.ChecksumSHA256 = rv.ChecksumSHA256
		meta.Encoding = rv.Encoding
		if opts.IncludeValue {
			renderedValue = &rv
		}
	} else {
		meta.Status = explorer.StatusPresent
		meta.Exists = true
		rv := explorer.RenderValue(cur.Value, opts.MaxPreviewBytes, opts.IncludeFull)
		meta.ByteLength = rv.ByteLength
		meta.ChecksumSHA256 = rv.ChecksumSHA256
		meta.Encoding = rv.Encoding
		if opts.IncludeValue {
			renderedValue = &rv
		}
	}

	var history []explorer.VersionSummary
	if opts.IncludeHistory && len(versions) > 0 {
		limit := opts.MaxVersions
		if limit > len(versions) {
			limit = len(versions)
		}
		history = make([]explorer.VersionSummary, 0, limit)
		for i := len(versions) - 1; i >= 0 && len(history) < limit; i-- {
			isCur := i == idx && !cur.Deleted && !meta.TTL.Expired
			history = append(history, summarizeVersion(versions[i], isCur, checkNs, opts.MaxPreviewBytes, false))
		}
		if len(versions) > limit {
			meta.HistoryMayBeCompacted = true
		}
	}
	if gcCollected > 0 {
		meta.HistoryMayBeCompacted = true
	}

	out := explorer.KeyInspection{
		KeyMetadata: meta,
		Value:       renderedValue,
		Versions:    history,
	}
	if meta.HistoryMayBeCompacted {
		out.Note = "Older historical MVCC versions may have been compacted by background garbage collection or truncated by query limits."
	}
	return out
}

// InspectKeyVersion returns one specific committed version of a key without mutating MVCC state.
func (s *Store) InspectKeyVersion(key string, versionTs hlc.Timestamp, maxPreview int, includeFull bool, nowNs int64) (explorer.VersionSummary, bool) {
	checkNs := effectiveClockNs(hlc.Zero, nowNs)
	s.mu.RLock()
	defer s.mu.RUnlock()

	versions := s.data[key]
	if len(versions) == 0 {
		return explorer.VersionSummary{}, false
	}
	latestIdx := len(versions) - 1
	for i := len(versions) - 1; i >= 0; i-- {
		if versions[i].Ts.Equal(versionTs) {
			curTTL := EvalTTL(versions[i], checkNs)
			isCur := i == latestIdx && !versions[i].Deleted && !curTTL.Expired
			return summarizeVersion(versions[i], isCur, checkNs, maxPreview, includeFull), true
		}
	}
	return explorer.VersionSummary{}, false
}

// CompareKeyVersions compares two retained committed versions of key.
func (s *Store) CompareKeyVersions(key string, leftTs, rightTs hlc.Timestamp, maxPreview int, nowNs int64) (explorer.VersionComparison, error) {
	checkNs := effectiveClockNs(hlc.Zero, nowNs)
	s.mu.RLock()
	defer s.mu.RUnlock()

	versions := s.data[key]
	latestIdx := len(versions) - 1
	var leftVer, rightVer *Version
	var leftCur, rightCur bool
	for i := range versions {
		v := &versions[i]
		ttl := EvalTTL(*v, checkNs)
		isCur := i == latestIdx && !v.Deleted && !ttl.Expired
		if v.Ts.Equal(leftTs) {
			leftVer = v
			leftCur = isCur
		}
		if v.Ts.Equal(rightTs) {
			rightVer = v
			rightCur = isCur
		}
	}
	if leftVer == nil || rightVer == nil {
		return explorer.VersionComparison{}, ErrVersionNotFound
	}
	leftSum := summarizeVersion(*leftVer, leftCur, checkNs, maxPreview, true)
	rightSum := summarizeVersion(*rightVer, rightCur, checkNs, maxPreview, true)
	return explorer.VersionComparison{
		Key:              key,
		Left:             leftSum,
		Right:            rightSum,
		IdenticalBytes:   leftVer.Deleted == rightVer.Deleted && bytes.Equal(leftVer.Value, rightVer.Value),
		SameDeletionFlag: leftVer.Deleted == rightVer.Deleted,
		SameTTL:          leftVer.ExpiresAtNs == rightVer.ExpiresAtNs,
		ByteDelta:        rightSum.Value.ByteLength - leftSum.Value.ByteLength,
	}, nil
}

func matchesKeyFilter(k string, opts KeyQueryOptions) bool {
	if opts.Prefix != "" && !strings.HasPrefix(k, opts.Prefix) {
		return false
	}
	if opts.StartKey != "" {
		if opts.IncludeStart {
			if k < opts.StartKey {
				return false
			}
		} else if k <= opts.StartKey {
			return false
		}
	}
	if opts.EndKey != "" {
		if opts.IncludeEnd {
			if k > opts.EndKey {
				return false
			}
		} else if k >= opts.EndKey {
			return false
		}
	}
	if opts.AfterKey != "" && k <= opts.AfterKey {
		return false
	}
	return true
}

// QueryKeys executes a bounded prefix/range scan without returning unbounded values in memory.
func (s *Store) QueryKeys(opts KeyQueryOptions) explorer.KeyListResult {
	limit := opts.Limit
	if limit <= 0 {
		limit = explorer.DefaultPageSize
	}
	if limit > explorer.MaxPageSize {
		limit = explorer.MaxPageSize
	}
	scanCap := opts.MaxScanKeys
	if scanCap <= 0 {
		scanCap = explorer.DefaultScanCapKeys
	}
	if opts.Consistency == "" {
		opts.Consistency = explorer.ConsistencyLocal
	}
	checkNs := effectiveClockNs(opts.AsOf, opts.NowNs)

	s.mu.RLock()
	matchedKeys := make([]string, 0, minInt(len(s.data), scanCap))
	keysScanned := 0
	truncatedScan := false
	for k := range s.data {
		keysScanned++
		if keysScanned > scanCap {
			truncatedScan = true
			break
		}
		if matchesKeyFilter(k, opts) {
			matchedKeys = append(matchedKeys, k)
		}
	}
	sort.Strings(matchedKeys)

	items := make([]explorer.KeyListItem, 0, limit)
	hasMore := false
	for _, k := range matchedKeys {
		versions := s.data[k]
		idx := visibleVersionIndexLocked(versions, opts.AsOf)
		if idx < 0 {
			continue
		}
		v := versions[idx]
		ttl := EvalTTL(v, checkNs)

		var status explorer.KeyStatus
		switch {
		case v.Deleted:
			if !opts.IncludeTombstones {
				continue
			}
			status = explorer.StatusTombstone
		case ttl.Expired:
			if !opts.IncludeExpired {
				continue
			}
			status = explorer.StatusExpired
		default:
			status = explorer.StatusPresent
		}

		if len(items) >= limit {
			hasMore = true
			break
		}

		var raw []byte
		if !v.Deleted && len(v.Value) > 0 {
			raw = append([]byte(nil), v.Value...)
		}
		items = append(items, explorer.KeyListItem{
			Key:          k,
			KeyBase64:    base64.StdEncoding.EncodeToString([]byte(k)),
			ShardID:      opts.ShardID,
			Status:       status,
			VersionID:    explorer.FormatVersionID(v.Ts),
			CommitTs:     v.Ts,
			CommitTsText: v.Ts.String(),
			TxnID:        v.TxnID,
			Value:        explorer.RenderValue(raw, opts.MaxPreviewBytes, false),
			TTL:          ttl,
			VersionCount: len(versions),
		})
	}
	s.mu.RUnlock()

	cursorModel := "best_effort_live_scan"
	switch opts.Consistency {
	case explorer.ConsistencyLinearizable:
		cursorModel = "topology_bound_linearizable_key_cursor"
	case explorer.ConsistencySnapshot:
		cursorModel = "mvcc_snapshot_timestamp_cursor"
	}

	res := explorer.KeyListResult{
		Items:              items,
		Prefix:             opts.Prefix,
		StartKey:           opts.StartKey,
		EndKey:             opts.EndKey,
		IncludeStart:       opts.IncludeStart,
		IncludeEnd:         opts.IncludeEnd,
		Limit:              limit,
		Returned:           len(items),
		KeysScanned:        keysScanned,
		HasMore:            hasMore,
		CursorModel:        cursorModel,
		Consistency:        opts.Consistency,
		TopologyVersion:    opts.TopologyVersion,
		AsOf:               opts.AsOf,
		TruncatedByScanCap: truncatedScan,
	}
	if !opts.AsOf.IsZero() {
		res.AsOfText = opts.AsOf.String()
	}
	if truncatedScan {
		res.Warnings = append(res.Warnings, "scan hit configured max_scan_keys safety cap; refine prefix or range bounds for exhaustive results")
	}
	return res
}

// ShardStatistics summarizes storage counts, sizes, and expiration totals under RLock.
func (s *Store) ShardStatistics(nowNs int64) explorer.ShardStatistics {
	checkNs := effectiveClockNs(hlc.Zero, nowNs)
	s.mu.RLock()
	defer s.mu.RUnlock()

	var stats explorer.ShardStatistics
	stats.KeyCount = len(s.data)
	stats.PendingIntents = len(s.intents)
	stats.AppliedTxnsCount = len(s.appliedTxns)
	stats.GCCollectedTotal = s.gcCollected

	var maxTs hlc.Timestamp
	for _, versions := range s.data {
		stats.VersionCount += len(versions)
		for _, v := range versions {
			stats.TotalValueBytes += int64(len(v.Value))
			if maxTs.Less(v.Ts) {
				maxTs = v.Ts
			}
		}
		if len(versions) > 0 {
			latest := versions[len(versions)-1]
			switch {
			case latest.Deleted:
				stats.TombstoneKeyCount++
			case latest.ExpiresAtNs > 0 && checkNs >= latest.ExpiresAtNs:
				stats.ExpiredPendingCount++
			default:
				stats.LiveKeyCount++
			}
		}
	}
	stats.MaxCommittedTs = maxTs
	if !maxTs.IsZero() {
		stats.MaxCommittedTsText = maxTs.String()
	}
	return stats
}

// ParticipantPendingTxns returns sanitized participant-side 2PC intent metadata (never exposing key names or values).
func (s *Store) ParticipantPendingTxns() []explorer.TransactionInspection {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]explorer.TransactionInspection, 0, len(s.intents))
	for _, in := range s.intents {
		out = append(out, explorer.TransactionInspection{
			TxnID:                in.TxnID,
			State:                "prepared",
			Source:               "shard_participant_only",
			CoordinatorAvailable: false,
			IntentKeyCount:       len(in.Writes),
			BeginTsText:          in.BeginTs.String(),
			Note:                 "Participant holds prepared intent lock; query gateway coordinator for global decision state.",
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TxnID < out[j].TxnID })
	return out
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
