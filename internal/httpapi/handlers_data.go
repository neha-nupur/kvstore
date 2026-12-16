package httpapi

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"kvstore/internal/dpauth"
	"kvstore/internal/explorer"
	"kvstore/internal/hlc"
	"kvstore/internal/mvcc"
	"kvstore/internal/transport"
)

const (
	dataOpTimeout              = 5 * time.Second
	defaultDataRateLimitPerMin = 240
)

type exploreClientBackend interface {
	InspectKey(ctx context.Context, req transport.ExploreRequest) (*explorer.KeyInspection, error)
	QueryKeys(ctx context.Context, req transport.ExploreRequest) (*explorer.KeyListResult, error)
	InspectKeyVersion(ctx context.Context, req transport.ExploreRequest) (*explorer.VersionSummary, error)
	CompareKeyVersions(ctx context.Context, req transport.ExploreRequest) (*explorer.VersionComparison, error)
	ShardStats(ctx context.Context, shardID string) (*explorer.ShardStatistics, error)
	ParticipantTxns(ctx context.Context) ([]explorer.TransactionInspection, error)
}

type dataRateBucket struct {
	count int
	reset time.Time
}

type dataRateLimiter struct {
	mu     sync.Mutex
	max    int
	window time.Duration
	hits   map[string]*dataRateBucket
}

func newDataRateLimiter(max int, window time.Duration) *dataRateLimiter {
	if max <= 0 {
		max = defaultDataRateLimitPerMin
	}
	if window <= 0 {
		window = time.Minute
	}
	return &dataRateLimiter{
		max:    max,
		window: window,
		hits:   make(map[string]*dataRateBucket),
	}
}

func (l *dataRateLimiter) Allow(key string) bool {
	if l == nil {
		return true
	}
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.hits) > 4096 {
		for k, b := range l.hits {
			if now.After(b.reset) {
				delete(l.hits, k)
			}
		}
	}
	b, ok := l.hits[key]
	if !ok || now.After(b.reset) {
		l.hits[key] = &dataRateBucket{count: 1, reset: now.Add(l.window)}
		return true
	}
	if b.count >= l.max {
		return false
	}
	b.count++
	return true
}

func deriveDataCursorKey(secret string) string {
	s := strings.TrimSpace(secret)
	if s == "" {
		var buf [32]byte
		_, _ = rand.Read(buf[:])
		return hex.EncodeToString(buf[:])
	}
	sum := sha256.Sum256([]byte("kvstore-httpapi-cursor-key-v1:" + s))
	return hex.EncodeToString(sum[:])
}

func remoteHost(remoteAddr string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err == nil {
		return host
	}
	return remoteAddr
}

func parseExplorerConsistency(raw string) (explorer.ConsistencyMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", string(explorer.ConsistencyLinearizable):
		return explorer.ConsistencyLinearizable, nil
	case string(explorer.ConsistencySnapshot):
		return explorer.ConsistencySnapshot, nil
	case string(explorer.ConsistencyLocal):
		return explorer.ConsistencyLocal, nil
	case string(explorer.ConsistencyHistorical):
		return explorer.ConsistencyHistorical, nil
	default:
		return "", fmt.Errorf("unsupported consistency mode %q", raw)
	}
}

func parseBoolParam(raw string, def bool) bool {
	s := strings.TrimSpace(raw)
	if s == "" {
		return def
	}
	b, err := strconv.ParseBool(s)
	if err != nil {
		return def
	}
	return b
}

func parseBoundedInt(raw string, def, max int) int {
	if strings.TrimSpace(raw) == "" {
		return def
	}
	v, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || v <= 0 {
		return def
	}
	if max > 0 && v > max {
		return max
	}
	return v
}

func extractExplorerKey(r *http.Request, pathSuffix string) (string, error) {
	if b64 := strings.TrimSpace(r.URL.Query().Get("key_b64")); b64 != "" {
		raw, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			raw, err = base64.RawURLEncoding.DecodeString(b64)
			if err != nil {
				return "", fmt.Errorf("invalid base64 key encoding")
			}
		}
		if len(raw) > maxKeyBytes {
			return "", fmt.Errorf("key is %d bytes, cap is %d", len(raw), maxKeyBytes)
		}
		return string(raw), nil
	}
	if qk := r.URL.Query().Get("key"); qk != "" || r.URL.Query().Has("key") {
		if len(qk) > maxKeyBytes {
			return "", fmt.Errorf("key is %d bytes, cap is %d", len(qk), maxKeyBytes)
		}
		return qk, nil
	}
	if len(pathSuffix) > maxKeyBytes {
		return "", fmt.Errorf("key is %d bytes, cap is %d", len(pathSuffix), maxKeyBytes)
	}
	return pathSuffix, nil
}

func (s *Server) handleDataRouter(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeJSONError(w, http.StatusMethodNotAllowed, "data explorer endpoints are strictly read-only (GET)")
		return
	}
	if !s.dataLimiter.Allow(remoteHost(r.RemoteAddr)) {
		s.cfg.Metrics.Counter("explorer_rate_limit_rejections_total").Inc()
		writeJSONError(w, http.StatusTooManyRequests, "data explorer rate limit exceeded")
		return
	}

	s.cfg.Metrics.Counter("explorer_requests_total").Inc()
	stopTimer := s.cfg.Metrics.Histogram("explorer_latency_ms").StartTimer()
	defer stopTimer()

	rel := strings.TrimPrefix(r.URL.Path, "/api/v1/data/")
	switch {
	case rel == "keys":
		if !s.authorizeClientRequest(w, r, dpauth.ScopeDataKeysList) {
			return
		}
		s.handleDataListKeys(w, r)
	case rel == "key":
		if !s.authorizeClientRequest(w, r, dpauth.ScopeDataRead) {
			return
		}
		k, err := extractExplorerKey(r, "")
		if err != nil || (!r.URL.Query().Has("key") && !r.URL.Query().Has("key_b64")) {
			if err != nil {
				writeJSONError(w, http.StatusBadRequest, err.Error())
				return
			}
			writeJSONError(w, http.StatusBadRequest, "missing key or key_b64 query parameter")
			return
		}
		s.handleDataInspectKey(w, r, k)
	case rel == "versions":
		if !s.authorizeClientRequest(w, r, dpauth.ScopeDataHistoryRead) {
			return
		}
		k, err := extractExplorerKey(r, "")
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		s.handleDataKeyHistory(w, r, k)
	case rel == "version":
		if !s.authorizeClientRequest(w, r, dpauth.ScopeDataHistoryRead) {
			return
		}
		k, err := extractExplorerKey(r, "")
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		s.handleDataKeyVersion(w, r, k, strings.TrimSpace(r.URL.Query().Get("version_id")))
	case rel == "compare":
		if !s.authorizeClientRequest(w, r, dpauth.ScopeDataHistoryRead) {
			return
		}
		k, err := extractExplorerKey(r, "")
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		s.handleDataCompareVersions(w, r, k)
	case rel == "metadata":
		if !s.authorizeClientRequest(w, r, dpauth.ScopeDataMetadataRead) {
			return
		}
		k, err := extractExplorerKey(r, "")
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		s.handleDataKeyMetadata(w, r, k)
	case rel == "export":
		if !s.authorizeClientRequest(w, r, dpauth.ScopeDataExport) {
			return
		}
		s.handleDataExport(w, r)
	case rel == "transactions":
		if !s.authorizeClientRequest(w, r, dpauth.ScopeDataTxnsRead) {
			return
		}
		s.handleDataListTransactions(w, r)
	case strings.HasPrefix(rel, "transactions/"):
		if !s.authorizeClientRequest(w, r, dpauth.ScopeDataTxnsRead) {
			return
		}
		txnStr := strings.TrimPrefix(rel, "transactions/")
		s.handleDataInspectTransaction(w, r, txnStr)
	case strings.HasPrefix(rel, "shards/") && strings.HasSuffix(rel, "/statistics"):
		if !s.authorizeClientRequest(w, r, dpauth.ScopeDataMetadataRead) {
			return
		}
		shardID := strings.TrimSuffix(strings.TrimPrefix(rel, "shards/"), "/statistics")
		s.handleDataShardStats(w, r, shardID)
	case strings.HasPrefix(rel, "keys/"):
		sub := strings.TrimPrefix(rel, "keys/")
		switch {
		case strings.HasSuffix(sub, "/metadata"):
			if !s.authorizeClientRequest(w, r, dpauth.ScopeDataMetadataRead) {
				return
			}
			key := strings.TrimSuffix(sub, "/metadata")
			s.handleDataKeyMetadata(w, r, key)
		case strings.HasSuffix(sub, "/compare"):
			if !s.authorizeClientRequest(w, r, dpauth.ScopeDataHistoryRead) {
				return
			}
			key := strings.TrimSuffix(sub, "/compare")
			s.handleDataCompareVersions(w, r, key)
		case strings.HasSuffix(sub, "/versions"):
			if !s.authorizeClientRequest(w, r, dpauth.ScopeDataHistoryRead) {
				return
			}
			key := strings.TrimSuffix(sub, "/versions")
			s.handleDataKeyHistory(w, r, key)
		case strings.Contains(sub, "/versions/"):
			if !s.authorizeClientRequest(w, r, dpauth.ScopeDataHistoryRead) {
				return
			}
			idx := strings.LastIndex(sub, "/versions/")
			key := sub[:idx]
			verID := sub[idx+len("/versions/"):]
			s.handleDataKeyVersion(w, r, key, verID)
		default:
			if !s.authorizeClientRequest(w, r, dpauth.ScopeDataRead) {
				return
			}
			s.handleDataInspectKey(w, r, sub)
		}
	default:
		writeJSONError(w, http.StatusNotFound, "data explorer route not found")
	}
}

func (s *Server) exploreBackend(consistency explorer.ConsistencyMode) (exploreClientBackend, bool) {
	if s.cfg.KV != nil && (consistency == explorer.ConsistencyLinearizable || consistency == "") {
		if eb, ok := s.cfg.KV.(exploreClientBackend); ok {
			return eb, true
		}
	}
	return nil, false
}

func (s *Server) runInspectKey(ctx context.Context, req transport.ExploreRequest) (explorer.KeyInspection, error) {
	if s.cfg.Engine == nil {
		return explorer.KeyInspection{}, errors.New("storage engine unavailable")
	}
	req.ShardID = s.cfg.ShardID
	if eb, ok := s.exploreBackend(req.Consistency); ok {
		res, err := eb.InspectKey(ctx, req)
		if err == nil && res != nil {
			res.ShardID = s.cfg.ShardID
			return *res, nil
		}
		if err != nil {
			return explorer.KeyInspection{}, err
		}
	}
	return s.cfg.Engine.ExploreInspectKey(ctx, req.Consistency, req.AsOf, mvcc.InspectKeyOptions{
		Key:             req.Key,
		IncludeHistory:  req.IncludeHistory,
		IncludeValue:    req.IncludeValue,
		IncludeFull:     req.IncludeFull,
		MaxVersions:     req.MaxVersions,
		MaxPreviewBytes: req.MaxPreviewBytes,
		ShardID:         s.cfg.ShardID,
	})
}

func (s *Server) handleDataInspectKey(w http.ResponseWriter, r *http.Request, key string) {
	if len(key) > maxKeyBytes {
		writeJSONError(w, http.StatusRequestURITooLong, fmt.Sprintf("key exceeds max %d bytes", maxKeyBytes))
		return
	}
	consistency, err := parseExplorerConsistency(r.URL.Query().Get("consistency"))
	if err != nil || consistency == explorer.ConsistencyHistorical {
		writeJSONError(w, http.StatusBadRequest, "unsupported consistency mode")
		return
	}
	asOf := parseOptionalHLC(r.URL.Query().Get("as_of"))
	includeFull := parseBoolParam(r.URL.Query().Get("full"), false)
	includeHistory := parseBoolParam(r.URL.Query().Get("include_history"), false)
	maxPreview := parseBoundedInt(r.URL.Query().Get("max_preview_bytes"), explorer.DefaultPreviewBytes, explorer.MaxPreviewBytes)
	maxVersions := parseBoundedInt(r.URL.Query().Get("max_versions"), explorer.DefaultHistoryLimit, explorer.MaxHistoryLimit)

	ctx, cancel := context.WithTimeout(r.Context(), dataOpTimeout)
	defer cancel()
	insp, err := s.runInspectKey(ctx, transport.ExploreRequest{
		Kind:            transport.ExploreInspectKey,
		Key:             key,
		Consistency:     consistency,
		AsOf:            asOf,
		IncludeHistory:  includeHistory,
		IncludeValue:    true,
		IncludeFull:     includeFull,
		MaxVersions:     maxVersions,
		MaxPreviewBytes: maxPreview,
	})
	if err != nil {
		s.cfg.Metrics.Counter("explorer_shard_errors_total").Inc()
		writeJSONError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	if insp.Value != nil && (includeFull || insp.Value.Truncated) {
		s.cfg.Metrics.Counter("explorer_large_value_reads_total").Inc()
	}
	s.cfg.Metrics.Counter("explorer_keys_returned_total").Inc()
	writeJSON(w, http.StatusOK, insp)
}

func (s *Server) handleDataKeyMetadata(w http.ResponseWriter, r *http.Request, key string) {
	if len(key) > maxKeyBytes {
		writeJSONError(w, http.StatusRequestURITooLong, fmt.Sprintf("key exceeds max %d bytes", maxKeyBytes))
		return
	}
	consistency, err := parseExplorerConsistency(r.URL.Query().Get("consistency"))
	if err != nil || consistency == explorer.ConsistencyHistorical {
		writeJSONError(w, http.StatusBadRequest, "unsupported consistency mode")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), dataOpTimeout)
	defer cancel()
	insp, err := s.runInspectKey(ctx, transport.ExploreRequest{
		Kind:         transport.ExploreInspectKey,
		Key:          key,
		Consistency:  consistency,
		IncludeValue: false,
	})
	if err != nil {
		s.cfg.Metrics.Counter("explorer_shard_errors_total").Inc()
		writeJSONError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, insp.KeyMetadata)
}

func (s *Server) handleDataKeyHistory(w http.ResponseWriter, r *http.Request, key string) {
	if len(key) > maxKeyBytes {
		writeJSONError(w, http.StatusRequestURITooLong, fmt.Sprintf("key exceeds max %d bytes", maxKeyBytes))
		return
	}
	stopHist := s.cfg.Metrics.Histogram("explorer_history_latency_ms").StartTimer()
	defer stopHist()

	consistency, err := parseExplorerConsistency(r.URL.Query().Get("consistency"))
	if err != nil || consistency == explorer.ConsistencyHistorical {
		writeJSONError(w, http.StatusBadRequest, "unsupported consistency mode")
		return
	}
	maxVersions := parseBoundedInt(r.URL.Query().Get("limit"), explorer.DefaultHistoryLimit, explorer.MaxHistoryLimit)
	maxPreview := parseBoundedInt(r.URL.Query().Get("max_preview_bytes"), explorer.DefaultPreviewBytes, explorer.MaxPreviewBytes)

	ctx, cancel := context.WithTimeout(r.Context(), dataOpTimeout)
	defer cancel()
	insp, err := s.runInspectKey(ctx, transport.ExploreRequest{
		Kind:            transport.ExploreInspectKey,
		Key:             key,
		Consistency:     consistency,
		IncludeHistory:  true,
		IncludeValue:    false,
		MaxVersions:     maxVersions,
		MaxPreviewBytes: maxPreview,
	})
	if err != nil {
		s.cfg.Metrics.Counter("explorer_shard_errors_total").Inc()
		writeJSONError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"key":                      insp.Key,
		"key_base64":               insp.KeyBase64,
		"status":                   insp.Status,
		"consistency":              insp.Consistency,
		"current_version_id":       insp.CurrentVersionID,
		"retained_version_count":   insp.RetainedVersionCount,
		"gc_collected_total":       insp.GCCollectedTotal,
		"history_may_be_compacted": insp.HistoryMayBeCompacted,
		"has_pending_intent":       insp.HasPendingIntent,
		"versions":                 insp.Versions,
		"note":                     insp.Note,
	})
}

func (s *Server) handleDataKeyVersion(w http.ResponseWriter, r *http.Request, key, verID string) {
	if len(key) > maxKeyBytes {
		writeJSONError(w, http.StatusRequestURITooLong, fmt.Sprintf("key exceeds max %d bytes", maxKeyBytes))
		return
	}
	verID = strings.TrimSpace(verID)
	ts, ok := explorer.ParseVersionID(verID)
	if !ok {
		writeJSONError(w, http.StatusBadRequest, "invalid version_id format")
		return
	}
	consistency, err := parseExplorerConsistency(r.URL.Query().Get("consistency"))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "unsupported consistency mode")
		return
	}
	includeFull := parseBoolParam(r.URL.Query().Get("full"), true)
	maxPreview := parseBoundedInt(r.URL.Query().Get("max_preview_bytes"), explorer.DefaultPreviewBytes, explorer.MaxPreviewBytes)

	ctx, cancel := context.WithTimeout(r.Context(), dataOpTimeout)
	defer cancel()
	var ver *explorer.VersionSummary
	if eb, hasEB := s.exploreBackend(consistency); hasEB {
		ver, err = eb.InspectKeyVersion(ctx, transport.ExploreRequest{
			Key:             key,
			VersionID:       verID,
			Consistency:     consistency,
			IncludeFull:     includeFull,
			MaxPreviewBytes: maxPreview,
		})
	} else if s.cfg.Engine != nil {
		v, found, e := s.cfg.Engine.ExploreKeyVersion(ctx, consistency == explorer.ConsistencyLinearizable, key, ts, maxPreview, includeFull)
		err = e
		if found {
			ver = &v
		}
	} else {
		err = errors.New("storage engine unavailable")
	}
	if err != nil {
		if errors.Is(err, mvcc.ErrVersionNotFound) || strings.Contains(err.Error(), "not found") {
			writeJSONError(w, http.StatusNotFound, "version not found (it may have been garbage-collected)")
			return
		}
		writeJSONError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	if ver == nil {
		writeJSONError(w, http.StatusNotFound, "version not found (it may have been garbage-collected)")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"key":         key,
		"consistency": explorer.ConsistencyHistorical,
		"version":     ver,
	})
}

func (s *Server) handleDataCompareVersions(w http.ResponseWriter, r *http.Request, key string) {
	leftID := strings.TrimSpace(r.URL.Query().Get("left"))
	if leftID == "" {
		leftID = strings.TrimSpace(r.URL.Query().Get("v1"))
	}
	rightID := strings.TrimSpace(r.URL.Query().Get("right"))
	if rightID == "" {
		rightID = strings.TrimSpace(r.URL.Query().Get("v2"))
	}
	leftTs, ok1 := explorer.ParseVersionID(leftID)
	rightTs, ok2 := explorer.ParseVersionID(rightID)
	if !ok1 || !ok2 {
		writeJSONError(w, http.StatusBadRequest, "left (or v1) and right (or v2) version IDs are required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), dataOpTimeout)
	defer cancel()
	if eb, ok := s.exploreBackend(explorer.ConsistencyLinearizable); ok {
		cmp, err := eb.CompareKeyVersions(ctx, transport.ExploreRequest{
			Key:             key,
			CompareLeftID:   leftID,
			CompareRightID:  rightID,
			MaxPreviewBytes: explorer.DefaultPreviewBytes,
		})
		if err != nil {
			if strings.Contains(err.Error(), "not found") {
				writeJSONError(w, http.StatusNotFound, err.Error())
				return
			}
			writeJSONError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, cmp)
		return
	}
	cmp, err := s.cfg.Engine.ExploreCompareVersions(ctx, key, leftTs, rightTs, explorer.DefaultPreviewBytes)
	if err != nil {
		if errors.Is(err, mvcc.ErrVersionNotFound) {
			writeJSONError(w, http.StatusNotFound, err.Error())
			return
		}
		writeJSONError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, cmp)
}

func (s *Server) handleDataListKeys(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	prefix := q.Get("prefix")
	startKey := q.Get("start_key")
	endKey := q.Get("end_key")
	if len(prefix) > maxKeyBytes || len(startKey) > maxKeyBytes || len(endKey) > maxKeyBytes {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("filter key exceeds max %d bytes", maxKeyBytes))
		return
	}
	includeStart := parseBoolParam(q.Get("include_start"), true)
	includeEnd := parseBoolParam(q.Get("include_end"), false)
	includeTombstones := parseBoolParam(q.Get("include_tombstones"), false)
	includeExpired := parseBoolParam(q.Get("include_expired"), false)
	limit := parseBoundedInt(q.Get("limit"), explorer.DefaultPageSize, explorer.MaxPageSize)
	maxPreview := parseBoundedInt(q.Get("max_preview_bytes"), 512, explorer.MaxPreviewBytes)

	consistency, err := parseExplorerConsistency(q.Get("consistency"))
	if err != nil || consistency == explorer.ConsistencyHistorical {
		writeJSONError(w, http.StatusBadRequest, "unsupported consistency mode")
		return
	}
	asOf := parseOptionalHLC(q.Get("as_of"))
	var afterKey string
	if curTok := strings.TrimSpace(q.Get("cursor")); curTok != "" {
		cur, cerr := explorer.DecodeCursor(curTok, s.cursorKey, explorer.QueryFilter{
			Prefix:       prefix,
			StartKey:     startKey,
			EndKey:       endKey,
			IncludeStart: includeStart,
			IncludeEnd:   includeEnd,
			Consistency:  consistency,
		}, time.Now().UTC())
		if cerr != nil {
			s.cfg.Metrics.Counter("explorer_cursor_errors_total").Inc()
			code := "invalid_cursor"
			if errors.Is(cerr, explorer.ErrExpiredCursor) {
				code = "cursor_expired"
			} else if errors.Is(cerr, explorer.ErrCursorQueryMismatch) {
				code = "cursor_mismatch"
			}
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": cerr.Error(), "code": code})
			return
		}
		afterKey = cur.AfterKey
		if !cur.AsOf.IsZero() && consistency == explorer.ConsistencySnapshot {
			asOf = cur.AsOf
		}
	}

	ctx, cancel := context.WithTimeout(r.Context(), dataOpTimeout)
	defer cancel()

	req := transport.ExploreRequest{
		Kind:              transport.ExploreQueryKeys,
		Prefix:            prefix,
		StartKey:          startKey,
		EndKey:            endKey,
		IncludeStart:      includeStart,
		IncludeEnd:        includeEnd,
		AfterKey:          afterKey,
		Limit:             limit,
		MaxScanKeys:       explorer.DefaultScanCapKeys,
		MaxPreviewBytes:   maxPreview,
		IncludeTombstones: includeTombstones,
		IncludeExpired:    includeExpired,
		Consistency:       consistency,
		AsOf:              asOf,
		ShardID:           s.cfg.ShardID,
	}

	var res explorer.KeyListResult
	if eb, ok := s.exploreBackend(consistency); ok {
		out, qerr := eb.QueryKeys(ctx, req)
		if qerr != nil {
			s.cfg.Metrics.Counter("explorer_shard_errors_total").Inc()
			writeJSONError(w, http.StatusServiceUnavailable, qerr.Error())
			return
		}
		res = *out
	} else {
		res, err = s.cfg.Engine.ExploreQueryKeys(ctx, consistency, asOf, mvcc.KeyQueryOptions{
			Prefix:            prefix,
			StartKey:          startKey,
			EndKey:            endKey,
			IncludeStart:      includeStart,
			IncludeEnd:        includeEnd,
			AfterKey:          afterKey,
			Limit:             limit,
			MaxScanKeys:       explorer.DefaultScanCapKeys,
			MaxPreviewBytes:   maxPreview,
			IncludeTombstones: includeTombstones,
			IncludeExpired:    includeExpired,
			ShardID:           s.cfg.ShardID,
		})
		if err != nil {
			s.cfg.Metrics.Counter("explorer_shard_errors_total").Inc()
			writeJSONError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
	}

	if res.HasMore && len(res.Items) > 0 {
		nextTok, cerr := explorer.EncodeCursor(explorer.PageCursor{
			Version:      1,
			AfterKey:     res.Items[len(res.Items)-1].Key,
			Prefix:       prefix,
			StartKey:     startKey,
			EndKey:       endKey,
			IncludeStart: includeStart,
			IncludeEnd:   includeEnd,
			Consistency:  consistency,
			AsOf:         res.AsOf,
		}, s.cursorKey, time.Now().UTC(), explorer.DefaultCursorTTL)
		if cerr == nil {
			res.NextCursor = nextTok
		}
	}

	s.cfg.Metrics.Counter("explorer_keys_scanned_total").Add(uint64(res.KeysScanned))
	s.cfg.Metrics.Counter("explorer_keys_returned_total").Add(uint64(res.Returned))
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleDataListTransactions(w http.ResponseWriter, r *http.Request) {
	var txns []explorer.TransactionInspection
	var err error
	ctx, cancel := context.WithTimeout(r.Context(), dataOpTimeout)
	defer cancel()
	if eb, ok := s.exploreBackend(explorer.ConsistencyLinearizable); ok {
		txns, err = eb.ParticipantTxns(ctx)
	} else if s.cfg.Engine != nil {
		txns = s.cfg.Engine.ExploreParticipantTxns()
	}
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"items":                 txns,
		"total":                 len(txns),
		"coordinator_available": false,
		"source":                "shard_participant_only",
		"note":                  "Shows shard-local prepared 2PC intents without exposing uncommitted values; query kvgateway for global coordinator decision history.",
	})
}

func (s *Server) handleDataInspectTransaction(w http.ResponseWriter, r *http.Request, txnStr string) {
	txnID, err := strconv.ParseUint(strings.TrimSpace(txnStr), 10, 64)
	if err != nil || txnID == 0 {
		writeJSONError(w, http.StatusBadRequest, "invalid transaction ID")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), dataOpTimeout)
	defer cancel()
	var txns []explorer.TransactionInspection
	if eb, ok := s.exploreBackend(explorer.ConsistencyLinearizable); ok {
		txns, err = eb.ParticipantTxns(ctx)
		if err != nil {
			writeJSONError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
	} else if s.cfg.Engine != nil {
		txns = s.cfg.Engine.ExploreParticipantTxns()
	}
	for _, tx := range txns {
		if tx.TxnID == txnID {
			writeJSON(w, http.StatusOK, tx)
			return
		}
	}
	writeJSONError(w, http.StatusNotFound, "transaction not found in active shard participant intents (gateway coordinator unavailable on direct node)")
}

func (s *Server) handleDataShardStats(w http.ResponseWriter, r *http.Request, shardID string) {
	ctx, cancel := context.WithTimeout(r.Context(), dataOpTimeout)
	defer cancel()
	if eb, ok := s.exploreBackend(explorer.ConsistencyLinearizable); ok {
		st, err := eb.ShardStats(ctx, shardID)
		if err != nil {
			writeJSONError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, st)
		return
	}
	if s.cfg.Engine == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "storage engine unavailable")
		return
	}
	writeJSON(w, http.StatusOK, s.cfg.Engine.ExploreShardStats(shardID))
}

func (s *Server) handleDataExport(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	prefix := q.Get("prefix")
	startKey := q.Get("start_key")
	endKey := q.Get("end_key")
	includeStart := parseBoolParam(q.Get("include_start"), true)
	includeEnd := parseBoolParam(q.Get("include_end"), false)
	maxItems := parseBoundedInt(q.Get("max_items"), 250, explorer.MaxExportItems)
	consistency, err := parseExplorerConsistency(q.Get("consistency"))
	if err != nil || consistency == explorer.ConsistencyHistorical {
		writeJSONError(w, http.StatusBadRequest, "unsupported consistency mode")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	w.Header().Set("Content-Type", "application/x-ndjson; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="kvstore-export.ndjson"`)
	w.Header().Set("X-KV-Export-Consistency", string(consistency))
	w.WriteHeader(http.StatusOK)

	writtenItems := 0
	writtenBytes := 0
	afterKey := ""
	for writtenItems < maxItems && writtenBytes < explorer.MaxExportBytes {
		select {
		case <-ctx.Done():
			return
		default:
		}
		pageLimit := maxItems - writtenItems
		if pageLimit > explorer.MaxPageSize {
			pageLimit = explorer.MaxPageSize
		}
		res, qerr := s.cfg.Engine.ExploreQueryKeys(ctx, consistency, hlc.Zero, mvcc.KeyQueryOptions{
			Prefix:          prefix,
			StartKey:        startKey,
			EndKey:          endKey,
			IncludeStart:    includeStart,
			IncludeEnd:      includeEnd,
			AfterKey:        afterKey,
			Limit:           pageLimit,
			MaxScanKeys:     explorer.DefaultScanCapKeys,
			MaxPreviewBytes: explorer.DefaultPreviewBytes,
			ShardID:         s.cfg.ShardID,
		})
		if qerr != nil {
			line, _ := json.Marshal(map[string]any{"_meta": true, "partial": true, "error": qerr.Error()})
			_, _ = w.Write(append(line, '\n'))
			return
		}
		for _, item := range res.Items {
			line, _ := json.Marshal(item)
			line = append(line, '\n')
			if writtenBytes+len(line) > explorer.MaxExportBytes {
				meta, _ := json.Marshal(map[string]any{"_meta": true, "truncated": true, "reason": "max_export_bytes reached", "exported": writtenItems})
				_, _ = w.Write(append(meta, '\n'))
				return
			}
			if _, werr := w.Write(line); werr != nil {
				return
			}
			writtenBytes += len(line)
			writtenItems++
			afterKey = item.Key
		}
		if !res.HasMore || len(res.Items) == 0 {
			break
		}
	}
	meta, _ := json.Marshal(map[string]any{"_meta": true, "completed": true, "exported": writtenItems, "consistency": consistency})
	_, _ = w.Write(append(meta, '\n'))
}

func parseOptionalHLC(raw string) hlc.Timestamp {
	if strings.TrimSpace(raw) == "" {
		return hlc.Zero
	}
	ts, ok := explorer.ParseVersionID(raw)
	if ok {
		return ts
	}
	return hlc.Zero
}
