package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"kvstore/internal/dpauth"
	"kvstore/internal/explorer"
	"kvstore/internal/shard"
	"kvstore/internal/transport"
)

const gatewayDataOpTimeout = 6 * time.Second

type gwRateBucket struct {
	count int
	reset time.Time
}

type gwDataRateLimiter struct {
	mu     sync.Mutex
	max    int
	window time.Duration
	hits   map[string]*gwRateBucket
}

func newGWDataRateLimiter(max int, window time.Duration) *gwDataRateLimiter {
	return &gwDataRateLimiter{max: max, window: window, hits: make(map[string]*gwRateBucket)}
}

func (l *gwDataRateLimiter) Allow(key string) bool {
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
		l.hits[key] = &gwRateBucket{count: 1, reset: now.Add(l.window)}
		return true
	}
	if b.count >= l.max {
		return false
	}
	b.count++
	return true
}

var (
	gwDataLimiter = newGWDataRateLimiter(240, time.Minute)
	gwCursorKey   = func() string {
		var b [32]byte
		_, _ = rand.Read(b[:])
		return hex.EncodeToString(b[:])
	}()
)

func gwRemoteHost(remoteAddr string) string {
	h, _, err := net.SplitHostPort(remoteAddr)
	if err == nil {
		return h
	}
	return remoteAddr
}

func parseGWConsistency(raw string) (explorer.ConsistencyMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", string(explorer.ConsistencyLinearizable):
		return explorer.ConsistencyLinearizable, nil
	case string(explorer.ConsistencySnapshot):
		return explorer.ConsistencySnapshot, nil
	case string(explorer.ConsistencyLocal):
		return explorer.ConsistencyLocal, nil
	default:
		return "", fmt.Errorf("unsupported consistency mode %q", raw)
	}
}

func parseGWBool(raw string, def bool) bool {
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

func parseGWBoundedInt(raw string, def, max int) int {
	if strings.TrimSpace(raw) == "" {
		return def
	}
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n <= 0 {
		return def
	}
	if max > 0 && n > max {
		return max
	}
	return n
}

func extractGWExplorerKey(r *http.Request, suffix string) (string, error) {
	if b64 := strings.TrimSpace(r.URL.Query().Get("key_b64")); b64 != "" {
		raw, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			raw, err = base64.RawURLEncoding.DecodeString(b64)
			if err != nil {
				return "", errors.New("invalid base64 key encoding")
			}
		}
		if len(raw) > maxKeyBytes {
			return "", fmt.Errorf("key exceeds max %d bytes", maxKeyBytes)
		}
		return string(raw), nil
	}
	if r.URL.Query().Has("key") {
		qk := r.URL.Query().Get("key")
		if len(qk) > maxKeyBytes {
			return "", fmt.Errorf("key exceeds max %d bytes", maxKeyBytes)
		}
		return qk, nil
	}
	if len(suffix) > maxKeyBytes {
		return "", fmt.Errorf("key exceeds max %d bytes", maxKeyBytes)
	}
	return suffix, nil
}

func (g *gatewayBackend) handleDataExplorer(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeJSONError(w, http.StatusMethodNotAllowed, "gateway data explorer endpoints are strictly read-only (GET)")
		return
	}
	if !gwDataLimiter.Allow(gwRemoteHost(r.RemoteAddr)) {
		writeJSONError(w, http.StatusTooManyRequests, "data explorer rate limit exceeded")
		return
	}

	rel := strings.TrimPrefix(r.URL.Path, "/api/v1/data/")
	switch {
	case rel == "keys":
		if !g.authorizeClient(w, r, dpauth.ScopeDataKeysList) {
			return
		}
		g.handleGWListKeys(w, r)
	case rel == "key":
		if !g.authorizeClient(w, r, dpauth.ScopeDataRead) {
			return
		}
		k, err := extractGWExplorerKey(r, "")
		if err != nil || (!r.URL.Query().Has("key") && !r.URL.Query().Has("key_b64")) {
			if err != nil {
				writeJSONError(w, http.StatusBadRequest, err.Error())
				return
			}
			writeJSONError(w, http.StatusBadRequest, "missing key or key_b64 parameter")
			return
		}
		g.handleGWInspectKey(w, r, k)
	case rel == "versions":
		if !g.authorizeClient(w, r, dpauth.ScopeDataHistoryRead) {
			return
		}
		k, err := extractGWExplorerKey(r, "")
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		g.handleGWKeyHistory(w, r, k)
	case rel == "version":
		if !g.authorizeClient(w, r, dpauth.ScopeDataHistoryRead) {
			return
		}
		k, err := extractGWExplorerKey(r, "")
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		g.handleGWKeyVersion(w, r, k, strings.TrimSpace(r.URL.Query().Get("version_id")))
	case rel == "compare":
		if !g.authorizeClient(w, r, dpauth.ScopeDataHistoryRead) {
			return
		}
		k, err := extractGWExplorerKey(r, "")
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		g.handleGWCompareVersions(w, r, k)
	case rel == "metadata":
		if !g.authorizeClient(w, r, dpauth.ScopeDataMetadataRead) {
			return
		}
		k, err := extractGWExplorerKey(r, "")
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		g.handleGWKeyMetadata(w, r, k)
	case rel == "export":
		if !g.authorizeClient(w, r, dpauth.ScopeDataExport) {
			return
		}
		g.handleGWExport(w, r)
	case rel == "transactions":
		if !g.authorizeClient(w, r, dpauth.ScopeDataTxnsRead) {
			return
		}
		g.handleGWListTxns(w, r)
	case strings.HasPrefix(rel, "transactions/"):
		if !g.authorizeClient(w, r, dpauth.ScopeDataTxnsRead) {
			return
		}
		g.handleGWInspectTxn(w, r, strings.TrimPrefix(rel, "transactions/"))
	case strings.HasPrefix(rel, "shards/") && strings.HasSuffix(rel, "/statistics"):
		if !g.authorizeClient(w, r, dpauth.ScopeDataMetadataRead) {
			return
		}
		sid := strings.TrimSuffix(strings.TrimPrefix(rel, "shards/"), "/statistics")
		g.handleGWShardStats(w, r, sid)
	case strings.HasPrefix(rel, "keys/"):
		sub := strings.TrimPrefix(rel, "keys/")
		switch {
		case strings.HasSuffix(sub, "/metadata"):
			if !g.authorizeClient(w, r, dpauth.ScopeDataMetadataRead) {
				return
			}
			g.handleGWKeyMetadata(w, r, strings.TrimSuffix(sub, "/metadata"))
		case strings.HasSuffix(sub, "/compare"):
			if !g.authorizeClient(w, r, dpauth.ScopeDataHistoryRead) {
				return
			}
			g.handleGWCompareVersions(w, r, strings.TrimSuffix(sub, "/compare"))
		case strings.HasSuffix(sub, "/versions"):
			if !g.authorizeClient(w, r, dpauth.ScopeDataHistoryRead) {
				return
			}
			g.handleGWKeyHistory(w, r, strings.TrimSuffix(sub, "/versions"))
		case strings.Contains(sub, "/versions/"):
			if !g.authorizeClient(w, r, dpauth.ScopeDataHistoryRead) {
				return
			}
			idx := strings.LastIndex(sub, "/versions/")
			g.handleGWKeyVersion(w, r, sub[:idx], sub[idx+len("/versions/"):])
		default:
			if !g.authorizeClient(w, r, dpauth.ScopeDataRead) {
				return
			}
			g.handleGWInspectKey(w, r, sub)
		}
	default:
		writeJSONError(w, http.StatusNotFound, "gateway data explorer route not found")
	}
}

func (g *gatewayBackend) handleGWInspectKey(w http.ResponseWriter, r *http.Request, key string) {
	consistency, err := parseGWConsistency(r.URL.Query().Get("consistency"))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	clientVer, verErr := parseClientTopoVersion(r)
	if verErr != nil {
		writeJSONError(w, http.StatusBadRequest, verErr.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), gatewayDataOpTimeout)
	defer cancel()
	sd, cli, topoVer, routeErr := g.resolveKeyTarget(ctx, key, clientVer)
	if routeErr != nil {
		g.writeRoutingError(w, topoVer, sd, routeErr)
		return
	}
	w.Header().Set("X-KV-Topology-Version", strconv.FormatUint(topoVer, 10))
	insp, err := cli.InspectKey(ctx, transport.ExploreRequest{
		Key:             key,
		Consistency:     consistency,
		IncludeHistory:  parseGWBool(r.URL.Query().Get("include_history"), false),
		IncludeValue:    true,
		IncludeFull:     parseGWBool(r.URL.Query().Get("full"), false),
		MaxVersions:     parseGWBoundedInt(r.URL.Query().Get("max_versions"), explorer.DefaultHistoryLimit, explorer.MaxHistoryLimit),
		MaxPreviewBytes: parseGWBoundedInt(r.URL.Query().Get("max_preview_bytes"), explorer.DefaultPreviewBytes, explorer.MaxPreviewBytes),
		ShardID:         string(sd.ID),
		TopologyVersion: topoVer,
	})
	if err != nil {
		g.writeRoutingError(w, topoVer, sd, err)
		return
	}
	insp.ShardID = string(sd.ID)
	insp.TopologyVersion = topoVer
	writeJSON(w, http.StatusOK, insp)
}

func (g *gatewayBackend) handleGWKeyMetadata(w http.ResponseWriter, r *http.Request, key string) {
	consistency, err := parseGWConsistency(r.URL.Query().Get("consistency"))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	clientVer, verErr := parseClientTopoVersion(r)
	if verErr != nil {
		writeJSONError(w, http.StatusBadRequest, verErr.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), gatewayDataOpTimeout)
	defer cancel()
	sd, cli, topoVer, routeErr := g.resolveKeyTarget(ctx, key, clientVer)
	if routeErr != nil {
		g.writeRoutingError(w, topoVer, sd, routeErr)
		return
	}
	w.Header().Set("X-KV-Topology-Version", strconv.FormatUint(topoVer, 10))
	insp, err := cli.InspectKey(ctx, transport.ExploreRequest{
		Key:             key,
		Consistency:     consistency,
		IncludeValue:    false,
		ShardID:         string(sd.ID),
		TopologyVersion: topoVer,
	})
	if err != nil {
		g.writeRoutingError(w, topoVer, sd, err)
		return
	}
	insp.KeyMetadata.ShardID = string(sd.ID)
	insp.KeyMetadata.TopologyVersion = topoVer
	writeJSON(w, http.StatusOK, insp.KeyMetadata)
}

func (g *gatewayBackend) handleGWKeyHistory(w http.ResponseWriter, r *http.Request, key string) {
	consistency, err := parseGWConsistency(r.URL.Query().Get("consistency"))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	clientVer, verErr := parseClientTopoVersion(r)
	if verErr != nil {
		writeJSONError(w, http.StatusBadRequest, verErr.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), gatewayDataOpTimeout)
	defer cancel()
	sd, cli, topoVer, routeErr := g.resolveKeyTarget(ctx, key, clientVer)
	if routeErr != nil {
		g.writeRoutingError(w, topoVer, sd, routeErr)
		return
	}
	w.Header().Set("X-KV-Topology-Version", strconv.FormatUint(topoVer, 10))
	insp, err := cli.InspectKey(ctx, transport.ExploreRequest{
		Key:             key,
		Consistency:     consistency,
		IncludeHistory:  true,
		IncludeValue:    false,
		MaxVersions:     parseGWBoundedInt(r.URL.Query().Get("limit"), explorer.DefaultHistoryLimit, explorer.MaxHistoryLimit),
		MaxPreviewBytes: parseGWBoundedInt(r.URL.Query().Get("max_preview_bytes"), explorer.DefaultPreviewBytes, explorer.MaxPreviewBytes),
		ShardID:         string(sd.ID),
		TopologyVersion: topoVer,
	})
	if err != nil {
		g.writeRoutingError(w, topoVer, sd, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"key":                      insp.Key,
		"key_base64":               insp.KeyBase64,
		"shard_id":                 sd.ID,
		"topology_version":         topoVer,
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

func (g *gatewayBackend) handleGWKeyVersion(w http.ResponseWriter, r *http.Request, key, verID string) {
	consistency, err := parseGWConsistency(r.URL.Query().Get("consistency"))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	clientVer, verErr := parseClientTopoVersion(r)
	if verErr != nil {
		writeJSONError(w, http.StatusBadRequest, verErr.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), gatewayDataOpTimeout)
	defer cancel()
	sd, cli, topoVer, routeErr := g.resolveKeyTarget(ctx, key, clientVer)
	if routeErr != nil {
		g.writeRoutingError(w, topoVer, sd, routeErr)
		return
	}
	ver, err := cli.InspectKeyVersion(ctx, transport.ExploreRequest{
		Key:             key,
		VersionID:       verID,
		Consistency:     consistency,
		IncludeFull:     parseGWBool(r.URL.Query().Get("full"), true),
		MaxPreviewBytes: parseGWBoundedInt(r.URL.Query().Get("max_preview_bytes"), explorer.DefaultPreviewBytes, explorer.MaxPreviewBytes),
	})
	if err != nil {
		if strings.Contains(err.Error(), "not found") {
			writeJSONError(w, http.StatusNotFound, err.Error())
			return
		}
		g.writeRoutingError(w, topoVer, sd, err)
		return
	}
	w.Header().Set("X-KV-Topology-Version", strconv.FormatUint(topoVer, 10))
	writeJSON(w, http.StatusOK, map[string]any{
		"key":              key,
		"shard_id":         sd.ID,
		"topology_version": topoVer,
		"consistency":      explorer.ConsistencyHistorical,
		"version":          ver,
	})
}

func (g *gatewayBackend) handleGWCompareVersions(w http.ResponseWriter, r *http.Request, key string) {
	leftID := strings.TrimSpace(r.URL.Query().Get("left"))
	if leftID == "" {
		leftID = strings.TrimSpace(r.URL.Query().Get("v1"))
	}
	rightID := strings.TrimSpace(r.URL.Query().Get("right"))
	if rightID == "" {
		rightID = strings.TrimSpace(r.URL.Query().Get("v2"))
	}
	if leftID == "" || rightID == "" {
		writeJSONError(w, http.StatusBadRequest, "left and right version IDs are required")
		return
	}
	clientVer, verErr := parseClientTopoVersion(r)
	if verErr != nil {
		writeJSONError(w, http.StatusBadRequest, verErr.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), gatewayDataOpTimeout)
	defer cancel()
	sd, cli, topoVer, routeErr := g.resolveKeyTarget(ctx, key, clientVer)
	if routeErr != nil {
		g.writeRoutingError(w, topoVer, sd, routeErr)
		return
	}
	cmp, err := cli.CompareKeyVersions(ctx, transport.ExploreRequest{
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
		g.writeRoutingError(w, topoVer, sd, err)
		return
	}
	w.Header().Set("X-KV-Topology-Version", strconv.FormatUint(topoVer, 10))
	writeJSON(w, http.StatusOK, cmp)
}

func (g *gatewayBackend) queryShardsBounded(ctx context.Context, targetShardID, prefix, startKey, endKey, afterKey string, includeStart, includeEnd, includeTomb, includeExp bool, limit, maxPreview int, consistency explorer.ConsistencyMode) (explorer.KeyListResult, error) {
	topo, clients := g.currentTopology()
	var targetShards []shard.ShardDescriptor
	for _, sd := range topo.Shards {
		if targetShardID != "" && string(sd.ID) != targetShardID {
			continue
		}
		targetShards = append(targetShards, sd)
	}
	if targetShardID != "" && len(targetShards) == 0 {
		return explorer.KeyListResult{}, fmt.Errorf("%w: %s", shard.ErrUnknownShard, targetShardID)
	}

	type shardRes struct {
		status explorer.ShardQueryStatus
		out    *explorer.KeyListResult
	}
	results := make([]shardRes, len(targetShards))
	sem := make(chan struct{}, 4)
	var wg sync.WaitGroup
	for i, sd := range targetShards {
		i := i
		sd := sd
		cli := clients[sd.ID]
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				results[i] = shardRes{status: explorer.ShardQueryStatus{ShardID: string(sd.ID), Available: false, Error: ctx.Err().Error()}}
				return
			}
			defer func() { <-sem }()

			if cli == nil {
				results[i] = shardRes{status: explorer.ShardQueryStatus{ShardID: string(sd.ID), Available: false, Error: "shard client unavailable"}}
				return
			}
			out, err := cli.QueryKeys(ctx, transport.ExploreRequest{
				Prefix:            prefix,
				StartKey:          startKey,
				EndKey:            endKey,
				IncludeStart:      includeStart,
				IncludeEnd:        includeEnd,
				AfterKey:          afterKey,
				Limit:             limit,
				MaxScanKeys:       explorer.DefaultScanCapKeys,
				MaxPreviewBytes:   maxPreview,
				IncludeTombstones: includeTomb,
				IncludeExpired:    includeExp,
				Consistency:       consistency,
				ShardID:           string(sd.ID),
				TopologyVersion:   topo.Version,
			})
			if err != nil {
				results[i] = shardRes{status: explorer.ShardQueryStatus{ShardID: string(sd.ID), Available: false, Error: err.Error()}}
				return
			}
			results[i] = shardRes{
				status: explorer.ShardQueryStatus{
					ShardID:   string(sd.ID),
					Available: true,
					Scanned:   out.KeysScanned,
					Returned:  len(out.Items),
				},
				out: out,
			}
		}()
	}
	wg.Wait()

	merged := make([]explorer.KeyListItem, 0, limit*len(targetShards))
	statuses := make([]explorer.ShardQueryStatus, 0, len(targetShards))
	var unavail []string
	totalScanned := 0
	anyShardHasMore := false
	truncatedCap := false
	for _, r := range results {
		statuses = append(statuses, r.status)
		totalScanned += r.status.Scanned
		if !r.status.Available {
			unavail = append(unavail, r.status.ShardID)
			continue
		}
		if r.out != nil {
			if r.out.HasMore {
				anyShardHasMore = true
			}
			if r.out.TruncatedByScanCap {
				truncatedCap = true
			}
			for _, it := range r.out.Items {
				it.ShardID = r.status.ShardID
				merged = append(merged, it)
			}
		}
	}
	sort.Slice(merged, func(i, j int) bool {
		if merged[i].Key == merged[j].Key {
			return merged[i].ShardID < merged[j].ShardID
		}
		return merged[i].Key < merged[j].Key
	})

	hasMore := anyShardHasMore
	if len(merged) > limit {
		merged = merged[:limit]
		hasMore = true
	}

	partial := len(unavail) > 0
	if partial {
		g.metricsRegistry().Counter("explorer_partial_results_total").Inc()
	}
	g.metricsRegistry().Counter("explorer_keys_scanned_total").Add(uint64(totalScanned))
	g.metricsRegistry().Counter("explorer_keys_returned_total").Add(uint64(len(merged)))
	var warnings []string
	if partial {
		warnings = append(warnings, fmt.Sprintf("partial results: %d shard(s) unavailable (%s)", len(unavail), strings.Join(unavail, ", ")))
	}
	if truncatedCap {
		warnings = append(warnings, "at least one shard hit max_scan_keys cap")
	}

	res := explorer.KeyListResult{
		Items:              merged,
		Prefix:             prefix,
		StartKey:           startKey,
		EndKey:             endKey,
		IncludeStart:       includeStart,
		IncludeEnd:         includeEnd,
		Limit:              limit,
		Returned:           len(merged),
		KeysScanned:        totalScanned,
		HasMore:            hasMore,
		CursorModel:        "topology_bound_multi_shard_key_cursor",
		Consistency:        consistency,
		TopologyVersion:    topo.Version,
		Partial:            partial,
		TruncatedByScanCap: truncatedCap,
		UnavailableShards:  unavail,
		ShardStatuses:      statuses,
		Warnings:           warnings,
	}
	return res, nil
}

func (g *gatewayBackend) handleGWListKeys(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	consistency, err := parseGWConsistency(q.Get("consistency"))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	clientVer, verErr := parseClientTopoVersion(r)
	if verErr != nil {
		writeJSONError(w, http.StatusBadRequest, verErr.Error())
		return
	}
	topo, _ := g.currentTopology()
	if clientVer > 0 && clientVer != topo.Version {
		writeJSON(w, http.StatusConflict, map[string]any{
			"error":            fmt.Sprintf("stale topology version %d != active %d", clientVer, topo.Version),
			"code":             "routing_stale",
			"topology_version": topo.Version,
		})
		return
	}

	prefix := q.Get("prefix")
	startKey := q.Get("start_key")
	endKey := q.Get("end_key")
	includeStart := parseGWBool(q.Get("include_start"), true)
	includeEnd := parseGWBool(q.Get("include_end"), false)
	limit := parseGWBoundedInt(q.Get("limit"), explorer.DefaultPageSize, explorer.MaxPageSize)
	maxPreview := parseGWBoundedInt(q.Get("max_preview_bytes"), 512, explorer.MaxPreviewBytes)
	shardFilter := strings.TrimSpace(q.Get("shard_id"))

	var afterKey string
	if curTok := strings.TrimSpace(q.Get("cursor")); curTok != "" {
		cur, cerr := explorer.DecodeCursor(curTok, gwCursorKey, explorer.QueryFilter{
			Prefix:          prefix,
			StartKey:        startKey,
			EndKey:          endKey,
			IncludeStart:    includeStart,
			IncludeEnd:      includeEnd,
			Consistency:     consistency,
			TopologyVersion: topo.Version,
		}, time.Now().UTC())
		if cerr != nil {
			status := http.StatusBadRequest
			code := "invalid_cursor"
			if errors.Is(cerr, explorer.ErrCursorTopologyChanged) {
				status = http.StatusConflict
				code = "cursor_topology_changed"
			} else if errors.Is(cerr, explorer.ErrExpiredCursor) {
				code = "cursor_expired"
			} else if errors.Is(cerr, explorer.ErrCursorQueryMismatch) {
				code = "cursor_mismatch"
			}
			writeJSON(w, status, map[string]any{"error": cerr.Error(), "code": code, "topology_version": topo.Version})
			return
		}
		afterKey = cur.AfterKey
	}

	ctx, cancel := context.WithTimeout(r.Context(), gatewayDataOpTimeout)
	defer cancel()
	res, err := g.queryShardsBounded(ctx, shardFilter, prefix, startKey, endKey, afterKey, includeStart, includeEnd, parseGWBool(q.Get("include_tombstones"), false), parseGWBool(q.Get("include_expired"), false), limit, maxPreview, consistency)
	if err != nil {
		if errors.Is(err, shard.ErrUnknownShard) {
			writeJSONError(w, http.StatusNotFound, err.Error())
			return
		}
		writeJSONError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	if res.HasMore && len(res.Items) > 0 {
		if tok, cerr := explorer.EncodeCursor(explorer.PageCursor{
			Version:         1,
			AfterKey:        res.Items[len(res.Items)-1].Key,
			Prefix:          prefix,
			StartKey:        startKey,
			EndKey:          endKey,
			IncludeStart:    includeStart,
			IncludeEnd:      includeEnd,
			Consistency:     consistency,
			TopologyVersion: res.TopologyVersion,
		}, gwCursorKey, time.Now().UTC(), explorer.DefaultCursorTTL); cerr == nil {
			res.NextCursor = tok
		}
	}
	w.Header().Set("X-KV-Topology-Version", strconv.FormatUint(res.TopologyVersion, 10))
	writeJSON(w, http.StatusOK, res)
}

func (g *gatewayBackend) handleGWShardStats(w http.ResponseWriter, r *http.Request, shardID string) {
	topo, clients := g.currentTopology()
	cli, ok := clients[shard.ID(shardID)]
	if !ok || cli == nil {
		writeJSONError(w, http.StatusNotFound, "unknown shard "+shardID)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), gatewayDataOpTimeout)
	defer cancel()
	st, err := cli.ShardStats(ctx, shardID)
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	w.Header().Set("X-KV-Topology-Version", strconv.FormatUint(topo.Version, 10))
	writeJSON(w, http.StatusOK, st)
}

func (g *gatewayBackend) handleGWListTxns(w http.ResponseWriter, r *http.Request) {
	limit := parseGWBoundedInt(r.URL.Query().Get("limit"), 50, 200)
	var items []explorer.TransactionInspection
	coordAvail := g.coord != nil
	source := "coordinator_wal"
	if g.coord != nil {
		list, err := g.coord.ListTransactions(limit)
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, fmt.Sprintf("failed reading coordinator state: %v", err))
			return
		}
		items = list
	} else {
		source = "shard_participant_only"
		topo, clients := g.currentTopology()
		ctx, cancel := context.WithTimeout(r.Context(), gatewayDataOpTimeout)
		defer cancel()
		for _, sd := range topo.Shards {
			if c := clients[sd.ID]; c != nil {
				if ptxns, err := c.ParticipantTxns(ctx); err == nil {
					for _, tx := range ptxns {
						tx.ParticipatingShards = []string{string(sd.ID)}
						items = append(items, tx)
					}
				}
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"items":                 items,
		"total":                 len(items),
		"coordinator_available": coordAvail,
		"source":                source,
	})
}

func (g *gatewayBackend) handleGWInspectTxn(w http.ResponseWriter, r *http.Request, txnStr string) {
	txnID, err := strconv.ParseUint(strings.TrimSpace(txnStr), 10, 64)
	if err != nil || txnID == 0 {
		writeJSONError(w, http.StatusBadRequest, "invalid transaction ID")
		return
	}
	if g.coord != nil {
		tx, found, err := g.coord.InspectTransaction(txnID)
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, err.Error())
			return
		}
		if found {
			writeJSON(w, http.StatusOK, tx)
			return
		}
	}
	// Fall back to read-only shard participant intent search when coordinator has no record or is disabled
	topo, clients := g.currentTopology()
	ctx, cancel := context.WithTimeout(r.Context(), gatewayDataOpTimeout)
	defer cancel()
	var participantShards []string
	var matched *explorer.TransactionInspection
	for _, sd := range topo.Shards {
		c := clients[sd.ID]
		if c == nil {
			continue
		}
		if ptxns, err := c.ParticipantTxns(ctx); err == nil {
			for _, tx := range ptxns {
				if tx.TxnID == txnID {
					participantShards = append(participantShards, string(sd.ID))
					cp := tx
					matched = &cp
				}
			}
		}
	}
	if matched != nil {
		matched.ParticipatingShards = participantShards
		matched.CoordinatorAvailable = g.coord != nil
		writeJSON(w, http.StatusOK, matched)
		return
	}
	writeJSONError(w, http.StatusNotFound, "transaction not found in coordinator or active participant intents")
}

func (g *gatewayBackend) handleGWExport(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	consistency, err := parseGWConsistency(q.Get("consistency"))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	maxItems := parseGWBoundedInt(q.Get("max_items"), 250, explorer.MaxExportItems)
	prefix := q.Get("prefix")
	startKey := q.Get("start_key")
	endKey := q.Get("end_key")
	includeStart := parseGWBool(q.Get("include_start"), true)
	includeEnd := parseGWBool(q.Get("include_end"), false)
	shardFilter := strings.TrimSpace(q.Get("shard_id"))

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	w.Header().Set("Content-Type", "application/x-ndjson; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="kvstore-gateway-export.ndjson"`)
	w.WriteHeader(http.StatusOK)

	writtenItems := 0
	writtenBytes := 0
	afterKey := ""
	partial := false
	var unavail []string
	for writtenItems < maxItems && writtenBytes < explorer.MaxExportBytes {
		pageLimit := maxItems - writtenItems
		if pageLimit > explorer.MaxPageSize {
			pageLimit = explorer.MaxPageSize
		}
		res, qerr := g.queryShardsBounded(ctx, shardFilter, prefix, startKey, endKey, afterKey, includeStart, includeEnd, false, false, pageLimit, explorer.DefaultPreviewBytes, consistency)
		if qerr != nil {
			meta, _ := json.Marshal(map[string]any{"_meta": true, "partial": true, "error": qerr.Error()})
			_, _ = w.Write(append(meta, '\n'))
			return
		}
		if res.Partial {
			partial = true
			unavail = res.UnavailableShards
		}
		for _, it := range res.Items {
			line, _ := json.Marshal(it)
			line = append(line, '\n')
			if writtenBytes+len(line) > explorer.MaxExportBytes {
				meta, _ := json.Marshal(map[string]any{"_meta": true, "truncated": true, "exported": writtenItems, "partial": partial, "unavailable_shards": unavail})
				_, _ = w.Write(append(meta, '\n'))
				return
			}
			if _, werr := w.Write(line); werr != nil {
				return
			}
			writtenBytes += len(line)
			writtenItems++
			afterKey = it.Key
		}
		if !res.HasMore || len(res.Items) == 0 {
			break
		}
	}
	meta, _ := json.Marshal(map[string]any{"_meta": true, "completed": true, "exported": writtenItems, "partial": partial, "unavailable_shards": unavail, "consistency": consistency})
	_, _ = w.Write(append(meta, '\n'))
}
