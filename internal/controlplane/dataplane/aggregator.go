package dataplane

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"kvstore/internal/controlplane/cluster"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

var voterEntryRe = regexp.MustCompile(`(\d+):[^\s\]]+`)

// ParseVoterIDs extracts authoritative Raft voter IDs from kvnode's Configuration.String()
// format ("Simplemap[1:addr 2:addr]" or "Joint{old:map[...],new:map[...]}").
// Returns (nil, false) if the config string is absent or unparseable.
func ParseVoterIDs(configStr string) (map[uint64]bool, bool) {
	configStr = strings.TrimSpace(configStr)
	if idx := strings.Index(configStr, "+learners"); idx >= 0 {
		configStr = configStr[:idx]
	}
	if configStr == "" || (!strings.HasPrefix(configStr, "Simple") && !strings.HasPrefix(configStr, "Joint")) {
		return nil, false
	}
	matches := voterEntryRe.FindAllStringSubmatch(configStr, -1)
	if len(matches) == 0 {
		return nil, false
	}
	out := make(map[uint64]bool, len(matches))
	for _, m := range matches {
		if id, err := strconv.ParseUint(m[1], 10, 64); err == nil && id > 0 {
			out[id] = true
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return out, true
}

// AggregatorOptions configures bounded polling, caching, and staleness thresholds.
type AggregatorOptions struct {
	PollInterval time.Duration
	StaleAfter   time.Duration
	WorkerLimit  int
}

type cachedEntry struct {
	orgID         string
	latest        ClusterHealthReport
	lastSuccess   *ClusterHealthReport
	lastSuccessAt *time.Time
}

// Aggregator collects read-only live observations from registered Data Plane
// nodes and gateways, caches last-known state with explicit staleness, and
// produces authoritative ObservationSnapshots for cluster.EvaluateQuorum.
type Aggregator struct {
	clusters     repository.ClusterRepository
	client       *Client
	pollInterval time.Duration
	staleAfter   time.Duration
	sem          chan struct{}

	mu       sync.RWMutex
	inFlight map[string]struct{}
	cache    map[string]*cachedEntry

	bgMu     sync.Mutex
	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup
}

// NewAggregator constructs a bounded Data Plane health/observation aggregator.
func NewAggregator(clusters repository.ClusterRepository, client *Client, opts AggregatorOptions) *Aggregator {
	pollInt := opts.PollInterval
	if pollInt <= 0 {
		pollInt = 10 * time.Second
	}
	staleAfter := opts.StaleAfter
	if staleAfter <= 0 {
		staleAfter = 15 * time.Second
	}
	workers := opts.WorkerLimit
	if workers <= 0 {
		workers = 8
	}
	return &Aggregator{
		clusters:     clusters,
		client:       client,
		pollInterval: pollInt,
		staleAfter:   staleAfter,
		sem:          make(chan struct{}, workers),
		inFlight:     make(map[string]struct{}),
		cache:        make(map[string]*cachedEntry),
	}
}

// Client returns the SSRF-hardened Data Plane HTTP client used by the aggregator.
func (a *Aggregator) Client() *Client {
	if a == nil {
		return nil
	}
	return a.client
}

// Start launches a bounded background polling loop for the provided organization IDs.
// Calling Start is optional; on-demand RefreshCluster works independently.
func (a *Aggregator) Start(parent context.Context, listOrgIDs func(context.Context) ([]string, error)) {
	a.bgMu.Lock()
	defer a.bgMu.Unlock()
	if a.bgCancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(parent)
	a.bgCancel = cancel
	a.bgWG.Add(1)
	go func() {
		defer a.bgWG.Done()
		ticker := time.NewTicker(a.pollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if listOrgIDs == nil {
					continue
				}
				orgIDs, err := listOrgIDs(ctx)
				if err != nil {
					continue
				}
				for _, orgID := range orgIDs {
					page, err := a.clusters.ListClusters(ctx, orgID, repository.ClusterFilter{}, repository.ListOptions{Limit: 100})
					if err != nil {
						continue
					}
					for _, cl := range page.Items {
						if ctx.Err() != nil {
							return
						}
						_, _ = a.RefreshCluster(ctx, orgID, cl.ID)
					}
				}
			}
		}
	}()
}

// Stop cancels background polling and waits for active workers to exit.
func (a *Aggregator) Stop() {
	a.bgMu.Lock()
	cancel := a.bgCancel
	a.bgCancel = nil
	a.bgMu.Unlock()
	if cancel != nil {
		cancel()
	}
	a.bgWG.Wait()
}

func (a *Aggregator) acquireSlot(ctx context.Context) bool {
	select {
	case a.sem <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

func (a *Aggregator) releaseSlot() {
	<-a.sem
}

// RefreshCluster performs a bounded, read-only poll of all registered active nodes
// and optional gateway for (orgID, clusterID), preventing overlapping cycles.
func (a *Aggregator) RefreshCluster(ctx context.Context, orgID, clusterID string) (ClusterHealthReport, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return ClusterHealthReport{}, err
	}
	cfg, err := a.clusters.GetCluster(ctx, orgID, clusterID)
	if err != nil {
		return ClusterHealthReport{}, err
	}
	nodesPage, err := a.clusters.ListClusterNodes(ctx, orgID, clusterID, repository.ListOptions{Limit: 100})
	if err != nil {
		return ClusterHealthReport{}, err
	}

	// Prevent overlapping poll cycles for the same cluster.
	a.mu.Lock()
	if _, busy := a.inFlight[clusterID]; busy {
		cached := a.cache[clusterID]
		if cached != nil && cached.orgID == orgID {
			rep := cached.latest
			a.mu.Unlock()
			rep.Stale = time.Since(rep.ObservedAt) > a.staleAfter
			return rep, nil
		}
		a.mu.Unlock()
		return ClusterHealthReport{
			ClusterID:  clusterID,
			Health:     HealthUnknown,
			Reasons:    []string{"refresh already in progress"},
			ObservedAt: time.Now().UTC(),
		}, nil
	}
	a.inFlight[clusterID] = struct{}{}
	a.mu.Unlock()

	defer func() {
		a.mu.Lock()
		delete(a.inFlight, clusterID)
		a.mu.Unlock()
	}()

	activeNodes := make([]repository.ClusterNode, 0, len(nodesPage.Items))
	for _, n := range nodesPage.Items {
		if n.Status != "removed" {
			activeNodes = append(activeNodes, n)
		}
	}

	nodeResults := make([]NodeHealth, len(activeNodes))
	var wg sync.WaitGroup
	for i, n := range activeNodes {
		wg.Add(1)
		go func(idx int, rn repository.ClusterNode) {
			defer wg.Done()
			if !a.acquireSlot(ctx) {
				nodeResults[idx] = NodeHealth{
					NodeID:     rn.ID,
					RaftNodeID: rn.RaftNodeID,
					Role:       "unknown",
					ObservedAt: time.Now().UTC(),
					Error:      "polling cancelled before slot acquired",
				}
				return
			}
			defer a.releaseSlot()
			nodeResults[idx] = a.pollNode(ctx, rn)
		}(i, n)
	}

	var gwResult *GatewayHealth
	if strings.TrimSpace(cfg.GatewayURL) != "" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !a.acquireSlot(ctx) {
				gwResult = &GatewayHealth{
					ObservedAt: time.Now().UTC(),
					Error:      "polling cancelled before slot acquired",
				}
				return
			}
			defer a.releaseSlot()
			gwResult = a.pollGateway(ctx, cfg.GatewayURL)
		}()
	}
	wg.Wait()

	now := time.Now().UTC()
	report := a.aggregate(cfg, activeNodes, nodeResults, gwResult, now)

	// Preserve distinction between last successful observation and latest failure.
	a.mu.Lock()
	prev := a.cache[clusterID]
	if prev == nil {
		prev = &cachedEntry{orgID: orgID}
		a.cache[clusterID] = prev
	}
	if report.Health == HealthHealthy || report.Health == HealthDegraded {
		t := now
		report.LastSuccessAt = &t
		cp := report
		prev.lastSuccess = &cp
		prev.lastSuccessAt = &t
	} else if prev.lastSuccessAt != nil {
		t := *prev.lastSuccessAt
		report.LastSuccessAt = &t
	}
	prev.latest = report
	a.mu.Unlock()

	return report, nil
}

func (a *Aggregator) pollNode(ctx context.Context, rn repository.ClusterNode) NodeHealth {
	now := time.Now().UTC()
	nh := NodeHealth{
		NodeID:     rn.ID,
		RaftNodeID: rn.RaftNodeID,
		Role:       "unknown",
		ObservedAt: now,
	}
	if strings.TrimSpace(rn.HTTPAddr) == "" {
		nh.Error = "node http_addr is not configured"
		return nh
	}

	st, err := a.client.FetchNodeStatus(ctx, rn.HTTPAddr)
	if err != nil {
		nh.Error = err.Error()
		return nh
	}
	if st.NodeID != uint64(rn.RaftNodeID) {
		nh.Error = fmt.Sprintf("unexpected node_id %d (expected %d)", st.NodeID, rn.RaftNodeID)
		return nh
	}

	isVoter := false
	isLearner := false
	if st.Membership != nil {
		for _, v := range st.Membership.Voters {
			if v.NodeID == st.NodeID {
				isVoter = true
				break
			}
		}
		if !isVoter && st.Membership.Joint {
			for _, v := range st.Membership.OldVoters {
				if v.NodeID == st.NodeID {
					isVoter = true
					break
				}
			}
		}
		for _, l := range st.Membership.Learners {
			if l.NodeID == st.NodeID {
				isLearner = true
				break
			}
		}
	} else {
		voters, okVoters := ParseVoterIDs(st.Config)
		isVoter = okVoters && voters[st.NodeID]
	}

	nh.Reachable = true
	nh.Role = strings.ToLower(strings.TrimSpace(st.Role))
	nh.IsVoter = isVoter
	nh.IsLearner = isLearner
	nh.Term = &st.Term
	nh.Leader = &st.Leader
	nh.HasLeader = &st.HasLeader
	nh.CommitIndex = &st.CommitIndex
	nh.AppliedIndex = &st.LastApplied
	nh.LastLogIndex = &st.LastLogIdx
	nh.SnapshotIndex = &st.SnapshotIdx
	nh.LogLag = &st.LogLag
	nh.KeyCount = &st.KeyCount
	nh.VersionCount = &st.VersionCount
	nh.LatencyEWMAms = &st.LatencyEWMAms
	nh.ErrorRate = &st.ErrorRate
	nh.QueueDepth = &st.QueueDepth
	nh.Membership = st.Membership
	nh.ReplicationProgress = st.ReplicationProgress
	t := time.Now().UTC()
	nh.ObservedAt = t
	nh.LastSuccessAt = &t

	// Optionally enrich with /api/v1/metrics.json counters; failure here does not
	// discard status, and missing counters stay nil.
	if m, err := a.client.FetchNodeMetrics(ctx, rn.HTTPAddr); err == nil {
		if v, ok := m.Counters["ops_total"]; ok {
			nh.OpsTotal = &v
		}
		if v, ok := m.Counters["ops_errors_total"]; ok {
			nh.OpsErrorsTotal = &v
		}
	}
	return nh
}

func (a *Aggregator) pollGateway(ctx context.Context, gatewayURL string) *GatewayHealth {
	now := time.Now().UTC()
	gh := &GatewayHealth{ObservedAt: now}
	gs, err := a.client.FetchGatewayStatus(ctx, gatewayURL)
	if err != nil {
		gh.Error = err.Error()
		return gh
	}
	t := time.Now().UTC()
	gh.Reachable = true
	gh.ShardCount = &gs.ShardCount
	gh.Shards = gs.Shards
	gh.CrossShardTxnEnabled = &gs.CrossShardTxnEnabled
	gh.ObservedAt = t
	gh.LastSuccessAt = &t
	return gh
}

func (a *Aggregator) aggregate(
	cfg repository.Cluster,
	registered []repository.ClusterNode,
	results []NodeHealth,
	gw *GatewayHealth,
	now time.Time,
) ClusterHealthReport {
	rep := ClusterHealthReport{
		ClusterID:  cfg.ID,
		Nodes:      results,
		Gateway:    gw,
		ObservedAt: now,
	}

	if len(registered) == 0 {
		rep.Health = HealthUnknown
		rep.Reasons = []string{"no registered nodes"}
		return rep
	}

	var reachable, votersHealthy, leaders int
	var leaderID int64
	var maxTerm, maxCommit, maxApplied, maxLag uint64
	var hasCommit, hasApplied, hasLag bool
	seenRaftIDs := make(map[int64]bool, len(results))

	var bestMem *MembershipInfo
	var bestMemTerm uint64
	var bestMemIsLeader bool
	for _, nh := range results {
		if seenRaftIDs[nh.RaftNodeID] {
			rep.Reasons = append(rep.Reasons, fmt.Sprintf("duplicate raft_node_id %d", nh.RaftNodeID))
			continue
		}
		seenRaftIDs[nh.RaftNodeID] = true
		if !nh.Reachable {
			rep.Reasons = append(rep.Reasons, fmt.Sprintf("node %d unreachable: %s", nh.RaftNodeID, nh.Error))
			continue
		}
		reachable++
		if nh.IsVoter && (nh.Role == "leader" || nh.Role == "follower") {
			votersHealthy++
		}
		if nh.Role == "leader" {
			leaders++
			leaderID = nh.RaftNodeID
		}
		if nh.Term != nil && *nh.Term > maxTerm {
			maxTerm = *nh.Term
		}
		if nh.Membership != nil {
			term := uint64(0)
			if nh.Term != nil {
				term = *nh.Term
			}
			isL := nh.Role == "leader"
			if bestMem == nil || (isL && !bestMemIsLeader) || (isL == bestMemIsLeader && term >= bestMemTerm) {
				bestMem = nh.Membership
				bestMemTerm = term
				bestMemIsLeader = isL
			}
		}
		if nh.CommitIndex != nil && (!hasCommit || *nh.CommitIndex > maxCommit) {
			maxCommit = *nh.CommitIndex
			hasCommit = true
		}
		if nh.AppliedIndex != nil && (!hasApplied || *nh.AppliedIndex > maxApplied) {
			maxApplied = *nh.AppliedIndex
			hasApplied = true
		}
		if nh.LogLag != nil && (!hasLag || *nh.LogLag > maxLag) {
			maxLag = *nh.LogLag
			hasLag = true
		}
	}

	if reachable > 0 {
		rep.Term = &maxTerm
	}
	if hasCommit {
		rep.CommitIndex = &maxCommit
	}
	if hasApplied {
		rep.AppliedIndex = &maxApplied
	}
	if hasLag {
		rep.MaxLogLag = &maxLag
	}
	if leaders == 1 {
		rep.LeaderNodeID = &leaderID
	}
	if bestMem != nil {
		rep.ObservedMembership = bestMem
	}

	requiredQuorum := cfg.ReplicationFactor/2 + 1
	switch {
	case reachable == 0:
		rep.Health = HealthUnavailable
		rep.PollingError = "all registered nodes are unreachable"
	case leaders > 1:
		rep.Health = HealthDegraded
		rep.Reasons = append(rep.Reasons, fmt.Sprintf("conflicting leaders observed (%d)", leaders))
	case leaders == 0 || votersHealthy < requiredQuorum:
		rep.Health = HealthDegraded
		rep.Reasons = append(rep.Reasons, fmt.Sprintf("quorum not established (healthy voters=%d, required=%d, leaders=%d)", votersHealthy, requiredQuorum, leaders))
	case reachable < len(registered) || votersHealthy < cfg.ReplicationFactor:
		rep.Health = HealthDegraded
	case gw != nil && !gw.Reachable:
		rep.Health = HealthDegraded
		rep.Reasons = append(rep.Reasons, "gateway unreachable: "+gw.Error)
	default:
		rep.Health = HealthHealthy
	}
	return rep
}

// GetCachedHealth returns the latest cached observation for (orgID, clusterID),
// explicitly marking Stale=true if older than staleAfter.
func (a *Aggregator) GetCachedHealth(ctx context.Context, orgID, clusterID string, now time.Time) (ClusterHealthReport, bool, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return ClusterHealthReport{}, false, err
	}
	if _, err := a.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
		return ClusterHealthReport{}, false, err
	}
	a.mu.RLock()
	ce := a.cache[clusterID]
	if ce == nil || ce.orgID != orgID {
		a.mu.RUnlock()
		return ClusterHealthReport{}, false, nil
	}
	rep := ce.latest
	a.mu.RUnlock()
	if now.Sub(rep.ObservedAt) > a.staleAfter {
		rep.Stale = true
	}
	return rep, true, nil
}

// BuildObservationSnapshot converts a validated live ClusterHealthReport into a
// cluster.ObservationSnapshot for cluster.EvaluateQuorum.
func (a *Aggregator) BuildObservationSnapshot(rep ClusterHealthReport) *cluster.ObservationSnapshot {
	nodes := make([]cluster.NodeObservation, 0, len(rep.Nodes))
	for _, nh := range rep.Nodes {
		obs := cluster.NodeObservation{
			RaftNodeID: nh.RaftNodeID,
			Reachable:  nh.Reachable,
			Role:       nh.Role,
			IsVoter:    nh.IsVoter,
			ObservedAt: nh.ObservedAt,
			Error:      nh.Error,
		}
		if nh.Term != nil {
			obs.Term = *nh.Term
		}
		if nh.CommitIndex != nil {
			obs.CommitIndex = *nh.CommitIndex
		}
		if nh.AppliedIndex != nil {
			obs.AppliedIndex = *nh.AppliedIndex
		}
		nodes = append(nodes, obs)
	}
	return &cluster.ObservationSnapshot{
		ClusterID:  rep.ClusterID,
		CapturedAt: rep.ObservedAt,
		MaxAge:     a.staleAfter,
		Nodes:      nodes,
	}
}
