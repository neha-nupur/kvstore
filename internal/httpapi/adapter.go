package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"kvstore/internal/ai"
	"kvstore/internal/metrics"
	"kvstore/internal/raft"
)

// adapter is the one place internal/httpapi bridges the raft/storage/
// client/metrics world to the ai package's narrow, dependency-free
// interfaces (ai.Executor, ai.StatsProvider). Keeping this translation in
// one small file makes it easy to audit exactly what the AI layer can see
// and do to the cluster.
type adapter struct {
	cfg Config
}

func newAdapter(cfg Config) *adapter {
	return &adapter{cfg: cfg}
}

// ---- ai.Executor -----------------------------------------------------
//
// Every method here is either a local, informational read of this node's
// own raft/storage state (safe regardless of leadership — it's exactly
// what /api/v1/status reports) or goes through the same leader-seeking
// internal/client.Client the KV REST handlers use, so the NL query engine
// never has a different consistency story than the REST API.

func (a *adapter) Get(ctx context.Context, key string) (string, bool, error) {
	val, found, err := a.cfg.KV.Get(ctx, key)
	return string(val), found, err
}

func (a *adapter) Put(ctx context.Context, key, value string) error {
	return a.cfg.KV.Put(ctx, key, []byte(value))
}

func (a *adapter) Delete(ctx context.Context, key string) error {
	return a.cfg.KV.Delete(ctx, key)
}

func (a *adapter) KeyCount(ctx context.Context) (int, error) {
	return a.cfg.Engine.Store().KeyCount(), nil
}

func (a *adapter) StatusText(ctx context.Context) (string, error) {
	st := a.cfg.Node.StatusSnapshot()
	return fmt.Sprintf(
		"id=%d role=%s term=%d leader=%d hasLeader=%v commit=%d applied=%d lastLog=%d snapshot=%d config=%s",
		st.ID, st.Role, st.Term, st.Leader, st.HasLeader,
		st.CommitIndex, st.LastApplied, st.LastLogIdx, st.SnapshotIdx, st.Config.String(),
	), nil
}

func (a *adapter) LeaderID(ctx context.Context) (uint64, bool, error) {
	st := a.cfg.Node.StatusSnapshot()
	return uint64(st.Leader), st.HasLeader, nil
}

func (a *adapter) RecentAnomalies(ctx context.Context) []ai.Insight {
	if a.cfg.AI == nil {
		return nil
	}
	all := a.cfg.AI.RecentInsights(50)
	out := make([]ai.Insight, 0, len(all))
	for _, ins := range all {
		if ins.Kind == "anomaly" {
			out = append(out, ins)
		}
	}
	return out
}

func (a *adapter) CurrentRecommendation(ctx context.Context) ai.Recommendation {
	if a.cfg.AI == nil {
		return ai.Recommendation{}
	}
	return a.cfg.AI.CurrentRecommendation()
}

func (a *adapter) Forecast(ctx context.Context, series string, horizonTicks int) (ai.Forecast, bool) {
	if a.cfg.AI == nil {
		return ai.Forecast{}, false
	}
	return a.cfg.AI.Forecast(series, horizonTicks)
}

// ---- ai.StatsProvider --------------------------------------------------

func (a *adapter) MetricsSnapshot() metrics.Snapshot {
	return a.cfg.Metrics.Snapshot()
}

func (a *adapter) VersionCount() int {
	return a.cfg.Engine.Store().VersionCount()
}

// nodeStatusJSON is the wire format for GET /api/v1/status. It doubles as
// the payload peers.go fetches from every configured peer, so a node's own
// self-reported health (computed from ITS OWN metrics registry — never
// estimated by whoever is asking) is what feeds the leadership advisor,
// exactly as designed in PLAN.md §6.1.
type nodeStatusJSON struct {
	NodeID       uint64  `json:"node_id"`
	Role         string  `json:"role"`
	Term         uint64  `json:"term"`
	Leader       uint64  `json:"leader"`
	HasLeader    bool    `json:"has_leader"`
	CommitIndex  uint64  `json:"commit_index"`
	LastApplied  uint64  `json:"last_applied"`
	LastLogIdx   uint64  `json:"last_log_index"`
	SnapshotIdx  uint64  `json:"snapshot_index"`
	Config       string  `json:"config"`
	VersionCount int     `json:"version_count"`
	KeyCount     int     `json:"key_count"`
	Uptime       float64 `json:"uptime_seconds"`

	// Self-reported health, read directly off this node's own metrics
	// registry — this is the data peers.go trusts when it polls us.
	LatencyEWMAms       float64                   `json:"latency_ewma_ms"`
	ErrorRate           float64                   `json:"error_rate"`
	QueueDepth          float64                   `json:"queue_depth"`
	LogLag              uint64                    `json:"log_lag"`
	Membership          *membershipJSON           `json:"membership,omitempty"`
	ReplicationProgress []replicationProgressJSON `json:"replication_progress,omitempty"`
}

type replicationProgressJSON struct {
	NodeID     uint64 `json:"node_id"`
	Addr       string `json:"addr"`
	Role       string `json:"role"`
	MatchIndex uint64 `json:"match_index"`
	NextIndex  uint64 `json:"next_index"`
	Lag        uint64 `json:"lag"`
}

type membershipMemberJSON struct {
	NodeID uint64 `json:"node_id"`
	Addr   string `json:"addr"`
	Role   string `json:"role"`
}

type membershipJSON struct {
	Voters    []membershipMemberJSON `json:"voters"`
	OldVoters []membershipMemberJSON `json:"old_voters,omitempty"`
	Learners  []membershipMemberJSON `json:"learners"`
	Joint     bool                   `json:"joint"`
}

func mapToSortedMembers(m map[raft.NodeID]string, role string) []membershipMemberJSON {
	out := make([]membershipMemberJSON, 0, len(m))
	for id, addr := range m {
		out = append(out, membershipMemberJSON{
			NodeID: uint64(id),
			Addr:   addr,
			Role:   role,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].NodeID < out[j].NodeID
	})
	return out
}

func buildMembershipJSON(cfg raft.Configuration) *membershipJSON {
	return &membershipJSON{
		Voters:    mapToSortedMembers(cfg.Voters, "voter"),
		OldVoters: mapToSortedMembers(cfg.OldVoters, "old_voter"),
		Learners:  mapToSortedMembers(cfg.Learners, "learner"),
		Joint:     cfg.Joint,
	}
}

func buildReplicationProgressJSON(st raft.Status) []replicationProgressJSON {
	if st.Role != raft.Leader || len(st.ReplicationProgress) == 0 {
		return nil
	}
	members := st.Config.AllMembers()
	out := make([]replicationProgressJSON, 0, len(st.ReplicationProgress))
	for id, prog := range st.ReplicationProgress {
		role := "voter"
		if st.Config.IsLearner(id) {
			role = "learner"
		} else if !st.Config.IsVoter(id) {
			continue
		}
		var lag uint64
		if st.LastLogIdx > prog.MatchIndex {
			lag = st.LastLogIdx - prog.MatchIndex
		}
		out = append(out, replicationProgressJSON{
			NodeID:     uint64(id),
			Addr:       members[id],
			Role:       role,
			MatchIndex: prog.MatchIndex,
			NextIndex:  prog.NextIndex,
			Lag:        lag,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].NodeID < out[j].NodeID
	})
	if len(out) == 0 {
		return nil
	}
	return out
}

func (a *adapter) localStatusJSON() nodeStatusJSON {
	st := a.cfg.Node.StatusSnapshot()
	snap := a.cfg.Metrics.Snapshot()

	hist := snap.Histograms["op_latency_ms"]
	total := snap.Counters["ops_total"]
	errs := snap.Counters["ops_errors_total"]
	var errRate float64
	if total > 0 {
		errRate = float64(errs) / float64(total)
	}

	return nodeStatusJSON{
		NodeID: uint64(st.ID), Role: st.Role.String(), Term: st.Term,
		Leader: uint64(st.Leader), HasLeader: st.HasLeader,
		CommitIndex: st.CommitIndex, LastApplied: st.LastApplied,
		LastLogIdx: st.LastLogIdx, SnapshotIdx: st.SnapshotIdx,
		Config:       st.Config.String(),
		VersionCount: a.cfg.Engine.Store().VersionCount(),
		KeyCount:     a.cfg.Engine.Store().KeyCount(),
		Uptime:       snap.UptimeSec,

		LatencyEWMAms:       hist.EWMA,
		ErrorRate:           errRate,
		QueueDepth:          snap.Gauges["inflight_ops"],
		LogLag:              st.LastLogIdx - st.CommitIndex,
		Membership:          buildMembershipJSON(st.Config),
		ReplicationProgress: buildReplicationProgressJSON(st),
	}
}

// NodeObservations implements ai.StatsProvider. It always includes this
// node's own (accurate, locally-measured) observation, plus one per
// configured peer HTTP address, fetched live over HTTP with a short
// timeout. A peer that doesn't respond in time is reported IsReachable:
// false, which the advisor's scoring already treats as "never a leadership
// candidate" (see internal/ai/advisor.go). If Config.PeerHTTP is empty,
// this degenerates to "just myself" — a safe, correct, documented behavior
// (PLAN.md §6.1), not a bug.
func (a *adapter) NodeObservations() []ai.NodeObservation {
	self := a.localStatusJSON()
	out := []ai.NodeObservation{{
		NodeID: self.NodeID, IsLeader: self.HasLeader && self.Leader == self.NodeID,
		IsReachable: true, Term: self.Term, LogLag: self.LogLag,
		LatencyEWMA: self.LatencyEWMAms, ErrorRate: self.ErrorRate, QueueDepth: self.QueueDepth,
	}}

	bearer := mintPeerStatusToken(a.cfg)
	for id, addr := range a.cfg.PeerHTTP {
		if id == a.cfg.SelfID {
			continue
		}
		obs := ai.NodeObservation{NodeID: id}
		peer, err := fetchPeerStatusWithAuth(context.Background(), a.cfg.HTTPClient, peerURL(addr, a.cfg.TLSConfig != nil), false, bearer)
		if err != nil {
			obs.IsReachable = false
		} else {
			obs.IsReachable = true
			obs.IsLeader = peer.HasLeader && peer.Leader == id
			obs.Term = peer.Term
			obs.LogLag = peer.LogLag
			obs.LatencyEWMA = peer.LatencyEWMAms
			obs.ErrorRate = peer.ErrorRate
			obs.QueueDepth = peer.QueueDepth
		}
		out = append(out, obs)
	}
	return out
}

func peerURL(addr string, useTLS bool) string {
	addr = strings.TrimSpace(addr)
	if strings.HasPrefix(addr, "http://") || strings.HasPrefix(addr, "https://") {
		return strings.TrimRight(addr, "/")
	}
	if useTLS {
		return "https://" + addr
	}
	return "http://" + addr
}

func noRedirectHTTPClient(hc *http.Client) *http.Client {
	if hc == nil {
		return &http.Client{
			Timeout: 1500 * time.Millisecond,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	cp := *hc
	cp.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &cp
}

func fetchPeerStatus(hc *http.Client, baseOrAddr string) (*nodeStatusJSON, error) {
	ctx, cancel := context.WithTimeout(context.Background(), noRedirectHTTPClient(hc).Timeout)
	defer cancel()
	return fetchPeerStatusContext(ctx, hc, baseOrAddr, false)
}

func fetchPeerStatusContext(ctx context.Context, hc *http.Client, baseOrAddr string, useTLS bool) (*nodeStatusJSON, error) {
	return fetchPeerStatusWithAuth(ctx, hc, baseOrAddr, useTLS, "")
}

func fetchPeerStatusWithAuth(ctx context.Context, hc *http.Client, baseOrAddr string, useTLS bool, bearerToken string) (*nodeStatusJSON, error) {
	client := noRedirectHTTPClient(hc)
	if _, hasDeadline := ctx.Deadline(); !hasDeadline && client.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, client.Timeout)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, peerURL(baseOrAddr, useTLS)+"/api/v1/status", nil)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(bearerToken) != "" {
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(bearerToken))
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return nil, fmt.Errorf("httpapi: unexpected redirect (%d) from peer %s", resp.StatusCode, baseOrAddr)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("httpapi: peer %s returned status %d", baseOrAddr, resp.StatusCode)
	}
	var out nodeStatusJSON
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}
