package dataplane_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"kvstore/internal/controlplane/cluster"
	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

func TestSSRFAndNetworkPolicy(t *testing.T) {
	strictClient := dataplane.NewClient(dataplane.ClientOptions{
		Timeout: 500 * time.Millisecond,
		Policy:  dataplane.NetworkPolicy{}, // default: deny loopback, link-local, metadata, private
	})

	cases := []struct {
		name string
		url  string
		want error
	}{
		{"bad_scheme_file", "file:///etc/passwd", dataplane.ErrEndpointRejected},
		{"bad_scheme_ftp", "ftp://10.0.0.1:21", dataplane.ErrEndpointRejected},
		{"embedded_creds", "http://user:pass@example.com:8081", dataplane.ErrEndpointRejected},
		{"loopback_v4", "http://127.0.0.1:8081", dataplane.ErrEndpointRejected},
		{"loopback_v6", "http://[::1]:8081", dataplane.ErrEndpointRejected},
		{"cloud_metadata_aws", "http://169.254.169.254/latest/meta-data/", dataplane.ErrEndpointRejected},
		{"cloud_metadata_aliyun", "http://100.100.100.200/latest/meta-data/", dataplane.ErrEndpointRejected},
		{"cloud_metadata_v6", "http://[fd00:ec2::254]/latest/meta-data/", dataplane.ErrEndpointRejected},
		{"private_10", "http://10.0.0.5:8081", dataplane.ErrEndpointRejected},
		{"private_172", "http://172.16.0.5:8081", dataplane.ErrEndpointRejected},
		{"private_192", "http://192.168.1.5:8081", dataplane.ErrEndpointRejected},
		{"cgnat_100", "http://100.64.0.5:8081", dataplane.ErrEndpointRejected},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := strictClient.FetchNodeStatus(context.Background(), tc.url)
			if !errors.Is(err, tc.want) {
				t.Fatalf("url=%s: got err=%v, want %v", tc.url, err, tc.want)
			}
		})
	}

	// Cloud metadata must stay rejected even when AllowLoopback or broad private CIDR is set.
	permissiveCIDRs, _ := dataplane.ParseAllowedCIDRs("10.0.0.0/8")
	if err := dataplane.ValidateIP(net.ParseIP("169.254.169.254"), dataplane.NetworkPolicy{
		AllowLoopback: true,
		AllowedCIDRs:  permissiveCIDRs,
	}); !errors.Is(err, dataplane.ErrEndpointRejected) {
		t.Fatalf("cloud metadata IP must always be rejected, got %v", err)
	}

	// DNS resolution failure & DNS rebinding protection.
	rebindClient := dataplane.NewClient(dataplane.ClientOptions{
		Timeout: 500 * time.Millisecond,
		Policy: dataplane.NetworkPolicy{
			Resolver: func(ctx context.Context, host string) ([]net.IPAddr, error) {
				if host == "nxdomain.invalid" {
					return nil, errors.New("no such host")
				}
				// Simulate DNS rebinding returning loopback for an external hostname.
				return []net.IPAddr{{IP: net.ParseIP("127.0.0.1")}}, nil
			},
		},
	})
	if _, err := rebindClient.FetchNodeStatus(context.Background(), "http://nxdomain.invalid:8081"); !errors.Is(err, dataplane.ErrUnreachable) {
		t.Fatalf("DNS failure expected ErrUnreachable, got %v", err)
	}
	if _, err := rebindClient.FetchNodeStatus(context.Background(), "http://rebind.attacker.example:8081"); !errors.Is(err, dataplane.ErrEndpointRejected) {
		t.Fatalf("DNS rebinding to loopback expected ErrEndpointRejected, got %v", err)
	}
}

func TestClientValidationAndFailureModes(t *testing.T) {
	loopClient := dataplane.NewClient(dataplane.ClientOptions{
		Timeout:          300 * time.Millisecond,
		MaxResponseBytes: 1024,
		Policy:           dataplane.NetworkPolicy{AllowLoopback: true},
	})

	// 1. Redirects must be rejected.
	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
	}))
	defer redirSrv.Close()
	if _, err := loopClient.FetchNodeStatus(context.Background(), redirSrv.URL); !errors.Is(err, dataplane.ErrEndpointRejected) {
		t.Fatalf("redirect expected ErrEndpointRejected, got %v", err)
	}

	// 2. Malformed JSON.
	badJSON := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("{not json"))
	}))
	defer badJSON.Close()
	if _, err := loopClient.FetchNodeStatus(context.Background(), badJSON.URL); !errors.Is(err, dataplane.ErrInvalidResponse) {
		t.Fatalf("malformed JSON expected ErrInvalidResponse, got %v", err)
	}

	// 3. Oversized response.
	bigSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"node_id":1,"role":"leader","pad":"` + strings.Repeat("a", 2048) + `"}`))
	}))
	defer bigSrv.Close()
	if _, err := loopClient.FetchNodeStatus(context.Background(), bigSrv.URL); !errors.Is(err, dataplane.ErrInvalidResponse) {
		t.Fatalf("oversized response expected ErrInvalidResponse, got %v", err)
	}

	// 4. Timeout & cancellation.
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(600 * time.Millisecond)
		_, _ = w.Write([]byte(`{"node_id":1,"role":"leader"}`))
	}))
	defer slowSrv.Close()
	if _, err := loopClient.FetchNodeStatus(context.Background(), slowSrv.URL); !errors.Is(err, dataplane.ErrUnreachable) {
		t.Fatalf("timeout expected ErrUnreachable, got %v", err)
	}

	// 5. Auth error (401/403).
	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer authSrv.Close()
	if _, err := loopClient.FetchNodeStatus(context.Background(), authSrv.URL); !errors.Is(err, dataplane.ErrUnauthorized) {
		t.Fatalf("401 expected ErrUnauthorized, got %v", err)
	}
}

func makeMockNodeServer(t *testing.T, st dataplane.NodeStatus, includeMetrics bool) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/status", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		_ = json.NewEncoder(w).Encode(st)
	})
	if includeMetrics {
		mux.HandleFunc("/api/v1/metrics.json", func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewEncoder(w).Encode(dataplane.MetricsSnapshot{
				Timestamp: time.Now().UTC(),
				UptimeSec: st.Uptime,
				Counters:  map[string]uint64{"ops_total": 42, "ops_errors_total": 1},
			})
		})
	} else {
		mux.HandleFunc("/api/v1/metrics.json", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNotFound)
		})
	}
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func setupTestClusterInDB(t *testing.T, nodeURLs []string, gwURL string) (*db.DB, string, string) {
	t.Helper()
	ctx := context.Background()
	d, err := db.Open(ctx, config.DriverSQLite, filepath.Join(t.TempDir(), "dp.db"))
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := migrations.Run(ctx, d.SQL, config.DriverSQLite); err != nil {
		t.Fatalf("migrations.Run: %v", err)
	}
	org, err := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "DP Org", Slug: "dp-org"})
	if err != nil {
		t.Fatalf("CreateOrganization: %v", err)
	}
	proj, err := d.CreateProject(ctx, org.ID, repository.CreateProjectInput{Name: "DP Proj", Slug: "dp-proj"})
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	env, err := d.CreateEnvironment(ctx, org.ID, proj.ID, repository.CreateEnvironmentInput{Name: "dev", Kind: "development"})
	if err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}
	cl, err := d.CreateCluster(ctx, org.ID, repository.CreateClusterInput{
		ProjectID:         proj.ID,
		EnvironmentID:     env.ID,
		Name:              "DP Cluster",
		Slug:              "dp-cluster",
		GatewayURL:        gwURL,
		ReplicationFactor: len(nodeURLs),
	})
	if err != nil {
		t.Fatalf("CreateCluster: %v", err)
	}
	for i, u := range nodeURLs {
		if _, err := d.CreateClusterNode(ctx, org.ID, cl.ID, repository.CreateNodeInput{
			RaftNodeID: int64(i + 1),
			Name:       fmt.Sprintf("node-%d", i+1),
			TCPAddr:    fmt.Sprintf("127.0.0.1:%d", 9001+i),
			HTTPAddr:   u,
		}); err != nil {
			t.Fatalf("CreateClusterNode %d: %v", i+1, err)
		}
	}
	return d, org.ID, cl.ID
}

func TestAggregatorLiveHealthMetricsAndQuorumIntegration(t *testing.T) {
	cfgStr := "Simplemap[1:127.0.0.1:9001 2:127.0.0.1:9002 3:127.0.0.1:9003]"
	n1 := makeMockNodeServer(t, dataplane.NodeStatus{
		NodeID: 1, Role: "leader", Term: 5, Leader: 1, HasLeader: true,
		CommitIndex: 100, LastApplied: 100, LastLogIdx: 100, Config: cfgStr,
		KeyCount: 12, VersionCount: 20, LatencyEWMAms: 1.5, ErrorRate: 0.01, QueueDepth: 2,
	}, true)
	n2 := makeMockNodeServer(t, dataplane.NodeStatus{
		NodeID: 2, Role: "follower", Term: 5, Leader: 1, HasLeader: true,
		CommitIndex: 100, LastApplied: 99, LastLogIdx: 100, Config: cfgStr,
	}, false) // no metrics -> OpsTotal must stay nil!
	n3 := makeMockNodeServer(t, dataplane.NodeStatus{
		NodeID: 3, Role: "follower", Term: 5, Leader: 1, HasLeader: true,
		CommitIndex: 100, LastApplied: 100, LastLogIdx: 100, Config: cfgStr,
	}, true)
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(dataplane.GatewayStatus{
			ShardCount: 2, CrossShardTxnEnabled: true,
			Shards: []dataplane.GatewayShardInfo{{ID: "shard-a"}, {ID: "shard-b"}},
		})
	}))
	defer gw.Close()

	d, orgID, clID := setupTestClusterInDB(t, []string{n1.URL, n2.URL, n3.URL}, gw.URL)
	client := dataplane.NewClient(dataplane.ClientOptions{
		Timeout: 1 * time.Second,
		Policy:  dataplane.NetworkPolicy{AllowLoopback: true},
	})
	agg := dataplane.NewAggregator(d, client, dataplane.AggregatorOptions{
		PollInterval: 50 * time.Millisecond,
		StaleAfter:   5 * time.Second,
		WorkerLimit:  4,
	})

	ctx := context.Background()
	rep, err := agg.RefreshCluster(ctx, orgID, clID)
	if err != nil {
		t.Fatalf("RefreshCluster: %v", err)
	}
	if rep.Health != dataplane.HealthHealthy || rep.LeaderNodeID == nil || *rep.LeaderNodeID != 1 || *rep.Term != 5 {
		t.Fatalf("unexpected healthy report: %+v", rep)
	}
	if rep.Gateway == nil || !rep.Gateway.Reachable || *rep.Gateway.ShardCount != 2 {
		t.Fatalf("unexpected gateway report: %+v", rep.Gateway)
	}
	// Verify node 2 did NOT fabricate OpsTotal when /api/v1/metrics.json returned 404.
	if rep.Nodes[1].OpsTotal != nil {
		t.Fatalf("expected nil OpsTotal when metrics endpoint unavailable, got %v", *rep.Nodes[1].OpsTotal)
	}

	// Integrate with EvaluateQuorum -> healthy cluster allows OpRestart!
	clCfg, _ := d.GetCluster(ctx, orgID, clID)
	nodesPage, _ := d.ListClusterNodes(ctx, orgID, clID, repository.ListOptions{Limit: 10})
	snap := agg.BuildObservationSnapshot(rep)
	dec := cluster.EvaluateQuorum(clCfg, nodesPage.Items, snap, cluster.OpRestart, time.Now().UTC())
	if !dec.Allowed || dec.HealthyVoters != 3 || dec.RequiredQuorum != 2 {
		t.Fatalf("expected EvaluateQuorum to allow OpRestart, got %+v", dec)
	}

	// Stale cache detection & fail-closed quorum.
	cached, ok, err := agg.GetCachedHealth(ctx, orgID, clID, time.Now().UTC().Add(30*time.Second))
	if err != nil || !ok || !cached.Stale {
		t.Fatalf("expected stale cached health, got ok=%v stale=%v err=%v", ok, cached.Stale, err)
	}
	decStale := cluster.EvaluateQuorum(clCfg, nodesPage.Items, agg.BuildObservationSnapshot(cached), cluster.OpRestart, time.Now().UTC().Add(30*time.Second))
	if decStale.Allowed {
		t.Fatalf("stale snapshot must be rejected by EvaluateQuorum")
	}

	// Cross-tenant rejection on RefreshCluster & GetCachedHealth.
	otherCtx := tenancy.WithScope(ctx, tenancy.Scope{OrgID: "org_other", AuthType: "jwt"})
	if _, err := agg.RefreshCluster(otherCtx, orgID, clID); !errors.Is(err, tenancy.ErrForbidden) {
		t.Fatalf("cross-tenant RefreshCluster expected ErrForbidden, got %v", err)
	}
}

func TestAggregatorFailureScenariosAndBackgroundPolling(t *testing.T) {
	cfgStr := "Simplemap[1:127.0.0.1:9001 2:127.0.0.1:9002 3:127.0.0.1:9003]"
	// Unexpected node ID on node 1 (reports node_id=99), conflicting leader on node 2 & 3!
	n1 := makeMockNodeServer(t, dataplane.NodeStatus{NodeID: 99, Role: "leader", Term: 2, Config: cfgStr}, false)
	n2 := makeMockNodeServer(t, dataplane.NodeStatus{NodeID: 2, Role: "leader", Term: 2, Config: cfgStr}, false)
	n3 := makeMockNodeServer(t, dataplane.NodeStatus{NodeID: 3, Role: "leader", Term: 2, Config: cfgStr}, false)

	d, orgID, clID := setupTestClusterInDB(t, []string{n1.URL, n2.URL, n3.URL}, "")
	client := dataplane.NewClient(dataplane.ClientOptions{
		Timeout: 1 * time.Second,
		Policy:  dataplane.NetworkPolicy{AllowLoopback: true},
	})
	agg := dataplane.NewAggregator(d, client, dataplane.AggregatorOptions{
		PollInterval: 30 * time.Millisecond,
		StaleAfter:   5 * time.Second,
		WorkerLimit:  2,
	})

	ctx := context.Background()
	rep, err := agg.RefreshCluster(ctx, orgID, clID)
	if err != nil {
		t.Fatalf("RefreshCluster: %v", err)
	}
	if rep.Nodes[0].Reachable || !strings.Contains(rep.Nodes[0].Error, "unexpected node_id") {
		t.Fatalf("expected unexpected node_id rejection, got %+v", rep.Nodes[0])
	}
	if rep.Health != dataplane.HealthDegraded || rep.LeaderNodeID != nil {
		t.Fatalf("expected degraded health with nil LeaderNodeID on split-brain, got %+v", rep)
	}
	clCfg, _ := d.GetCluster(ctx, orgID, clID)
	nodesPage, _ := d.ListClusterNodes(ctx, orgID, clID, repository.ListOptions{Limit: 10})
	if dec := cluster.EvaluateQuorum(clCfg, nodesPage.Items, agg.BuildObservationSnapshot(rep), cluster.OpStop, time.Now().UTC()); dec.Allowed {
		t.Fatalf("split-brain + unexpected node ID must fail closed in EvaluateQuorum")
	}

	// Concurrent polling & clean background Start/Stop cancellation.
	var pollHits atomic.Int32
	agg.Start(ctx, func(c context.Context) ([]string, error) {
		pollHits.Add(1)
		return []string{orgID}, nil
	})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = agg.RefreshCluster(ctx, orgID, clID)
		}()
	}
	wg.Wait()
	time.Sleep(80 * time.Millisecond)
	agg.Stop()
	if pollHits.Load() == 0 {
		t.Fatalf("expected background poller to run at least once")
	}
}
