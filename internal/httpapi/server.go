// Package httpapi exposes the cluster over HTTP: a JSON REST API for KV
// operations, cluster/metrics status, the AI subsystem, a Server-Sent
// Events stream for live updates, and an embedded browser dashboard.
//
// This package is deliberately the one place allowed to depend on
// raft/storage/transport/client/metrics/ai all at once — it's the
// integration layer, not core logic. KV operations are forwarded through
// internal/client (the same leader-discovery/redirect code path kvctl
// uses) rather than reimplemented here, so this package adds a protocol
// translation, not a second consensus-aware client.
package httpapi

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"

	"kvstore/internal/ai"
	"kvstore/internal/dpauth"
	"kvstore/internal/metrics"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
	"kvstore/internal/transport"
)

// kvBackend is the minimal surface handlers_kv.go needs to serve KV
// requests. *client.Client satisfies it directly; internal/shard's future
// gateway backend (see PLAN.md §6.3) will satisfy it too, letting
// handlers_kv.go be reused unmodified by cmd/kvgateway.
type kvBackend interface {
	Get(ctx context.Context, key string) ([]byte, bool, error)
	Put(ctx context.Context, key string, value []byte) error
	Delete(ctx context.Context, key string) error
	Txn(ctx context.Context, ops []transport.KVOp) error
}

// Config bundles everything a Server needs. Node/Engine/Metrics are always
// required (informational/local status reporting and instrumentation); AI
// is optional (nil disables every /api/v1/ai/* route, which then return
// 404 rather than panicking); PeerHTTP enables cross-node telemetry for the
// leadership advisor (see peers.go) and may be nil/empty.
type Config struct {
	Listen   string
	Node     *raft.Node
	Engine   *storage.Engine
	KV       kvBackend
	Metrics  *metrics.Registry
	AI       *ai.Engine
	PeerHTTP map[uint64]string // raft NodeID -> this node's HTTP address, for peer polling
	SelfID   uint64

	// HTTPClient is used for peer status polling; overridable in tests to
	// point at httptest servers instead of real network addresses.
	HTTPClient *http.Client

	// AdminSecret configures HMAC-SHA256 authentication for mutating cluster
	// administration endpoints (/api/v1/cluster/* and POST /api/v1/ai/transfer).
	// When empty, all mutating admin endpoints fail closed.
	AdminSecret string

	// AdminAllowInsecureHTTP permits plain HTTP admin requests from non-loopback
	// addresses (for controlled lab/container testing only).
	AdminAllowInsecureHTTP bool

	// ClientAuth enforces scoped offline authentication for Data Plane client
	// and monitoring endpoints when non-nil (or when RequireClientAuth is true).
	// Completely separate from AdminSecret HMAC authentication.
	ClientAuth              *dpauth.Verifier
	RequireClientAuth       bool
	ClientAllowInsecureHTTP bool
	ClientAuthAuthority     *dpauth.Authority
	PeerStatusToken         string
	ExplorerCursorSecret    string
	ExplorerRateLimitPerMin int
	ShardID                 string

	// TLSConfig enables HTTPS on the HTTP API server when non-nil.
	TLSConfig *tls.Config
}

// Server is one node's HTTP surface: REST API, SSE hub, and dashboard.
type Server struct {
	cfg         Config
	hub         *sseHub
	mux         *http.ServeMux
	http        *http.Server
	nonces      *adminNonceCache
	dataLimiter *dataRateLimiter
	cursorKey   string
	confMu      sync.Mutex

	adapter *adapter // implements ai.Executor + ai.StatsProvider

	listener net.Listener
	stopTick chan struct{}
	stopOnce sync.Once
}

func NewServer(cfg Config) *Server {
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{
			Timeout: 1500 * time.Millisecond,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	if cfg.Metrics == nil {
		cfg.Metrics = metrics.NewRegistry()
	}

	rateCap := cfg.ExplorerRateLimitPerMin
	if rateCap <= 0 {
		rateCap = defaultDataRateLimitPerMin
	}
	s := &Server{
		cfg:         cfg,
		hub:         newSSEHub(),
		mux:         http.NewServeMux(),
		nonces:      newAdminNonceCache(),
		dataLimiter: newDataRateLimiter(rateCap, time.Minute),
		cursorKey:   deriveDataCursorKey(cfg.ExplorerCursorSecret),
		stopTick:    make(chan struct{}),
	}
	s.adapter = newAdapter(cfg)
	s.routes()
	s.http = &http.Server{
		Addr:         cfg.Listen,
		Handler:      s.mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 0, // SSE connections are long-lived; no blanket write timeout
		IdleTimeout:  60 * time.Second,
	}
	return s
}

// StatsProvider exposes this server's adapter as an ai.StatsProvider, for
// wiring into ai.Engine.Start from cmd/kvnode.
func (s *Server) StatsProvider() ai.StatsProvider { return s.adapter }

// Executor exposes this server's adapter as an ai.Executor, for the AI
// engine's NL query path.
func (s *Server) Executor() ai.Executor { return s.adapter }

func (s *Server) routes() {
	// Public probe (minimal non-sensitive health indicator only)
	s.mux.HandleFunc("/api/v1/health", s.withMiddleware("health", s.handleHealth))

	// KV (authenticated read-only / read-write when client auth enabled)
	s.mux.HandleFunc("/api/v1/kv/", s.withMiddleware("kv", s.requireKVAuth(s.handleKV)))
	s.mux.HandleFunc("/api/v1/txn", s.withMiddleware("txn", s.requireClientScope(dpauth.ScopeKVWrite, s.handleTxn)))
	s.mux.HandleFunc("/api/v1/keys", s.withMiddleware("keys", s.requireClientScope(dpauth.ScopeKVRead, s.handleKeys)))

	// Data Explorer (bounded read-only key/value/MVCC/TTL/txn inspection)
	s.mux.HandleFunc("/api/v1/data/", s.withMiddleware("data_explorer", s.handleDataRouter))

	// Status / metrics (authenticated read-only when client auth enabled)
	s.mux.HandleFunc("/api/v1/status", s.withMiddleware("status", s.requireClientScope(dpauth.ScopeStatusRead, s.handleStatus)))
	s.mux.HandleFunc("/api/v1/metrics", s.withMiddleware("metrics_prom", s.requireClientScope(dpauth.ScopeMetricsRead, s.handleMetricsProm)))
	s.mux.HandleFunc("/api/v1/metrics.json", s.withMiddleware("metrics_json", s.requireClientScope(dpauth.ScopeMetricsRead, s.handleMetricsJSON)))

	// AI (read-only vs query vs HMAC-protected administrative transfer)
	s.mux.HandleFunc("/api/v1/ai/insights", s.withMiddleware("ai_insights", s.requireClientScope(dpauth.ScopeAIRead, s.handleAIInsights)))
	s.mux.HandleFunc("/api/v1/ai/recommendation", s.withMiddleware("ai_recommendation", s.requireClientScope(dpauth.ScopeAIRead, s.handleAIRecommendation)))
	s.mux.HandleFunc("/api/v1/ai/tuning", s.withMiddleware("ai_tuning", s.requireClientScope(dpauth.ScopeAIRead, s.handleAITuning)))
	s.mux.HandleFunc("/api/v1/ai/anomalies", s.withMiddleware("ai_anomalies", s.requireClientScope(dpauth.ScopeAIRead, s.handleAIAnomalies)))
	s.mux.HandleFunc("/api/v1/ai/forecast", s.withMiddleware("ai_forecast", s.requireClientScope(dpauth.ScopeAIRead, s.handleAIForecast)))
	s.mux.HandleFunc("/api/v1/ai/query", s.withMiddleware("ai_query", s.requireClientScope(dpauth.ScopeAIQuery, s.handleAIQuery)))
	s.mux.HandleFunc("/api/v1/ai/usage", s.withMiddleware("ai_usage", s.requireClientScope(dpauth.ScopeAIRead, s.handleAIUsage)))
	s.mux.HandleFunc("/api/v1/ai/transfer", s.withMiddleware("ai_transfer", s.requireAdminAuth(s.handleLeadershipTransfer)))

	// Cluster administration (always HMAC-authenticated)
	s.mux.HandleFunc("/api/v1/cluster/", s.withMiddleware("cluster_admin", s.requireAdminAuth(s.handleClusterAdmin)))

	// Live stream
	s.mux.HandleFunc("/api/v1/events", s.requireClientScope(dpauth.ScopeEventsRead, s.hub.ServeHTTP))

	// Dashboard (public static UI shell; holds no secrets)
	s.registerWebUI()
}

// Start begins serving HTTP and the background tick that feeds the SSE
// hub. Non-blocking; call Stop to shut down.
func (s *Server) Start() error {
	var tlsCfg *tls.Config
	if s.cfg.TLSConfig != nil {
		if len(s.cfg.TLSConfig.Certificates) == 0 && s.cfg.TLSConfig.GetCertificate == nil {
			return errors.New("httpapi: TLSConfig has no server certificate")
		}
		tlsCfg = s.cfg.TLSConfig.Clone()
		if tlsCfg.MinVersion == 0 {
			tlsCfg.MinVersion = tls.VersionTLS12
		}
	}
	ln, err := net.Listen("tcp", s.cfg.Listen)
	if err != nil {
		return err
	}
	s.listener = ln
	serveLn := ln
	if tlsCfg != nil {
		s.http.TLSConfig = tlsCfg
		serveLn = tls.NewListener(ln, tlsCfg)
	}
	go s.tickLoop()
	go func() {
		_ = s.http.Serve(serveLn)
	}()
	return nil
}

// Addr returns the actual listening address, useful when Config.Listen
// used an ephemeral port ("127.0.0.1:0"), e.g. in tests.
func (s *Server) Addr() string {
	if s.listener == nil {
		return s.cfg.Listen
	}
	return s.listener.Addr().String()
}

func (s *Server) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return s.StopWithContext(ctx)
}

// StopWithContext shuts down background ticks, SSE clients, and the HTTP listener
// allowing in-flight requests up to ctx deadline.
func (s *Server) StopWithContext(ctx context.Context) error {
	var err error
	s.stopOnce.Do(func() {
		close(s.stopTick)
		s.hub.CloseAll()
		err = s.http.Shutdown(ctx)
	})
	return err
}

// tickLoop periodically broadcasts a fresh metrics/status snapshot over
// SSE, independent of whether the AI engine is enabled — the dashboard's
// live charts and topology view need this even with -ai=false.
func (s *Server) tickLoop() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.stopTick:
			return
		case <-ticker.C:
			s.hub.Broadcast("metrics", s.cfg.Metrics.Snapshot())
			s.hub.Broadcast("status", s.adapter.localStatusJSON())
			if s.cfg.AI != nil {
				s.hub.Broadcast("insights", s.cfg.AI.RecentInsights(10))
				s.hub.Broadcast("recommendation", s.cfg.AI.CurrentRecommendation())
			}
		}
	}
}
