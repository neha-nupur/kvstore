package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"kvstore/internal/ai"
	"kvstore/internal/client"
	"kvstore/internal/dpauth"
	"kvstore/internal/hlc"
	"kvstore/internal/httpapi"
	"kvstore/internal/metrics"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
	"kvstore/internal/storagecrypto"
	"kvstore/internal/telemetry"
	"kvstore/internal/tlsutil"
	"kvstore/internal/transport"
)

// parsePeers parses "id=host:port,id=host:port,..." into the raft peer map
// used for the initial cluster configuration.
func parsePeers(s string) (map[raft.NodeID]string, error) {
	peers := make(map[raft.NodeID]string)
	if strings.TrimSpace(s) == "" {
		return peers, nil
	}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			return nil, fmt.Errorf("invalid peer spec %q, expected id=host:port", part)
		}
		id, err := strconv.ParseUint(kv[0], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid peer id %q: %w", kv[0], err)
		}
		peers[raft.NodeID(id)] = kv[1]
	}
	return peers, nil
}

// parsePeerHTTP parses "id=host:port,..." into a NodeID -> HTTP address
// map, the same shape as -peers but for the HTTP API port rather than the
// raft/client TCP port. Used by the leadership advisor's cross-node
// telemetry (see internal/httpapi/adapter.go's NodeObservations).
func parsePeerHTTP(s string) (map[uint64]string, error) {
	out := make(map[uint64]string)
	if strings.TrimSpace(s) == "" {
		return out, nil
	}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			return nil, fmt.Errorf("invalid peer-http spec %q, expected id=host:port", part)
		}
		id, err := strconv.ParseUint(kv[0], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid peer-http id %q: %w", kv[0], err)
		}
		out[id] = kv[1]
	}
	return out, nil
}

// buildInitialClusterConfig constructs the initial Raft configuration and
// client peer list. When join is true, -peers must be empty and the node boots
// with an empty voter set so it cannot start an election or form a single-node
// quorum before an existing cluster leader adds it as a learner.
func buildInitialClusterConfig(id raft.NodeID, listenAddr, peersFlag string, join bool) (raft.Configuration, []string, error) {
	if join {
		if strings.TrimSpace(peersFlag) != "" {
			return raft.Configuration{}, nil, fmt.Errorf("-join cannot be combined with non-empty -peers")
		}
		return raft.NewConfiguration(map[raft.NodeID]string{}), []string{listenAddr}, nil
	}

	peers, err := parsePeers(peersFlag)
	if err != nil {
		return raft.Configuration{}, nil, fmt.Errorf("bad -peers: %w", err)
	}
	if _, ok := peers[id]; !ok {
		peers[id] = listenAddr
	}
	peerAddrs := make([]string, 0, len(peers))
	for _, addr := range peers {
		peerAddrs = append(peerAddrs, addr)
	}
	return raft.NewConfiguration(peers), peerAddrs, nil
}

func isLoopbackHTTPListen(addr string) bool {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return true
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	host = strings.TrimSpace(strings.Trim(host, "[]"))
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// buildHTTPTLSConfig validates HTTP API TLS flags and builds optional server
// and peer-client TLS configurations, completely separate from Raft/client TCP TLS.
// Self-signed dev fallback and InsecureSkipVerify are never silently enabled for
// production or non-loopback deployments unless allowInsecureDev is explicitly set.
func buildHTTPTLSConfig(enabled bool, certFile, keyFile, clientCAFile, httpListen string, allowInsecureDev, prodMode bool) (*tls.Config, *tls.Config, error) {
	certFile = strings.TrimSpace(certFile)
	keyFile = strings.TrimSpace(keyFile)
	clientCAFile = strings.TrimSpace(clientCAFile)
	if !enabled {
		if certFile != "" || keyFile != "" || clientCAFile != "" {
			return nil, nil, fmt.Errorf("-http-tls-cert, -http-tls-key, and -http-tls-client-ca require -http-tls")
		}
		if allowInsecureDev {
			return nil, nil, fmt.Errorf("-http-tls-allow-insecure-dev requires -http-tls")
		}
		return nil, nil, nil
	}
	if (certFile == "") != (keyFile == "") {
		return nil, nil, fmt.Errorf("-http-tls-cert and -http-tls-key must both be set, or both left empty for a self-signed dev cert")
	}
	usingSelfSigned := certFile == ""
	if usingSelfSigned {
		if prodMode && !allowInsecureDev {
			return nil, nil, fmt.Errorf("self-signed HTTP TLS fallback is forbidden in production without -http-tls-allow-insecure-dev; configure -http-tls-cert and -http-tls-key")
		}
		if !isLoopbackHTTPListen(httpListen) && !allowInsecureDev {
			return nil, nil, fmt.Errorf("self-signed HTTP TLS fallback is forbidden on non-loopback address %q without -http-tls-allow-insecure-dev", httpListen)
		}
	}
	srvCfg, err := tlsutil.ServerTLSConfig(tlsutil.Config{
		CertFile:     certFile,
		KeyFile:      keyFile,
		ClientCAFile: clientCAFile,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("building HTTP server TLS config: %w", err)
	}
	cliCfg, err := tlsutil.ClientTLSConfig(tlsutil.Config{
		CertFile:     certFile,
		KeyFile:      keyFile,
		ClientCAFile: clientCAFile,
		InsecureSkip: usingSelfSigned && allowInsecureDev,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("building HTTP client TLS config: %w", err)
	}
	return srvCfg, cliCfg, nil
}

// runAutoTransfer polls the AI engine's current leadership recommendation
// and, if -ai-auto-transfer is enabled and this node is currently the
// recommendation's current leader, calls the exact same
// raft.Node.TransferLeadership an operator clicking the dashboard button
// would call — same safety checks (log catch-up, hysteresis margin already
// applied by the advisor before ShouldTransfer is ever set), no shortcuts.
// This is intentionally a poll loop rather than a callback hook into the
// AI engine, so the already-tested ai.Engine and raft.Node packages need
// no changes to support it — it's pure composition at the outermost layer.
func runAutoTransfer(node *raft.Node, aiEngine *ai.Engine, interval time.Duration, stop <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			rec := aiEngine.CurrentRecommendation()
			if !rec.ShouldTransfer || rec.SuggestedLeader == 0 {
				continue
			}
			if !node.IsLeader() || uint64(node.ID()) != rec.CurrentLeader {
				continue // recommendation is about a different node, or leadership already moved
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := node.TransferLeadership(ctx, raft.NodeID(rec.SuggestedLeader))
			cancel()
			if err != nil {
				log.Printf("[node %d] AI auto-transfer to node %d failed: %v", node.ID(), rec.SuggestedLeader, err)
			} else {
				log.Printf("[node %d] AI auto-transfer: handed leadership to node %d (margin %.2f)", node.ID(), rec.SuggestedLeader, rec.Margin)
			}
		}
	}
}

func main() {
	var (
		idFlag       = flag.Uint64("id", 0, "numeric node id, must be unique in the cluster")
		listenAddr   = flag.String("listen", "127.0.0.1:9000", "address this node listens on for both raft and client traffic")
		peersFlag    = flag.String("peers", "", "comma separated id=host:port list for the full initial cluster, including this node")
		dataDir      = flag.String("data", "./data", "directory for durable WAL, snapshots, and metadata")
		snapThresh   = flag.Uint64("snapshot-threshold", 2000, "number of applied log entries between automatic snapshots")
		electionMinS = flag.Duration("election-min", 200*time.Millisecond, "minimum election timeout")
		electionMaxS = flag.Duration("election-max", 400*time.Millisecond, "maximum election timeout")
		heartbeatS   = flag.Duration("heartbeat", 60*time.Millisecond, "leader heartbeat interval")
		maxSkewS     = flag.Duration("max-clock-skew", 500*time.Millisecond, "maximum tolerated HLC drift against remote timestamps")
		gcIntervalS  = flag.Duration("gc-interval", 5*time.Second, "interval between MVCC garbage collection passes")

		// --- TLS (all optional; nil configs everywhere = plaintext, unchanged) ---
		tlsFlag     = flag.Bool("tls", false, "enable TLS on the raft/client TCP port")
		tlsCert     = flag.String("tls-cert", "", "PEM cert file; if -tls is set and this is empty, a self-signed cert is generated in memory (dev only)")
		tlsKey      = flag.String("tls-key", "", "PEM key file, required alongside -tls-cert")
		tlsClientCA = flag.String("tls-client-ca", "", "PEM CA file; if set, enables mutual TLS (only clients with a cert signed by this CA are accepted)")

		// --- HTTP API + dashboard ---
		httpListen              = flag.String("http-listen", "", "address for the HTTP API + dashboard; empty disables it entirely")
		peerHTTP                = flag.String("peer-http", "", "comma separated id=host:port list of peers' HTTP addresses, enabling cross-node AI telemetry")
		joinFlag                = flag.Bool("join", false, "start this node in safe join mode with an empty initial Raft configuration (waits to be added as a learner by an existing cluster leader)")
		adminSecret             = flag.String("admin-secret", os.Getenv("KVNODE_ADMIN_SECRET"), "HMAC-SHA256 shared secret for mutating cluster admin HTTP endpoints (defaults to KVNODE_ADMIN_SECRET)")
		httpTLSFlag             = flag.Bool("http-tls", strings.EqualFold(os.Getenv("KVNODE_HTTP_TLS"), "true"), "enable TLS on the HTTP API + dashboard listener (defaults to KVNODE_HTTP_TLS)")
		httpTLSCert             = flag.String("http-tls-cert", os.Getenv("KVNODE_HTTP_TLS_CERT"), "PEM cert file for HTTP TLS; if -http-tls is set and cert/key are empty, a self-signed dev cert is generated in memory")
		httpTLSKey              = flag.String("http-tls-key", os.Getenv("KVNODE_HTTP_TLS_KEY"), "PEM key file for HTTP TLS, required alongside -http-tls-cert")
		httpTLSClientCA         = flag.String("http-tls-client-ca", os.Getenv("KVNODE_HTTP_TLS_CLIENT_CA"), "PEM CA file for HTTP mTLS client certificate verification")
		httpTLSAllowInsecureDev = flag.Bool("http-tls-allow-insecure-dev", strings.EqualFold(os.Getenv("KVNODE_HTTP_TLS_ALLOW_INSECURE_DEV"), "true"), "DEV ONLY: allow self-signed HTTP TLS on non-loopback addresses and InsecureSkipVerify for peer HTTPS calls")

		// --- Production / client auth / graceful shutdown ---
		envFlag           = flag.String("env", envOrDefault("KVNODE_ENV", "development"), "runtime environment: development|production (env KVNODE_ENV)")
		preflightFlag     = flag.Bool("preflight", false, "run production/startup configuration preflight checks and exit")
		clientAuthSecret  = flag.String("client-auth-secret", os.Getenv("KVNODE_CLIENT_AUTH_SECRET"), "dedicated HMAC signing secret for Data Plane KV client credentials (distinct from -admin-secret)")
		requireClientAuth = flag.Bool("require-client-auth", strings.EqualFold(os.Getenv("KVNODE_REQUIRE_CLIENT_AUTH"), "true"), "require scoped Bearer client credentials on KV/status/metrics endpoints")
		shutdownGrace     = flag.Duration("shutdown-grace", 5*time.Second, "bounded grace period for draining in-flight HTTP and TCP client requests on shutdown")
		shutdownTransfer  = flag.Bool("shutdown-transfer-leadership", strings.EqualFold(os.Getenv("KVNODE_SHUTDOWN_TRANSFER_LEADERSHIP"), "true"), "attempt safe Raft leadership transfer to an eligible voter before stopping if leader")
		shutdownXferTO    = flag.Duration("shutdown-transfer-timeout", 5*time.Second, "maximum timeout for shutdown leadership transfer and verification")

		// --- AI subsystem ---
		aiFlag           = flag.Bool("ai", true, "enable the AI subsystem (anomaly detection, leader advisor, auto-tuner, NL query); has no effect unless -http-listen is also set")
		aiSampleInterval = flag.Duration("ai-sample-interval", 2*time.Second, "how often the AI engine samples metrics/cluster state")
		aiAnthropicModel = flag.String("ai-anthropic-model", "", "Anthropic model for NL-query LLM fallback; only used if ANTHROPIC_API_KEY is set in the environment")
		aiGeminiModel    = flag.String("ai-gemini-model", "", "Gemini model (default gemini-2.5-flash); only used if GEMINI_API_KEY is set in the environment. Takes priority over the Anthropic backend.")
		aiAutoTransfer   = flag.Bool("ai-auto-transfer", false, "DEFAULT OFF: automatically act on the leadership advisor's transfer recommendations rather than only displaying them. Only takes effect while this node is leader, requires -ai and -http-listen, and still goes through the same TransferLeadership safety checks (log catch-up, hysteresis margin) as a manual transfer.")

		// --- Optional asynchronous telemetry shipper ---
		telemetryURL      = flag.String("telemetry-url", os.Getenv("KVNODE_TELEMETRY_URL"), "optional Control Plane base URL for asynchronous telemetry ingestion (env KVNODE_TELEMETRY_URL)")
		telemetryOrgID    = flag.String("telemetry-org", os.Getenv("KVNODE_TELEMETRY_ORG"), "organization ID bound to telemetry sender credentials (env KVNODE_TELEMETRY_ORG)")
		telemetryCluster  = flag.String("telemetry-cluster", os.Getenv("KVNODE_TELEMETRY_CLUSTER"), "cluster ID bound to telemetry sender credentials (env KVNODE_TELEMETRY_CLUSTER)")
		telemetryShard    = flag.String("telemetry-shard", envOrDefault("KVNODE_TELEMETRY_SHARD", "default"), "logical shard ID label for telemetry samples")
		telemetryInterval = flag.Duration("telemetry-interval", 10*time.Second, "telemetry collection and batch push interval")
		telemetryToken    = flag.String("telemetry-token", os.Getenv("KVNODE_TELEMETRY_TOKEN"), "short-lived dpauth Bearer token for telemetry ingestion (alternative to -client-auth-secret)")
		telemetrySpoolDir = flag.String("telemetry-spool-dir", os.Getenv("KVNODE_TELEMETRY_SPOOL_DIR"), "optional bounded local directory for buffering failed telemetry batches")
		storageEncKey     = flag.String("storage-enc-key", os.Getenv("KVNODE_STORAGE_ENC_KEY"), "optional key material enabling authenticated AES-256-GCM envelope encryption for WAL and snapshots")
		storageEncKeyID   = flag.String("storage-enc-key-id", envOrDefault("KVNODE_STORAGE_ENC_KEY_ID", "node-dek-v1"), "active key ID label when -storage-enc-key is configured")
	)
	flag.Parse()

	if err := validateKVNodePreflight(kvnodePreflightConfig{
		ID:                      *idFlag,
		Env:                     *envFlag,
		ListenAddr:              *listenAddr,
		HTTPListen:              *httpListen,
		Join:                    *joinFlag,
		Peers:                   *peersFlag,
		PeerHTTP:                *peerHTTP,
		TLSEnabled:              *tlsFlag,
		TLSCert:                 *tlsCert,
		TLSKey:                  *tlsKey,
		TLSClientCA:             *tlsClientCA,
		HTTPTLSEnabled:          *httpTLSFlag,
		HTTPTLSCert:             *httpTLSCert,
		HTTPTLSKey:              *httpTLSKey,
		HTTPTLSClientCA:         *httpTLSClientCA,
		HTTPTLSAllowInsecureDev: *httpTLSAllowInsecureDev,
		AdminSecret:             *adminSecret,
		ClientAuthSecret:        *clientAuthSecret,
		RequireClientAuth:       *requireClientAuth,
		ShutdownGrace:           *shutdownGrace,
		ShutdownTransferTimeout: *shutdownXferTO,
	}); err != nil {
		log.Fatalf("%v", err)
	}
	if *preflightFlag {
		fmt.Printf("kvnode preflight OK (id=%d, env=%s, tcp_tls=%v, http_tls=%v, client_auth=%v)\n",
			*idFlag, *envFlag, *tlsFlag, *httpTLSFlag, strings.TrimSpace(*clientAuthSecret) != "")
		return
	}

	id := raft.NodeID(*idFlag)

	initialConfig, peerAddrs, err := buildInitialClusterConfig(id, *listenAddr, *peersFlag, *joinFlag)
	if err != nil {
		log.Fatalf("%v", err)
	}
	if *joinFlag {
		log.Printf("[node %d] starting in safe join mode (empty initial Raft configuration; waiting to be added as learner)", id)
	}

	peerHTTPMap, err := parsePeerHTTP(*peerHTTP)
	if err != nil {
		log.Fatalf("bad -peer-http: %v", err)
	}

	prodMode := strings.EqualFold(strings.TrimSpace(*envFlag), "production")
	httpTLSCfg, httpTLSClientCfg, err := buildHTTPTLSConfig(*httpTLSFlag, *httpTLSCert, *httpTLSKey, *httpTLSClientCA, *httpListen, *httpTLSAllowInsecureDev, prodMode)
	if err != nil {
		log.Fatalf("%v", err)
	}
	if *httpTLSFlag && strings.TrimSpace(*httpTLSCert) == "" {
		log.Printf("[node %d] WARNING: -http-tls is set with no -http-tls-cert/-http-tls-key; generating a self-signed HTTP certificate in memory (dev only — prefer explicit CA/cert configuration).", id)
	}
	if httpTLSClientCfg != nil && httpTLSClientCfg.InsecureSkipVerify {
		log.Printf("[node %d] WARNING: -http-tls-allow-insecure-dev enabled; HTTP peer client TLS certificate verification (InsecureSkipVerify) is disabled for dev use only.", id)
	}

	nodeDir := *dataDir
	if err := os.MkdirAll(nodeDir, 0o755); err != nil {
		log.Fatalf("cannot create data dir: %v", err)
	}

	var storageKeyring *storagecrypto.Keyring
	if strings.TrimSpace(*storageEncKey) != "" {
		kr, kErr := storagecrypto.NewKeyring(strings.TrimSpace(*storageEncKeyID), map[string][]byte{
			strings.TrimSpace(*storageEncKeyID): []byte(*storageEncKey),
		})
		if kErr != nil {
			log.Fatalf("invalid -storage-enc-key configuration: %v", kErr)
		}
		storageKeyring = kr
	}
	st, err := raft.OpenStorageWithKeyring(nodeDir, storageKeyring)
	if err != nil {
		log.Fatalf("cannot open raft storage: %v", err)
	}

	// --- TLS setup: additive, opt-in, nil-safe throughout ---
	var tlsServerCfg, tlsClientCfg *tls.Config
	if *tlsFlag {
		if (*tlsCert == "") != (*tlsKey == "") {
			log.Fatalf("-tls-cert and -tls-key must both be set, or both left empty for a self-signed dev cert")
		}
		usingSelfSigned := *tlsCert == ""
		if usingSelfSigned {
			log.Printf("[node %d] WARNING: -tls is set with no -tls-cert/-tls-key; generating a self-signed certificate in memory. This is fine for local development, never for production.", id)
		}
		tlsServerCfg, err = tlsutil.ServerTLSConfig(tlsutil.Config{
			CertFile: *tlsCert, KeyFile: *tlsKey, ClientCAFile: *tlsClientCA,
		})
		if err != nil {
			log.Fatalf("building server TLS config: %v", err)
		}
		tlsClientCfg, err = tlsutil.ClientTLSConfig(tlsutil.Config{
			CertFile: *tlsCert, KeyFile: *tlsKey, ClientCAFile: *tlsClientCA,
			InsecureSkip: usingSelfSigned, // self-signed dev certs have no CA a peer could verify against
		})
		if err != nil {
			log.Fatalf("building client TLS config: %v", err)
		}
	}

	clock := hlc.NewClock(uint64(id), int64(*maxSkewS))
	engine := storage.NewEngine(clock)

	tcpTransport := transport.NewTCPTransport()
	if tlsClientCfg != nil {
		tcpTransport = tcpTransport.WithTLS(tlsClientCfg)
	}

	opts := raft.Options{
		ID:                 id,
		Addr:               *listenAddr,
		ElectionTimeoutMin: *electionMinS,
		ElectionTimeoutMax: *electionMaxS,
		HeartbeatInterval:  *heartbeatS,
		SnapshotThreshold:  *snapThresh,
		Clock:              clock,
	}

	node, err := raft.NewNode(opts, st, engine, tcpTransport, initialConfig)
	if err != nil {
		log.Fatalf("cannot create raft node: %v", err)
	}
	engine.SetNode(node)

	node.OnLeaderChange(func(isLeader bool) {
		if isLeader {
			log.Printf("[node %d] became leader in term %d", id, node.Term())
		} else {
			log.Printf("[node %d] stepped down", id)
		}
	})

	node.Start()
	engine.StartBackgroundGC(*gcIntervalS)

	reg := metrics.NewRegistry()
	server := transport.NewServer(*listenAddr, node, engine).WithMetrics(reg)
	if tlsServerCfg != nil {
		server = server.WithTLS(tlsServerCfg)
	}
	if err := server.Start(); err != nil {
		log.Fatalf("cannot start server: %v", err)
	}
	log.Printf("[node %d] listening on %s (tls=%v), config=%s, data=%s", id, *listenAddr, *tlsFlag, initialConfig.String(), nodeDir)

	// --- Optional HTTP API + dashboard + AI engine ---
	var httpSrv *httpapi.Server
	var aiEngine *ai.Engine
	autoTransferStop := make(chan struct{})
	if *httpListen != "" {
		// The HTTP layer's KV operations go through the same leader-
		// seeking client.Client that kvctl uses, dialing every known peer
		// (including this node) rather than talking to the local engine
		// directly — see PLAN.md §6.1 for why.
		kvClient := client.New(peerAddrs)
		if tlsClientCfg != nil {
			kvClient = kvClient.WithTLS(tlsClientCfg)
		}

		if *aiFlag {
			cfg := ai.DefaultEngineConfig()
			switch {
			case os.Getenv("GEMINI_API_KEY") != "" || os.Getenv("GOOGLE_API_KEY") != "":
				cfg.LLM = ai.NewGeminiBackend(*aiGeminiModel)
				log.Printf("[node %d] AI: Gemini (OpenAI-compatible) LLM backend enabled for NL query fallback", id)
			case os.Getenv("ANTHROPIC_API_KEY") != "":
				cfg.LLM = ai.NewAnthropicBackend(*aiAnthropicModel)
				log.Printf("[node %d] AI: Anthropic LLM backend enabled for NL query fallback", id)
			default:
				log.Printf("[node %d] AI: no LLM key set (GEMINI_API_KEY or ANTHROPIC_API_KEY); NL query uses the deterministic rule engine only", id)
			}
			aiEngine = ai.NewEngine(cfg)
		}

		httpClient := &http.Client{
			Timeout: 1500 * time.Millisecond,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
		if httpTLSClientCfg != nil {
			httpClient.Transport = &http.Transport{TLSClientConfig: httpTLSClientCfg}
		}

		var dpVerifier *dpauth.Verifier
		var dpAuthority *dpauth.Authority
		if strings.TrimSpace(*clientAuthSecret) != "" {
			revFile := filepath.Join(nodeDir, "dp_revocations.json")
			dpVerifier, err = dpauth.NewSingleKeyVerifier(*clientAuthSecret, revFile)
			if err != nil {
				log.Fatalf("cannot initialize Data Plane client verifier: %v", err)
			}
			dpAuthority, err = dpauth.NewAuthority(*clientAuthSecret)
			if err != nil {
				log.Fatalf("cannot initialize Data Plane peer authority: %v", err)
			}
		}

		httpSrv = httpapi.NewServer(httpapi.Config{
			Listen:              *httpListen,
			Node:                node,
			Engine:              engine,
			KV:                  kvClient,
			Metrics:             reg,
			AI:                  aiEngine,
			PeerHTTP:            peerHTTPMap,
			SelfID:              uint64(id),
			HTTPClient:          httpClient,
			AdminSecret:         *adminSecret,
			ClientAuth:          dpVerifier,
			RequireClientAuth:   prodMode || *requireClientAuth,
			ClientAuthAuthority: dpAuthority,
			TLSConfig:           httpTLSCfg,
		})
		if err := httpSrv.Start(); err != nil {
			log.Fatalf("cannot start http api: %v", err)
		}
		if aiEngine != nil {
			aiEngine.Start(httpSrv.StatsProvider(), *aiSampleInterval)
		}
		log.Printf("[node %d] http api + dashboard listening on %s (tls=%v, ai=%v)", id, httpSrv.Addr(), *httpTLSFlag, *aiFlag)

		if *aiAutoTransfer {
			if aiEngine == nil {
				log.Printf("[node %d] WARNING: -ai-auto-transfer set but -ai is disabled; auto-transfer will not run", id)
			} else {
				log.Printf("[node %d] AI: auto-transfer ENABLED — will automatically act on leadership advisor recommendations while leader", id)
				go runAutoTransfer(node, aiEngine, *aiSampleInterval, autoTransferStop)
			}
		}
	}

	// --- Optional async bounded telemetry shipper (never blocks Raft/KV) ---
	var telShipper *telemetry.Shipper
	if strings.TrimSpace(*telemetryURL) != "" && strings.TrimSpace(*telemetryOrgID) != "" && strings.TrimSpace(*telemetryCluster) != "" {
		var authAuth *dpauth.Authority
		if strings.TrimSpace(*clientAuthSecret) != "" {
			if a, err := dpauth.NewAuthority(*clientAuthSecret); err == nil {
				authAuth = a
			}
		}
		if authAuth != nil || strings.TrimSpace(*telemetryToken) != "" {
			spoolDir := strings.TrimSpace(*telemetrySpoolDir)
			if spoolDir == "" {
				spoolDir = filepath.Join(nodeDir, "telemetry_spool")
			}
			telShipper = telemetry.NewShipper(telemetry.ShipperConfig{
				EndpointURL:     *telemetryURL,
				OrgID:           *telemetryOrgID,
				ClusterID:       *telemetryCluster,
				SenderID:        fmt.Sprintf("node-%d", id),
				SenderRole:      "kvnode",
				NodeID:          uint64(id),
				ShardID:         *telemetryShard,
				AuthAuthority:   authAuth,
				StaticToken:     *telemetryToken,
				CollectInterval: *telemetryInterval,
				SpoolDir:        spoolDir,
				Metrics:         reg,
				Sampler: func(now time.Time) []telemetry.Sample {
					return telemetry.CollectNodeSamples(reg, node, engine, *telemetryShard, now)
				},
			})
			telShipper.Start(context.Background())
			log.Printf("[node %d] async telemetry shipper enabled -> %s (org=%s, cluster=%s)", id, *telemetryURL, *telemetryOrgID, *telemetryCluster)
		}
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	sig := <-sigCh

	log.Printf("[node %d] shutting down cleanly (signal=%s, grace=%s, transfer_leadership=%v)", id, sig, *shutdownGrace, *shutdownTransfer)
	if telShipper != nil {
		telShipper.Stop()
	}
	close(autoTransferStop)
	if aiEngine != nil {
		aiEngine.Stop()
	}
	res := executeGracefulShutdown(context.Background(), gracefulShutdownDeps{
		Node:               node,
		Engine:             engine,
		Storage:            st,
		TCPServer:          server,
		HTTPServer:         httpSrv,
		TransferLeadership: *shutdownTransfer,
		TransferTimeout:    *shutdownXferTO,
		GracePeriod:        *shutdownGrace,
	})
	if res.TransferAttempted {
		if res.TransferVerified {
			log.Printf("[node %d] shutdown leadership transfer verified: new leader node %d (term %d)", id, res.NewLeaderID, res.NewTerm)
		} else {
			log.Printf("[node %d] WARNING: shutdown leadership transfer did not verify (%s); proceeding with safe WAL/storage close", id, res.TransferError)
		}
	}
	if res.Err != nil {
		log.Printf("[node %d] shutdown completed with warning: %v", id, res.Err)
	}
}

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

type kvnodePreflightConfig struct {
	ID                      uint64
	Env                     string
	ListenAddr              string
	HTTPListen              string
	Join                    bool
	Peers                   string
	PeerHTTP                string
	TLSEnabled              bool
	TLSCert                 string
	TLSKey                  string
	TLSClientCA             string
	HTTPTLSEnabled          bool
	HTTPTLSCert             string
	HTTPTLSKey              string
	HTTPTLSClientCA         string
	HTTPTLSAllowInsecureDev bool
	AdminSecret             string
	ClientAuthSecret        string
	RequireClientAuth       bool
	ShutdownGrace           time.Duration
	ShutdownTransferTimeout time.Duration
}

func isWeakSecret(s string) bool {
	s = strings.TrimSpace(s)
	if len(s) < 16 {
		return true
	}
	first := s[0]
	for i := 1; i < len(s); i++ {
		if s[i] != first {
			return false
		}
	}
	return true
}

func validateKVNodePreflight(cfg kvnodePreflightConfig) error {
	if cfg.ID == 0 {
		return fmt.Errorf("kvnode preflight: -id must be positive")
	}
	env := strings.ToLower(strings.TrimSpace(cfg.Env))
	if env != "" && env != "development" && env != "production" {
		return fmt.Errorf("kvnode preflight: unsupported -env %q (want development or production)", cfg.Env)
	}
	isProd := env == "production"
	if _, _, err := net.SplitHostPort(strings.TrimSpace(cfg.ListenAddr)); err != nil {
		return fmt.Errorf("kvnode preflight: invalid -listen %q: %w", cfg.ListenAddr, err)
	}
	if _, _, err := buildInitialClusterConfig(raft.NodeID(cfg.ID), cfg.ListenAddr, cfg.Peers, cfg.Join); err != nil {
		return fmt.Errorf("kvnode preflight: %w", err)
	}
	if _, err := parsePeerHTTP(cfg.PeerHTTP); err != nil {
		return fmt.Errorf("kvnode preflight: %w", err)
	}
	if cfg.ShutdownGrace <= 0 || cfg.ShutdownTransferTimeout <= 0 {
		return fmt.Errorf("kvnode preflight: -shutdown-grace and -shutdown-transfer-timeout must be positive")
	}
	if cfg.TLSEnabled {
		if (strings.TrimSpace(cfg.TLSCert) == "") != (strings.TrimSpace(cfg.TLSKey) == "") {
			return fmt.Errorf("kvnode preflight: -tls-cert and -tls-key must both be set or both empty")
		}
		if isProd && (strings.TrimSpace(cfg.TLSCert) == "" || strings.TrimSpace(cfg.TLSKey) == "") {
			return fmt.Errorf("kvnode preflight: self-signed TCP TLS is forbidden in production; supply -tls-cert and -tls-key")
		}
		if strings.TrimSpace(cfg.TLSCert) != "" {
			if _, err := tlsutil.ValidateCertKeyPair(cfg.TLSCert, cfg.TLSKey); err != nil {
				return fmt.Errorf("kvnode preflight: invalid TCP TLS cert/key: %w", err)
			}
		}
	} else if isProd {
		return fmt.Errorf("kvnode preflight: production mode requires -tls on Raft/client TCP transport")
	}

	if strings.TrimSpace(cfg.HTTPListen) != "" {
		if _, _, err := net.SplitHostPort(strings.TrimSpace(cfg.HTTPListen)); err != nil {
			return fmt.Errorf("kvnode preflight: invalid -http-listen %q: %w", cfg.HTTPListen, err)
		}
		if _, _, err := buildHTTPTLSConfig(cfg.HTTPTLSEnabled, cfg.HTTPTLSCert, cfg.HTTPTLSKey, cfg.HTTPTLSClientCA, cfg.HTTPListen, cfg.HTTPTLSAllowInsecureDev, isProd); err != nil {
			return fmt.Errorf("kvnode preflight: %w", err)
		}
		if !cfg.HTTPTLSEnabled && isProd {
			return fmt.Errorf("kvnode preflight: production mode requires -http-tls when -http-listen is enabled")
		}
		if !cfg.HTTPTLSEnabled && !isLoopbackHTTPListen(cfg.HTTPListen) {
			return fmt.Errorf("kvnode preflight: plaintext HTTP listen on non-loopback address %q is forbidden without -http-tls", cfg.HTTPListen)
		}
		if isProd {
			if cfg.HTTPTLSAllowInsecureDev {
				return fmt.Errorf("kvnode preflight: -http-tls-allow-insecure-dev is forbidden in production mode")
			}
			if len(strings.TrimSpace(cfg.AdminSecret)) < dpauth.MinProdSecretLen || isWeakSecret(cfg.AdminSecret) {
				return fmt.Errorf("kvnode preflight: production mode requires non-weak -admin-secret >= %d bytes", dpauth.MinProdSecretLen)
			}
			if err := dpauth.ValidateDistinctSecret(cfg.ClientAuthSecret, cfg.AdminSecret, true); err != nil {
				return fmt.Errorf("kvnode preflight: invalid client auth config: %w", err)
			}
			if isWeakSecret(cfg.ClientAuthSecret) {
				return fmt.Errorf("kvnode preflight: -client-auth-secret is weak or uniform")
			}
		} else if strings.TrimSpace(cfg.ClientAuthSecret) != "" {
			if err := dpauth.ValidateDistinctSecret(cfg.ClientAuthSecret, cfg.AdminSecret, false); err != nil {
				return fmt.Errorf("kvnode preflight: invalid client auth config: %w", err)
			}
		} else if cfg.RequireClientAuth {
			return fmt.Errorf("kvnode preflight: -require-client-auth requires -client-auth-secret")
		}
	}
	return nil
}

type gracefulShutdownDeps struct {
	Node               *raft.Node
	Engine             *storage.Engine
	Storage            *raft.Storage
	TCPServer          *transport.Server
	HTTPServer         *httpapi.Server
	TransferLeadership bool
	TransferTimeout    time.Duration
	GracePeriod        time.Duration
}

type gracefulShutdownResult struct {
	TransferAttempted bool
	TransferVerified  bool
	TargetVoterID     raft.NodeID
	NewLeaderID       raft.NodeID
	NewTerm           uint64
	TransferError     string
	Err               error
}

func selectShutdownTransferCandidate(st raft.Status) (raft.NodeID, bool) {
	if st.Config.Joint {
		return 0, false
	}
	type cand struct {
		id       raft.NodeID
		matchIdx uint64
	}
	var cands []cand
	for id := range st.Config.Voters {
		if id == st.ID {
			continue
		}
		var m uint64
		if prog, ok := st.ReplicationProgress[id]; ok {
			m = prog.MatchIndex
		}
		cands = append(cands, cand{id: id, matchIdx: m})
	}
	if len(cands) == 0 {
		return 0, false
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].matchIdx != cands[j].matchIdx {
			return cands[i].matchIdx > cands[j].matchIdx
		}
		return cands[i].id < cands[j].id
	})
	return cands[0].id, true
}

func executeGracefulShutdown(ctx context.Context, d gracefulShutdownDeps) gracefulShutdownResult {
	var res gracefulShutdownResult
	if d.GracePeriod <= 0 {
		d.GracePeriod = 5 * time.Second
	}
	if d.TransferTimeout <= 0 {
		d.TransferTimeout = 5 * time.Second
	}

	// Step 1: Optional safe leadership transfer BEFORE tearing down listeners/storage.
	if d.TransferLeadership && d.Node != nil {
		st := d.Node.StatusSnapshot()
		if st.Role == raft.Leader {
			res.TransferAttempted = true
			targetID, ok := selectShutdownTransferCandidate(st)
			if !ok {
				res.TransferError = "no eligible healthy voter available for leadership transfer"
			} else {
				res.TargetVoterID = targetID
				prevTerm := st.Term
				xferCtx, xferCancel := context.WithTimeout(ctx, d.TransferTimeout)
				if err := d.Node.TransferLeadership(xferCtx, targetID); err != nil {
					res.TransferError = err.Error()
				} else {
					for {
						cur := d.Node.StatusSnapshot()
						if cur.Role != raft.Leader && cur.HasLeader && cur.Leader != 0 && cur.Leader != st.ID && cur.Term > prevTerm && cur.Config.IsVoter(cur.Leader) {
							res.TransferVerified = true
							res.NewLeaderID = cur.Leader
							res.NewTerm = cur.Term
							break
						}
						if xferCtx.Err() != nil {
							res.TransferError = "timed out verifying new voter leader after transfer"
							break
						}
						time.Sleep(15 * time.Millisecond)
					}
				}
				xferCancel()
			}
		}
	}

	// Step 2: Drain new client traffic first while giving in-flight operations a bounded grace period.
	if d.TCPServer != nil {
		d.TCPServer.BeginDrain()
	}
	graceCtx, graceCancel := context.WithTimeout(ctx, d.GracePeriod)
	defer graceCancel()

	var firstErr error
	if d.HTTPServer != nil {
		if err := d.HTTPServer.StopWithContext(graceCtx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if d.TCPServer != nil {
		if err := d.TCPServer.StopWithContext(graceCtx); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	// Step 3: Flush/stop consensus engine and durably close WAL storage.
	if d.Engine != nil {
		d.Engine.StopBackgroundGC()
	}
	if d.Node != nil {
		d.Node.Stop()
	}
	if d.Storage != nil {
		if err := d.Storage.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	res.Err = firstErr
	return res
}
