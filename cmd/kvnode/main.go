package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"kvstore/internal/ai"
	"kvstore/internal/client"
	"kvstore/internal/hlc"
	"kvstore/internal/httpapi"
	"kvstore/internal/metrics"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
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
		httpListen  = flag.String("http-listen", "", "address for the HTTP API + dashboard; empty disables it entirely")
		peerHTTP    = flag.String("peer-http", "", "comma separated id=host:port list of peers' HTTP addresses, enabling cross-node AI telemetry")
		joinFlag    = flag.Bool("join", false, "start this node in safe join mode with an empty initial Raft configuration (waits to be added as a learner by an existing cluster leader)")
		adminSecret = flag.String("admin-secret", os.Getenv("KVNODE_ADMIN_SECRET"), "HMAC-SHA256 shared secret for mutating cluster admin HTTP endpoints (defaults to KVNODE_ADMIN_SECRET)")

		// --- AI subsystem ---
		aiFlag           = flag.Bool("ai", true, "enable the AI subsystem (anomaly detection, leader advisor, auto-tuner, NL query); has no effect unless -http-listen is also set")
		aiSampleInterval = flag.Duration("ai-sample-interval", 2*time.Second, "how often the AI engine samples metrics/cluster state")
		aiAnthropicModel = flag.String("ai-anthropic-model", "", "Anthropic model for NL-query LLM fallback; only used if ANTHROPIC_API_KEY is set in the environment")
		aiGeminiModel    = flag.String("ai-gemini-model", "", "Gemini model (default gemini-2.5-flash); only used if GEMINI_API_KEY is set in the environment. Takes priority over the Anthropic backend.")
		aiAutoTransfer   = flag.Bool("ai-auto-transfer", false, "DEFAULT OFF: automatically act on the leadership advisor's transfer recommendations rather than only displaying them. Only takes effect while this node is leader, requires -ai and -http-listen, and still goes through the same TransferLeadership safety checks (log catch-up, hysteresis margin) as a manual transfer.")
	)
	flag.Parse()

	if *idFlag == 0 {
		log.Fatalf("must supply -id")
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

	nodeDir := *dataDir
	if err := os.MkdirAll(nodeDir, 0o755); err != nil {
		log.Fatalf("cannot create data dir: %v", err)
	}

	st, err := raft.OpenStorage(nodeDir)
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

		httpSrv = httpapi.NewServer(httpapi.Config{
			Listen: *httpListen, Node: node, Engine: engine, KV: kvClient,
			Metrics: reg, AI: aiEngine, PeerHTTP: peerHTTPMap, SelfID: uint64(id),
			HTTPClient:  &http.Client{Timeout: 1500 * time.Millisecond},
			AdminSecret: *adminSecret,
		})
		if err := httpSrv.Start(); err != nil {
			log.Fatalf("cannot start http api: %v", err)
		}
		if aiEngine != nil {
			aiEngine.Start(httpSrv.StatsProvider(), *aiSampleInterval)
		}
		log.Printf("[node %d] http api + dashboard listening on %s (ai=%v)", id, httpSrv.Addr(), *aiFlag)

		if *aiAutoTransfer {
			if aiEngine == nil {
				log.Printf("[node %d] WARNING: -ai-auto-transfer set but -ai is disabled; auto-transfer will not run", id)
			} else {
				log.Printf("[node %d] AI: auto-transfer ENABLED — will automatically act on leadership advisor recommendations while leader", id)
				go runAutoTransfer(node, aiEngine, *aiSampleInterval, autoTransferStop)
			}
		}
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh

	log.Printf("[node %d] shutting down", id)
	close(autoTransferStop)
	if aiEngine != nil {
		aiEngine.Stop()
	}
	if httpSrv != nil {
		_ = httpSrv.Stop()
	}
	_ = server.Stop()
	engine.StopBackgroundGC()
	node.Stop()
	_ = st.Close()
}
