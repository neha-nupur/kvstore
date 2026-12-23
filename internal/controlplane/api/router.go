package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	backupservice "kvstore/internal/controlplane/backup"
	"kvstore/internal/controlplane/cluster"
	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/identity"
	"kvstore/internal/controlplane/infra"
	"kvstore/internal/controlplane/intelligence"
	"kvstore/internal/controlplane/kms"
	"kvstore/internal/controlplane/notify"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/security"
	"kvstore/internal/controlplane/sharding"
	"kvstore/internal/controlplane/siem"
	cptel "kvstore/internal/controlplane/telemetry"
	"kvstore/internal/dpauth"
)

// BuildInfo carries non-sensitive build metadata surfaced by /api/v2/version.
type BuildInfo struct {
	Version   string
	BuildTime string
}

// APIError is the standard typed error envelope for all /api/v2/ endpoints.
type APIError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id,omitempty"`
}

// Server exposes the /api/v2/ Control Plane HTTP API.
type Server struct {
	sys               repository.SystemRepository
	tenancy           repository.TenancyRepository
	sec               repository.SecurityRepository
	clusters          *cluster.Service
	dp                *dataplane.Aggregator
	dpClient          *dataplane.Client
	dpCredRepo        repository.DataPlaneCredentialRepository
	dpCredAuth        *dpauth.Authority
	ops               *cluster.OperationCoordinator
	backups           *backupservice.Service
	sharding          *sharding.Service
	telemetry         *cptel.Service
	telemetryVerifier *dpauth.Verifier
	intel             *intelligence.Service
	intelRepo         repository.IntelligenceRepository
	idComplianceRepo  repository.IdentityComplianceRepository
	identitySvc       *identity.Service
	kmsSvc            *kms.Service
	emailSvc          *notify.EmailService
	siemSvc           *siem.Service
	infraSvc          *infra.Service
	infraRepo         repository.InfrastructureRepository
	jwt               *security.JWTManager
	mfaJWT            *security.JWTManager
	mfaBox            *security.SecretBox
	authLimiter       *security.RateLimiter
	apiLimiter        *security.RateLimiter
	refreshTTL        time.Duration
	cookieSec         bool
	logger            *slog.Logger
	corsOrigins       []string
	webDistDir        string
	devMode           bool
	build             BuildInfo
	startedAt         time.Time
	mux               *http.ServeMux

	driftAuditMu  sync.Mutex
	lastDriftHash map[string]string
}

// NewServer wires routes and middleware for the Control Plane HTTP surface.
func NewServer(sys repository.SystemRepository, logger *slog.Logger, corsOrigins []string, webDistDir string, build BuildInfo) *Server {
	if build.Version == "" {
		build.Version = "0.1.0-phase1"
	}
	if build.BuildTime == "" {
		build.BuildTime = "dev"
	}
	s := &Server{
		sys:           sys,
		logger:        logger,
		corsOrigins:   corsOrigins,
		webDistDir:    webDistDir,
		authLimiter:   security.NewRateLimiter(15, time.Minute),
		apiLimiter:    security.NewRateLimiter(120, time.Minute),
		refreshTTL:    7 * 24 * time.Hour,
		build:         build,
		startedAt:     time.Now(),
		mux:           http.NewServeMux(),
		lastDriftHash: make(map[string]string),
	}
	s.routes()
	return s
}

// WithTenancy attaches the Phase 2 multi-tenancy repository and dev-mode setting.
func (s *Server) WithTenancy(repo repository.TenancyRepository, devMode bool) *Server {
	s.tenancy = repo
	s.devMode = devMode
	return s
}

// Handler returns the root http.Handler with middleware applied.
func (s *Server) Handler() http.Handler {
	return s.withMiddleware(s.mux)
}

// WithSecurity attaches the Phase 3 authentication, RBAC, MFA, API key, and audit subsystem.
func (s *Server) WithSecurity(sec repository.SecurityRepository, jwtMgr *security.JWTManager, mfaBox *security.SecretBox, refreshTTL time.Duration, cookieSecure bool) *Server {
	s.sec = sec
	s.jwt = jwtMgr
	if jwtMgr != nil {
		if derived, err := jwtMgr.DeriveSubManager("mfa-challenge-v1", "kvcontrol-mfa", 5*time.Minute); err == nil {
			s.mfaJWT = derived
		}
	}
	s.mfaBox = mfaBox
	if refreshTTL > 0 {
		s.refreshTTL = refreshTTL
	}
	s.cookieSec = cookieSecure
	return s
}

// WithClusters attaches the Phase 4 cluster service and Data Plane health aggregator.
func (s *Server) WithClusters(clusters *cluster.Service, dp *dataplane.Aggregator) *Server {
	s.clusters = clusters
	s.dp = dp
	return s
}

// WithOperations attaches the Phase 5.4 durable membership operation coordinator.
func (s *Server) WithOperations(ops *cluster.OperationCoordinator) *Server {
	s.ops = ops
	return s
}

// WithDataPlaneClientAuth attaches hash-only persistence, signing authority, and
// revocation propagation client for Data Plane KV client credentials.
func (s *Server) WithDataPlaneClientAuth(repo repository.DataPlaneCredentialRepository, auth *dpauth.Authority, dpClient *dataplane.Client) *Server {
	s.dpCredRepo = repo
	s.dpCredAuth = auth
	s.dpClient = dpClient
	return s
}

// WithBackups attaches the Phase 7 Control Plane backup, policy, retention, and restore orchestration service.
func (s *Server) WithBackups(svc *backupservice.Service) *Server {
	s.backups = svc
	return s
}

// WithSharding attaches the Phase 8 multi-shard topology, placement, and rebalancing service.
func (s *Server) WithSharding(svc *sharding.Service) *Server {
	s.sharding = svc
	return s
}

// WithTelemetry attaches the Phase 10 telemetry, alerting, and webhook service.
func (s *Server) WithTelemetry(svc *cptel.Service, ingestVerifier *dpauth.Verifier) *Server {
	s.telemetry = svc
	if ingestVerifier != nil {
		s.telemetryVerifier = ingestVerifier
	} else if s.dpCredAuth != nil {
		s.telemetryVerifier = s.dpCredAuth.AsVerifier()
	}
	return s
}

// WithIntelligence attaches the Phase 11 Federated Intelligence & RCA service.
func (s *Server) WithIntelligence(svc *intelligence.Service, repo repository.IntelligenceRepository) *Server {
	s.intel = svc
	s.intelRepo = repo
	return s
}

// WithIdentityCompliance attaches SSO/SCIM, SMTP, KMS/Encryption, and SIEM/Compliance services.
func (s *Server) WithIdentityCompliance(
	repo repository.IdentityComplianceRepository,
	idSvc *identity.Service,
	kmsSvc *kms.Service,
	emailSvc *notify.EmailService,
	siemSvc *siem.Service,
) *Server {
	s.idComplianceRepo = repo
	s.identitySvc = idSvc
	s.kmsSvc = kmsSvc
	s.emailSvc = emailSvc
	s.siemSvc = siemSvc
	return s
}

// WithInfra attaches Phase 13 Infrastructure Provisioning, Rolling Upgrades,
// Autoscaling, Placement, and Disaster Recovery orchestration.
func (s *Server) WithInfra(svc *infra.Service, repo repository.InfrastructureRepository) *Server {
	s.infraSvc = svc
	s.infraRepo = repo
	return s
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /api/v2/health", s.handleHealth)
	s.mux.HandleFunc("GET /api/v2/version", s.handleVersion)
	s.registerAuthRoutes()
	s.registerSecurityRoutes()
	s.registerTenancyRoutes()
	s.registerClusterRoutes()
	s.registerOperationRoutes()
	s.registerDataPlaneCredentialRoutes()
	s.registerBackupRoutes()
	s.registerShardingRoutes()
	s.registerExplorerRoutes()
	s.registerTelemetryRoutes()
	s.registerIntelligenceRoutes()
	s.registerIdentityRoutes()
	s.registerComplianceRoutes()
	s.registerInfraRoutes()
	s.mux.HandleFunc("/api/v2/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, r, http.StatusNotFound, "not_found", "API endpoint not found")
	})

	if s.webDistDir != "" {
		s.mux.HandleFunc("/", s.handleSPA)
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	dbHealth, err := s.sys.HealthCheck(ctx)
	status := "ok"
	httpCode := http.StatusOK
	if err != nil || !dbHealth.Connected {
		status = "degraded"
		httpCode = http.StatusServiceUnavailable
	}

	writeJSON(w, httpCode, map[string]any{
		"status":         status,
		"service":        "kvcontrol",
		"api_version":    "v2",
		"uptime_seconds": time.Since(s.startedAt).Seconds(),
		"timestamp":      time.Now().UTC().Format(time.RFC3339),
		"database":       dbHealth,
	})
}

func (s *Server) handleVersion(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"service":     "kvcontrol",
		"api_version": "v2",
		"version":     s.build.Version,
		"build_time":  s.build.BuildTime,
		"go_version":  runtime.Version(),
	})
}

func (s *Server) handleSPA(w http.ResponseWriter, r *http.Request) {
	clean := filepath.Clean(strings.TrimPrefix(r.URL.Path, "/"))
	if clean != "." && clean != "" {
		candidate := filepath.Join(s.webDistDir, clean)
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			http.ServeFile(w, r, candidate)
			return
		}
	}
	indexPath := filepath.Join(s.webDistDir, "index.html")
	if _, err := os.Stat(indexPath); err != nil {
		writeError(w, r, http.StatusNotFound, "frontend_not_built", "frontend dist not found")
		return
	}
	http.ServeFile(w, r, indexPath)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, r *http.Request, status int, code, msg string) {
	writeJSON(w, status, map[string]any{
		"error": APIError{
			Code:      code,
			Message:   msg,
			RequestID: RequestIDFromContext(r.Context()),
		},
	})
}
