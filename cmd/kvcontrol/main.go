// Command kvcontrol is the KVStore Enterprise Control Plane server.
// It runs independently of the kvnode/kvgateway Data Plane and manages
// control-plane metadata in PostgreSQL or SQLite, exposing /api/v2/* APIs.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"kvstore/internal/controlplane/api"
	"kvstore/internal/controlplane/cluster"
	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/logging"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/security"
)

var (
	version   = "0.1.0-phase1"
	buildTime = "dev"
)

func main() {
	cfg := config.DefaultConfig()

	flag.StringVar(&cfg.ListenAddr, "listen", cfg.ListenAddr, "HTTP listen address for control plane (env KVCONTROL_LISTEN)")
	flag.StringVar(&cfg.DBDriver, "db-driver", cfg.DBDriver, "control-plane database driver: sqlite|postgres (env KVCONTROL_DB_DRIVER)")
	flag.StringVar(&cfg.DBDSN, "db-dsn", cfg.DBDSN, "database DSN or SQLite file path (env KVCONTROL_DB_DSN)")
	flag.StringVar(&cfg.LogLevel, "log-level", cfg.LogLevel, "log level: debug|info|warn|error (env KVCONTROL_LOG_LEVEL)")
	flag.BoolVar(&cfg.DevMode, "dev-mode", cfg.DevMode, "enable explicit dev-mode tenant header scoping (disabled by default)")
	flag.StringVar(&cfg.WebDistDir, "web-dist", cfg.WebDistDir, "optional path to built web/dist directory to serve SPA")
	flag.Parse()

	if err := cfg.Validate(); err != nil {
		fmt.Fprintf(os.Stderr, "invalid configuration: %v\n", err)
		os.Exit(2)
	}

	logger := logging.New(cfg.LogLevel, os.Stdout)
	logger.Info("starting kvcontrol", slog.Any("config", cfg.SafeSummary()))

	ctx := context.Background()
	database, err := db.Open(ctx, cfg.DBDriver, cfg.DBDSN)
	if err != nil {
		logger.Error("failed to open control-plane database", slog.String("error", err.Error()))
		os.Exit(1)
	}
	defer func() {
		if err := database.Close(); err != nil {
			logger.Error("failed to close database", slog.String("error", err.Error()))
		}
	}()

	applied, err := migrations.Run(ctx, database.SQL, cfg.DBDriver)
	if err != nil {
		logger.Error("failed to run database migrations", slog.String("error", err.Error()))
		os.Exit(1)
	}
	logger.Info("database migrations complete", slog.Int("newly_applied", applied))

	jwtSecret := cfg.JWTSecret
	mfaKey := cfg.MFAEncKey
	if cfg.DevMode {
		if len(jwtSecret) < 32 {
			jwtSecret, _, _ = security.RandomToken(32)
			logger.Warn("dev-mode: generated ephemeral JWT signing secret in memory")
		}
		if len(mfaKey) < 32 {
			mfaKey, _, _ = security.RandomToken(32)
			logger.Warn("dev-mode: generated ephemeral MFA encryption key in memory")
		}
	}
	jwtMgr, err := security.NewJWTManager([]byte(jwtSecret), "kvcontrol", "", cfg.AccessTokenTTL)
	if err != nil {
		logger.Error("failed to initialize JWT manager", slog.String("error", err.Error()))
		os.Exit(1)
	}
	mfaBox, err := security.NewSecretBox([]byte(mfaKey))
	if err != nil {
		logger.Error("failed to initialize MFA secret box", slog.String("error", err.Error()))
		os.Exit(1)
	}

	allowedCIDRs, err := dataplane.ParseAllowedCIDRs(cfg.DataPlaneAllowedCIDRs)
	if err != nil {
		logger.Error("invalid KVCONTROL_DATAPLANE_ALLOWED_CIDRS", slog.String("error", err.Error()))
		os.Exit(2)
	}
	dpClient := dataplane.NewClient(dataplane.ClientOptions{
		Policy: dataplane.NetworkPolicy{
			AllowLoopback: cfg.DataPlaneAllowLoopback,
			AllowedCIDRs:  allowedCIDRs,
		},
	})
	dpAgg := dataplane.NewAggregator(database, dpClient, dataplane.AggregatorOptions{})
	clusterSvc := cluster.NewService(database, nil)

	apiSrv := api.NewServer(database, logger, cfg.CORSOrigins, cfg.WebDistDir, api.BuildInfo{
		Version:   version,
		BuildTime: buildTime,
	}).WithTenancy(database, cfg.DevMode).
		WithSecurity(database, jwtMgr, mfaBox, cfg.RefreshTokenTTL, cfg.CookieSecure).
		WithClusters(clusterSvc, dpAgg)

	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           apiSrv.Handler(),
		ReadTimeout:       cfg.ReadTimeout,
		ReadHeaderTimeout: cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("kvcontrol listening", slog.String("addr", cfg.ListenAddr))
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	select {
	case err := <-errCh:
		if err != nil {
			logger.Error("http server error", slog.String("error", err.Error()))
			os.Exit(1)
		}
	case sig := <-sigCh:
		logger.Info("shutdown signal received", slog.String("signal", sig.String()))
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := httpSrv.Shutdown(shutCtx); err != nil {
		logger.Error("graceful http shutdown failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
	logger.Info("kvcontrol stopped cleanly")
}
