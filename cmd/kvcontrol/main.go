// Command kvcontrol is the KVStore Enterprise Control Plane server.
// It runs independently of the kvnode/kvgateway Data Plane and manages
// control-plane metadata in PostgreSQL or SQLite, exposing /api/v2/* APIs.
package main

import (
	"context"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	kvbackup "kvstore/internal/backup"
	"kvstore/internal/controlplane/api"
	backupservice "kvstore/internal/controlplane/backup"
	"kvstore/internal/controlplane/cluster"
	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/identity"
	"kvstore/internal/controlplane/infra"
	"kvstore/internal/controlplane/intelligence"
	"kvstore/internal/controlplane/kms"
	"kvstore/internal/controlplane/logging"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/notify"
	"kvstore/internal/controlplane/security"
	"kvstore/internal/controlplane/sharding"
	"kvstore/internal/controlplane/siem"
	cptel "kvstore/internal/controlplane/telemetry"
	"kvstore/internal/dpauth"
	"kvstore/internal/tlsutil"
)

var (
	version   = "0.1.0-phase1"
	buildTime = "dev"
)

func main() {
	cfg := config.DefaultConfig()

	preflight := false
	flag.StringVar(&cfg.ListenAddr, "listen", cfg.ListenAddr, "HTTP/HTTPS listen address for control plane (env KVCONTROL_LISTEN)")
	flag.StringVar(&cfg.DBDriver, "db-driver", cfg.DBDriver, "control-plane database driver: sqlite|postgres (env KVCONTROL_DB_DRIVER)")
	flag.StringVar(&cfg.DBDSN, "db-dsn", cfg.DBDSN, "database DSN or SQLite file path (env KVCONTROL_DB_DSN)")
	flag.StringVar(&cfg.LogLevel, "log-level", cfg.LogLevel, "log level: debug|info|warn|error (env KVCONTROL_LOG_LEVEL)")
	flag.BoolVar(&cfg.DevMode, "dev-mode", cfg.DevMode, "enable explicit dev-mode conveniences (disabled by default)")
	flag.StringVar(&cfg.WebDistDir, "web-dist", cfg.WebDistDir, "optional path to built web/dist directory to serve SPA")
	flag.BoolVar(&cfg.TLSEnabled, "tls", cfg.TLSEnabled, "enable native HTTPS TLS for kvcontrol (env KVCONTROL_TLS_ENABLED)")
	flag.StringVar(&cfg.TLSCertFile, "tls-cert", cfg.TLSCertFile, "PEM TLS certificate file for kvcontrol HTTPS (env KVCONTROL_TLS_CERT_FILE)")
	flag.StringVar(&cfg.TLSKeyFile, "tls-key", cfg.TLSKeyFile, "PEM TLS private key file for kvcontrol HTTPS (env KVCONTROL_TLS_KEY_FILE)")
	flag.StringVar(&cfg.TLSClientCAFile, "tls-client-ca", cfg.TLSClientCAFile, "optional PEM CA file for client mTLS (env KVCONTROL_TLS_CLIENT_CA_FILE)")
	flag.StringVar(&cfg.TLSMinVersion, "tls-min-version", cfg.TLSMinVersion, "minimum TLS version: 1.2|1.3 (env KVCONTROL_TLS_MIN_VERSION)")
	flag.BoolVar(&preflight, "preflight", false, "run production/startup configuration preflight checks and exit")
	flag.StringVar(&cfg.BackupStorageDir, "backup-dir", cfg.BackupStorageDir, "local directory for backup repository storage (env KVCONTROL_BACKUP_STORAGE_DIR)")
	flag.Parse()

	if err := cfg.Preflight(); err != nil {
		fmt.Fprintf(os.Stderr, "invalid configuration: %v\n", err)
		os.Exit(2)
	}
	if preflight {
		fmt.Printf("kvcontrol preflight OK (dev_mode=%v, tls=%v, db_driver=%s)\n", cfg.DevMode, cfg.TLSEnabled, cfg.DBDriver)
		return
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
	var dpTLS *tls.Config
	if strings.TrimSpace(cfg.DataPlaneCAFile) != "" {
		dpTLS, err = tlsutil.ClientTLSConfig(tlsutil.Config{
			ClientCAFile: strings.TrimSpace(cfg.DataPlaneCAFile),
		})
		if err != nil {
			logger.Error("invalid KVCONTROL_DATAPLANE_CA_FILE", slog.String("error", err.Error()))
			os.Exit(2)
		}
	}
	var dpClientAuth *dpauth.Authority
	dpClientSecret := cfg.DataPlaneClientSecret
	if strings.TrimSpace(dpClientSecret) == "" && cfg.DevMode {
		dpClientSecret, _, _ = security.RandomToken(32)
		logger.Warn("dev-mode: generated ephemeral Data Plane client signing secret in memory")
	}
	if strings.TrimSpace(dpClientSecret) != "" {
		dpClientAuth, err = dpauth.NewAuthority(dpClientSecret)
		if err != nil {
			logger.Error("invalid KVCONTROL_DATAPLANE_CLIENT_SECRET", slog.String("error", err.Error()))
			os.Exit(2)
		}
	}
	dpClient := dataplane.NewClient(dataplane.ClientOptions{
		Policy: dataplane.NetworkPolicy{
			AllowLoopback: cfg.DataPlaneAllowLoopback,
			AllowedCIDRs:  allowedCIDRs,
		},
		TLSConfig:           dpTLS,
		AdminSecret:         cfg.DataPlaneAdminSecret,
		ClientAuthAuthority: dpClientAuth,
	})
	dpAgg := dataplane.NewAggregator(database, dpClient, dataplane.AggregatorOptions{})
	clusterSvc := cluster.NewService(database, nil)
	opCoord := cluster.NewOperationCoordinator(database, database, database, &dataplane.ClusterAdminAdapter{Client: dpClient}, cluster.OperationCoordinatorOptions{
		LeaseTTL:       cfg.OperationLeaseTTL,
		DefaultTimeout: cfg.OperationTimeout,
		Logger:         logger,
	})
	defer opCoord.Stop()
	recCtx, recCancel := context.WithTimeout(ctx, 15*time.Second)
	if reconciled, recErr := opCoord.RecoverIncompleteOperations(recCtx); recErr != nil {
		logger.Warn("startup operation recovery encountered error", slog.String("error", recErr.Error()))
	} else if reconciled > 0 {
		logger.Info("startup operation recovery complete", slog.Int("processed", reconciled))
	}
	recCancel()
	opCoord.StartReconciler(ctx, cfg.OperationReconcileInterval)

	var backupSvc *backupservice.Service
	if strings.TrimSpace(cfg.BackupStorageDir) != "" {
		bkStore, bErr := kvbackup.NewLocalObjectStore(cfg.BackupStorageDir)
		if bErr != nil {
			logger.Error("failed to initialize backup object store", slog.String("error", bErr.Error()))
			os.Exit(1)
		}
		var bkKeys kvbackup.KeyProvider
		if strings.TrimSpace(cfg.BackupKeyHex) != "" {
			rawKey, _ := hex.DecodeString(strings.TrimSpace(cfg.BackupKeyHex))
			bkKeys, bErr = kvbackup.NewStaticKeyringProvider(cfg.BackupKeyID, map[string][]byte{cfg.BackupKeyID: rawKey})
		} else if cfg.DevMode {
			bkKeys, bErr = kvbackup.NewDevKeyProvider(nil)
			logger.Warn("dev-mode: using ephemeral in-memory backup encryption key (backups will not survive kvcontrol restart unless KVCONTROL_BACKUP_KEY_HEX is set)")
		}
		if bErr != nil {
			logger.Error("failed to initialize backup encryption keyring", slog.String("error", bErr.Error()))
			os.Exit(1)
		}
		if bkKeys != nil {
			backupSvc, bErr = backupservice.NewService(database, database, database, dpClient, bkStore, bkKeys, backupservice.Options{
				SchedulerInterval: cfg.BackupSchedulerInterval,
				Logger:            logger,
			})
			if bErr != nil {
				logger.Error("failed to initialize backup service", slog.String("error", bErr.Error()))
				os.Exit(1)
			}
			backupSvc.StartScheduler(ctx)
			defer backupSvc.StopScheduler()
		}
	}

	shardSvc := sharding.NewService(database, database, database, dpClient, sharding.ServiceOptions{
		LeaseTTL: cfg.OperationLeaseTTL,
		Logger:   logger,
	})
	defer shardSvc.Stop()
	migCtx, migCancel := context.WithTimeout(ctx, 15*time.Second)
	if recMigs, sErr := shardSvc.RecoverMigrations(migCtx); sErr != nil {
		logger.Warn("startup shard migration recovery warning", slog.String("error", sErr.Error()))
	} else if recMigs > 0 {
		logger.Info("startup shard migration recovery complete", slog.Int("processed", recMigs))
	}
	migCancel()

	telemetrySvc := cptel.NewService(database, database, database, mfaBox, cptel.Options{
		Logger: logger,
		WebhookPolicy: dataplane.NetworkPolicy{
			AllowLoopback: cfg.DataPlaneAllowLoopback,
			AllowedCIDRs:  allowedCIDRs,
		},
	})
	telemetrySvc.Start(ctx)
	defer telemetrySvc.Stop()

	intelSvc := intelligence.NewService(database, database, database, dpAgg, database, database, database, database, intelligence.DefaultOptions(), logger)
	intelSvc.Start(ctx)
	defer intelSvc.Stop()

	kmsSvc := kms.NewService(database, cfg.MFAEncKey)
	emailSvc := notify.NewEmailService(database, kmsSvc, logger)
	emailSvc.Start(ctx)
	defer emailSvc.Stop()
	siemSvc := siem.NewService(database, kmsSvc, logger)
	siemSvc.Start(ctx)
	defer siemSvc.Stop()
	identitySvc := identity.NewService(database, database, kmsSvc)
	infraSvc := infra.NewService(database, database, opCoord, dpAgg, dpClient, database, database, intelSvc, database, kmsSvc, logger)

	apiSrv := api.NewServer(database, logger, cfg.CORSOrigins, cfg.WebDistDir, api.BuildInfo{
		Version:   version,
		BuildTime: buildTime,
	}).WithTenancy(database, cfg.DevMode).
		WithSecurity(database, jwtMgr, mfaBox, cfg.RefreshTokenTTL, cfg.CookieSecure).
		WithClusters(clusterSvc, dpAgg).
		WithOperations(opCoord).
		WithDataPlaneClientAuth(database, dpClientAuth, dpClient).
		WithBackups(backupSvc).
		WithSharding(shardSvc).
		WithTelemetry(telemetrySvc, dpClientAuth.AsVerifier()).
		WithIntelligence(intelSvc, database).
		WithIdentityCompliance(database, identitySvc, kmsSvc, emailSvc, siemSvc).
		WithInfra(infraSvc, database)

	var tlsCfg *tls.Config
	if cfg.TLSEnabled {
		tlsCfg, err = tlsutil.BuildHTTPSServerTLSConfig(tlsutil.HTTPSOptions{
			CertFile:     cfg.TLSCertFile,
			KeyFile:      cfg.TLSKeyFile,
			ClientCAFile: cfg.TLSClientCAFile,
			MinVersion:   cfg.TLSMinVersion,
		})
		if err != nil {
			logger.Error("failed to configure kvcontrol HTTPS TLS", slog.String("error", err.Error()))
			os.Exit(2)
		}
	}

	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           apiSrv.Handler(),
		TLSConfig:         tlsCfg,
		ReadTimeout:       cfg.ReadTimeout,
		ReadHeaderTimeout: cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
	}

	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		logger.Error("failed to listen", slog.String("addr", cfg.ListenAddr), slog.String("error", err.Error()))
		os.Exit(1)
	}
	serveLn := ln
	scheme := "http"
	if tlsCfg != nil {
		serveLn = tls.NewListener(ln, tlsCfg)
		scheme = "https"
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("kvcontrol listening", slog.String("addr", cfg.ListenAddr), slog.String("scheme", scheme))
		if err := httpSrv.Serve(serveLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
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
