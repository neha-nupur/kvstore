// Package config loads and validates configuration for the KVStore Enterprise
// Control Plane (cmd/kvcontrol). All settings can be supplied via environment
// variables or CLI flags; production credentials (such as PostgreSQL DSNs)
// must never be hardcoded.
package config

import (
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"kvstore/internal/backup"
	"kvstore/internal/dpauth"
	"kvstore/internal/tlsutil"
)

// Driver constants for the control-plane transactional metadata store.
const (
	DriverSQLite   = "sqlite"
	DriverPostgres = "postgres"
)

// Config holds validated runtime configuration for kvcontrol.
type Config struct {
	ListenAddr                 string
	DBDriver                   string
	DBDSN                      string
	LogLevel                   string
	DevMode                    bool
	JWTSecret                  string
	MFAEncKey                  string
	AccessTokenTTL             time.Duration
	RefreshTokenTTL            time.Duration
	CookieSecure               bool
	CORSOrigins                []string
	WebDistDir                 string
	TLSEnabled                 bool
	TLSCertFile                string
	TLSKeyFile                 string
	TLSClientCAFile            string
	TLSMinVersion              string
	DataPlaneAllowLoopback     bool
	DataPlaneAllowedCIDRs      string
	DataPlaneAdminSecret       string
	DataPlaneClientSecret      string
	DataPlaneCAFile            string
	OperationLeaseTTL          time.Duration
	OperationTimeout           time.Duration
	OperationReconcileInterval time.Duration
	BackupStorageDir           string
	BackupKeyHex               string
	BackupKeyID                string
	BackupSchedulerInterval    time.Duration
	ReadTimeout                time.Duration
	WriteTimeout               time.Duration
	IdleTimeout                time.Duration
	ShutdownTimeout            time.Duration
}

// DefaultConfig returns a safe local-development configuration using SQLite.
func DefaultConfig() Config {
	return Config{
		ListenAddr:                 envOrDefault("KVCONTROL_LISTEN", "127.0.0.1:8095"),
		DBDriver:                   strings.ToLower(envOrDefault("KVCONTROL_DB_DRIVER", DriverSQLite)),
		DBDSN:                      envOrDefault("KVCONTROL_DB_DSN", "./controlplane.db"),
		LogLevel:                   strings.ToLower(envOrDefault("KVCONTROL_LOG_LEVEL", "info")),
		DevMode:                    strings.EqualFold(os.Getenv("KVCONTROL_DEV_MODE"), "true"),
		JWTSecret:                  os.Getenv("KVCONTROL_JWT_SECRET"),
		MFAEncKey:                  os.Getenv("KVCONTROL_MFA_ENC_KEY"),
		AccessTokenTTL:             15 * time.Minute,
		RefreshTokenTTL:            7 * 24 * time.Hour,
		CookieSecure:               !strings.EqualFold(os.Getenv("KVCONTROL_DEV_MODE"), "true"),
		CORSOrigins:                splitCSV(envOrDefault("KVCONTROL_CORS_ORIGINS", "http://localhost:5173,http://127.0.0.1:5173")),
		WebDistDir:                 os.Getenv("KVCONTROL_WEB_DIST"),
		TLSEnabled:                 strings.EqualFold(os.Getenv("KVCONTROL_TLS_ENABLED"), "true"),
		TLSCertFile:                strings.TrimSpace(os.Getenv("KVCONTROL_TLS_CERT_FILE")),
		TLSKeyFile:                 strings.TrimSpace(os.Getenv("KVCONTROL_TLS_KEY_FILE")),
		TLSClientCAFile:            strings.TrimSpace(os.Getenv("KVCONTROL_TLS_CLIENT_CA_FILE")),
		TLSMinVersion:              envOrDefault("KVCONTROL_TLS_MIN_VERSION", "1.2"),
		DataPlaneAllowLoopback:     strings.EqualFold(os.Getenv("KVCONTROL_DEV_MODE"), "true") || strings.EqualFold(os.Getenv("KVCONTROL_DATAPLANE_ALLOW_LOOPBACK"), "true"),
		DataPlaneAllowedCIDRs:      os.Getenv("KVCONTROL_DATAPLANE_ALLOWED_CIDRS"),
		DataPlaneAdminSecret:       os.Getenv("KVCONTROL_DATAPLANE_ADMIN_SECRET"),
		DataPlaneClientSecret:      os.Getenv("KVCONTROL_DATAPLANE_CLIENT_SECRET"),
		DataPlaneCAFile:            os.Getenv("KVCONTROL_DATAPLANE_CA_FILE"),
		OperationLeaseTTL:          30 * time.Second,
		OperationTimeout:           60 * time.Second,
		OperationReconcileInterval: 5 * time.Second,
		BackupStorageDir:           envOrDefault("KVCONTROL_BACKUP_STORAGE_DIR", "./backups"),
		BackupKeyHex:               strings.TrimSpace(os.Getenv("KVCONTROL_BACKUP_KEY_HEX")),
		BackupKeyID:                envOrDefault("KVCONTROL_BACKUP_KEY_ID", "cp-bk-v1"),
		BackupSchedulerInterval:    30 * time.Second,
		ReadTimeout:                15 * time.Second,
		WriteTimeout:               30 * time.Second,
		IdleTimeout:                60 * time.Second,
		ShutdownTimeout:            10 * time.Second,
	}
}

// Validate checks configuration invariants before starting the server.
func (c Config) Validate() error {
	if strings.TrimSpace(c.ListenAddr) == "" {
		return errors.New("config: listen address must not be empty")
	}
	if _, _, err := net.SplitHostPort(c.ListenAddr); err != nil {
		return fmt.Errorf("config: invalid listen address %q: %w", c.ListenAddr, err)
	}
	switch c.DBDriver {
	case DriverSQLite, DriverPostgres:
	default:
		return fmt.Errorf("config: unsupported db driver %q (want %q or %q)", c.DBDriver, DriverSQLite, DriverPostgres)
	}
	if strings.TrimSpace(c.DBDSN) == "" {
		return errors.New("config: database DSN must not be empty")
	}
	switch c.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("config: invalid log level %q (want debug|info|warn|error)", c.LogLevel)
	}
	if c.ReadTimeout <= 0 || c.WriteTimeout <= 0 || c.IdleTimeout <= 0 || c.ShutdownTimeout <= 0 {
		return errors.New("config: timeouts must be positive")
	}
	if c.OperationLeaseTTL <= 0 || c.OperationTimeout <= 0 || c.OperationReconcileInterval <= 0 {
		return errors.New("config: operation timeouts must be positive")
	}
	if !c.TLSEnabled && (c.TLSCertFile != "" || c.TLSKeyFile != "" || c.TLSClientCAFile != "") {
		return errors.New("config: KVCONTROL_TLS_CERT_FILE/KEY_FILE/CLIENT_CA_FILE require KVCONTROL_TLS_ENABLED=true")
	}
	if c.TLSEnabled {
		if _, err := tlsutil.BuildHTTPSServerTLSConfig(tlsutil.HTTPSOptions{
			CertFile:     c.TLSCertFile,
			KeyFile:      c.TLSKeyFile,
			ClientCAFile: c.TLSClientCAFile,
			MinVersion:   c.TLSMinVersion,
		}); err != nil {
			return fmt.Errorf("config: invalid TLS configuration: %w", err)
		}
	} else if !isLoopbackListen(c.ListenAddr) {
		return fmt.Errorf("config: plaintext HTTP listen on non-loopback address %q is forbidden without TLS", c.ListenAddr)
	}
	if strings.TrimSpace(c.DataPlaneClientSecret) != "" {
		if err := dpauth.ValidateDistinctSecret(c.DataPlaneClientSecret, c.DataPlaneAdminSecret, !c.DevMode); err != nil {
			return fmt.Errorf("config: %w", err)
		}
	}
	if strings.TrimSpace(c.BackupKeyHex) != "" {
		rawKey, err := hex.DecodeString(strings.TrimSpace(c.BackupKeyHex))
		if err != nil || len(rawKey) != backup.AES256KeyBytes {
			return errors.New("config: KVCONTROL_BACKUP_KEY_HEX must decode to 32 bytes")
		}
		if err := backup.ValidateKeySeparation(rawKey, c.DataPlaneAdminSecret, c.DataPlaneClientSecret, c.JWTSecret, c.MFAEncKey); err != nil {
			return fmt.Errorf("config: %w", err)
		}
	}
	if !c.DevMode {
		if !c.TLSEnabled {
			return errors.New("config: TLS must be enabled in production mode (KVCONTROL_DEV_MODE=false); no silent plaintext fallback permitted")
		}
		if !c.CookieSecure {
			return errors.New("config: CookieSecure must be true in production mode (KVCONTROL_DEV_MODE=false)")
		}
		if strings.EqualFold(os.Getenv("KVCONTROL_INSECURE_COOKIES"), "true") {
			return errors.New("config: KVCONTROL_INSECURE_COOKIES cannot be enabled in production mode")
		}
		if len(c.JWTSecret) < 32 {
			return errors.New("config: KVCONTROL_JWT_SECRET must be at least 32 bytes in production mode")
		}
		if len(c.MFAEncKey) < 32 {
			return errors.New("config: KVCONTROL_MFA_ENC_KEY must be at least 32 bytes in production mode")
		}
	}
	return nil
}

// Preflight performs full deployment readiness checks beyond baseline Validate():
// verifying strict production database requirements, non-weak cryptographic keys,
// HTTPS certificate material, and Data Plane admin/client secret parity.
func (c Config) Preflight() error {
	if err := c.Validate(); err != nil {
		return err
	}
	if c.DevMode {
		return nil
	}
	if c.DBDriver != DriverPostgres {
		return fmt.Errorf("preflight: production mode requires postgres database driver (got %q)", c.DBDriver)
	}
	if isWeakSecret(c.JWTSecret) {
		return errors.New("preflight: KVCONTROL_JWT_SECRET is weak or uniform")
	}
	if isWeakSecret(c.MFAEncKey) {
		return errors.New("preflight: KVCONTROL_MFA_ENC_KEY is weak or uniform")
	}
	if len(strings.TrimSpace(c.DataPlaneAdminSecret)) < 32 {
		return errors.New("preflight: KVCONTROL_DATAPLANE_ADMIN_SECRET must be at least 32 bytes in production mode")
	}
	if isWeakSecret(c.DataPlaneAdminSecret) {
		return errors.New("preflight: KVCONTROL_DATAPLANE_ADMIN_SECRET is weak or uniform")
	}
	if err := dpauth.ValidateDistinctSecret(c.DataPlaneClientSecret, c.DataPlaneAdminSecret, true); err != nil {
		return fmt.Errorf("preflight: KVCONTROL_DATAPLANE_CLIENT_SECRET invalid: %w", err)
	}
	if isWeakSecret(c.DataPlaneClientSecret) {
		return errors.New("preflight: KVCONTROL_DATAPLANE_CLIENT_SECRET is weak or uniform")
	}
	if strings.TrimSpace(c.BackupKeyHex) != "" {
		rawKey, err := hex.DecodeString(strings.TrimSpace(c.BackupKeyHex))
		if err != nil || len(rawKey) != backup.AES256KeyBytes {
			return errors.New("preflight: KVCONTROL_BACKUP_KEY_HEX must decode to 32 bytes")
		}
		if err := backup.ValidateKeySeparation(rawKey, c.DataPlaneAdminSecret, c.DataPlaneClientSecret, c.JWTSecret, c.MFAEncKey); err != nil {
			return fmt.Errorf("preflight: %w", err)
		}
	}
	if c.DataPlaneAllowLoopback {
		return errors.New("preflight: KVCONTROL_DATAPLANE_ALLOW_LOOPBACK must not be enabled in production mode")
	}
	for _, orig := range c.CORSOrigins {
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(orig)), "http://") {
			return fmt.Errorf("preflight: insecure HTTP CORS origin %q is not permitted in production mode", orig)
		}
	}
	return nil
}

func isLoopbackListen(addr string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		host = strings.TrimSpace(addr)
	}
	host = strings.Trim(host, "[]")
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func isWeakSecret(s string) bool {
	s = strings.TrimSpace(s)
	if len(s) < 16 {
		return true
	}
	first := s[0]
	allSame := true
	for i := 1; i < len(s); i++ {
		if s[i] != first {
			allSame = false
			break
		}
	}
	return allSame
}

// SafeSummary returns a non-sensitive summary suitable for startup logs.
// Credentials in DBDSN are never included.
func (c Config) SafeSummary() map[string]any {
	return map[string]any{
		"listen_addr":          c.ListenAddr,
		"tls_enabled":          c.TLSEnabled,
		"tls_min_version":      c.TLSMinVersion,
		"db_driver":            c.DBDriver,
		"log_level":            c.LogLevel,
		"dev_mode":             c.DevMode,
		"jwt_set":              len(c.JWTSecret) >= 32,
		"mfa_key_set":          len(c.MFAEncKey) >= 32,
		"cors_origins":         len(c.CORSOrigins),
		"web_dist_set":         c.WebDistDir != "",
		"dp_admin_secret_set":  c.DataPlaneAdminSecret != "",
		"dp_client_secret_set": c.DataPlaneClientSecret != "",
		"dp_ca_file_set":       c.DataPlaneCAFile != "",
		"backup_dir_set":       c.BackupStorageDir != "",
		"backup_key_set":       strings.TrimSpace(c.BackupKeyHex) != "",
	}
}

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
