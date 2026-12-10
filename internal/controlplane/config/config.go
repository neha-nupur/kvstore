// Package config loads and validates configuration for the KVStore Enterprise
// Control Plane (cmd/kvcontrol). All settings can be supplied via environment
// variables or CLI flags; production credentials (such as PostgreSQL DSNs)
// must never be hardcoded.
package config

import (
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"time"
)

// Driver constants for the control-plane transactional metadata store.
const (
	DriverSQLite   = "sqlite"
	DriverPostgres = "postgres"
)

// Config holds validated runtime configuration for kvcontrol.
type Config struct {
	ListenAddr      string
	DBDriver        string
	DBDSN           string
	LogLevel        string
	DevMode         bool
	JWTSecret       string
	MFAEncKey       string
	AccessTokenTTL  time.Duration
	RefreshTokenTTL time.Duration
	CookieSecure    bool
	CORSOrigins            []string
	WebDistDir             string
	DataPlaneAllowLoopback bool
	DataPlaneAllowedCIDRs  string
	ReadTimeout            time.Duration
	WriteTimeout    time.Duration
	IdleTimeout     time.Duration
	ShutdownTimeout time.Duration
}

// DefaultConfig returns a safe local-development configuration using SQLite.
func DefaultConfig() Config {
	return Config{
		ListenAddr:      envOrDefault("KVCONTROL_LISTEN", "127.0.0.1:8095"),
		DBDriver:        strings.ToLower(envOrDefault("KVCONTROL_DB_DRIVER", DriverSQLite)),
		DBDSN:           envOrDefault("KVCONTROL_DB_DSN", "./controlplane.db"),
		LogLevel:        strings.ToLower(envOrDefault("KVCONTROL_LOG_LEVEL", "info")),
		DevMode:         strings.EqualFold(os.Getenv("KVCONTROL_DEV_MODE"), "true"),
		JWTSecret:       os.Getenv("KVCONTROL_JWT_SECRET"),
		MFAEncKey:       os.Getenv("KVCONTROL_MFA_ENC_KEY"),
		AccessTokenTTL:  15 * time.Minute,
		RefreshTokenTTL: 7 * 24 * time.Hour,
		CookieSecure:    !strings.EqualFold(os.Getenv("KVCONTROL_DEV_MODE"), "true"),
		CORSOrigins:            splitCSV(envOrDefault("KVCONTROL_CORS_ORIGINS", "http://localhost:5173,http://127.0.0.1:5173")),
		WebDistDir:             os.Getenv("KVCONTROL_WEB_DIST"),
		DataPlaneAllowLoopback: strings.EqualFold(os.Getenv("KVCONTROL_DEV_MODE"), "true") || strings.EqualFold(os.Getenv("KVCONTROL_DATAPLANE_ALLOW_LOOPBACK"), "true"),
		DataPlaneAllowedCIDRs:  os.Getenv("KVCONTROL_DATAPLANE_ALLOWED_CIDRS"),
		ReadTimeout:            15 * time.Second,
		WriteTimeout:    30 * time.Second,
		IdleTimeout:     60 * time.Second,
		ShutdownTimeout: 10 * time.Second,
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
	if !c.DevMode {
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

// SafeSummary returns a non-sensitive summary suitable for startup logs.
// Credentials in DBDSN are never included.
func (c Config) SafeSummary() map[string]any {
	return map[string]any{
		"listen_addr":  c.ListenAddr,
		"db_driver":    c.DBDriver,
		"log_level":    c.LogLevel,
		"dev_mode":     c.DevMode,
		"jwt_set":      len(c.JWTSecret) >= 32,
		"mfa_key_set":  len(c.MFAEncKey) >= 32,
		"cors_origins": len(c.CORSOrigins),
		"web_dist_set": c.WebDistDir != "",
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
