package config

import "testing"

func TestDefaultConfigValidates(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DevMode = true
	if err := cfg.Validate(); err != nil {
		t.Fatalf("DefaultConfig().Validate() failed: %v", err)
	}
}

func TestProductionConfigRequiresSecretsAndSecureCookies(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DevMode = false
	cfg.JWTSecret = ""
	cfg.MFAEncKey = ""
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected production config without secrets to fail validation")
	}

	cfg.JWTSecret = "12345678901234567890123456789012"
	cfg.MFAEncKey = "12345678901234567890123456789012"
	cfg.CookieSecure = false
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected production config with CookieSecure=false to fail validation")
	}

	t.Setenv("KVCONTROL_INSECURE_COOKIES", "true")
	cfg.CookieSecure = true
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected production config with KVCONTROL_INSECURE_COOKIES=true to fail validation")
	}
}

func TestConfigValidationRejectsInvalidInputs(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"empty listen", func(c *Config) { c.ListenAddr = "" }},
		{"bad listen hostport", func(c *Config) { c.ListenAddr = "not-a-host-port" }},
		{"bad driver", func(c *Config) { c.DBDriver = "mysql" }},
		{"empty dsn", func(c *Config) { c.DBDSN = "" }},
		{"bad log level", func(c *Config) { c.LogLevel = "verbose" }},
		{"zero timeout", func(c *Config) { c.ReadTimeout = 0 }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			tc.mutate(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestSafeSummaryOmitsDSN(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DBDSN = "postgres://admin:supersecret@db.internal:5432/kvstore"
	summary := cfg.SafeSummary()
	for k, v := range summary {
		if s, ok := v.(string); ok && s == cfg.DBDSN {
			t.Fatalf("SafeSummary leaked DSN in key %q", k)
		}
	}
}
