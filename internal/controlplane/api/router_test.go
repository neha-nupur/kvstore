package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"kvstore/internal/controlplane/api"
	"kvstore/internal/controlplane/logging"
	"kvstore/internal/controlplane/repository"
)

type stubSysRepo struct {
	health repository.DBHealth
	err    error
}

func (s stubSysRepo) HealthCheck(context.Context) (repository.DBHealth, error) {
	return s.health, s.err
}

func TestHealthAndVersionEndpoints(t *testing.T) {
	srv := api.NewServer(
		stubSysRepo{health: repository.DBHealth{Driver: "sqlite", Connected: true, LatencyMS: 0.4, MigrationsApplied: 1}},
		logging.New("error", io.Discard),
		[]string{"http://localhost:5173"},
		"",
		api.BuildInfo{Version: "0.1.0-test", BuildTime: "2026-12-10"},
	)

	// Health 200
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v2/health", nil)
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("health status=%d, want 200", rr.Code)
	}
	if rr.Header().Get("X-Request-ID") == "" {
		t.Fatal("expected X-Request-ID header")
	}
	var body map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid json: %v", err)
	}
	if body["status"] != "ok" || body["api_version"] != "v2" {
		t.Fatalf("unexpected health body: %v", body)
	}

	// Version 200
	rr = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/v2/version", nil)
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("version status=%d, want 200", rr.Code)
	}
	var vbody map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &vbody); err != nil {
		t.Fatalf("invalid version json: %v", err)
	}
	if vbody["version"] != "0.1.0-test" || vbody["service"] != "kvcontrol" {
		t.Fatalf("unexpected version body: %v", vbody)
	}
}

func TestHealthDegraded503WhenDBDown(t *testing.T) {
	srv := api.NewServer(
		stubSysRepo{health: repository.DBHealth{Driver: "postgres", Connected: false}, err: errors.New("db down")},
		logging.New("error", io.Discard),
		nil,
		"",
		api.BuildInfo{},
	)
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v2/health", nil)
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when DB down, got %d", rr.Code)
	}
}

func TestUnknownAPIRouteReturnsStructured404(t *testing.T) {
	srv := api.NewServer(stubSysRepo{}, logging.New("error", io.Discard), nil, "", api.BuildInfo{})
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v2/does-not-exist", nil)
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}
}
