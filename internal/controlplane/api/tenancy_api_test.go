package api_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kvstore/internal/controlplane/api"
	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/logging"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/security"
)

func newTenancyTestServer(t *testing.T, devMode bool) (http.Handler, *db.DB) {
	t.Helper()
	ctx := context.Background()
	d, err := db.Open(ctx, config.DriverSQLite, filepath.Join(t.TempDir(), "api.db"))
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := migrations.Run(ctx, d.SQL, config.DriverSQLite); err != nil {
		t.Fatalf("migrations.Run: %v", err)
	}
	jwtMgr, _ := security.NewJWTManager([]byte(strings.Repeat("j", 32)), "kvcontrol", "", 15*time.Minute)
	mfaBox, _ := security.NewSecretBox([]byte(strings.Repeat("m", 32)))
	srv := api.NewServer(d, logging.New("error", io.Discard), nil, "", api.BuildInfo{}).
		WithTenancy(d, devMode).
		WithSecurity(d, jwtMgr, mfaBox, 24*time.Hour, false)
	return srv.Handler(), d
}

func registerAndGetToken(t *testing.T, h http.Handler, email, name string) (string, string) {
	t.Helper()
	body := `{"email":"` + email + `","name":"` + name + `","password":"StrongPass123"}`
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/api/v2/auth/register", strings.NewReader(body)))
	if rr.Code != http.StatusCreated {
		t.Fatalf("register %s status=%d body=%s", email, rr.Code, rr.Body.String())
	}
	var resp struct {
		User        repository.AuthUser `json:"user"`
		AccessToken string              `json:"access_token"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &resp)
	return resp.AccessToken, resp.User.ID
}

func TestTenancyAPIFlowAndCrossTenantIsolation(t *testing.T) {
	h, _ := newTenancyTestServer(t, true)

	// Unauthenticated access must fail with 401
	rrUnauth := httptest.NewRecorder()
	h.ServeHTTP(rrUnauth, httptest.NewRequest(http.MethodGet, "/api/v2/orgs", nil))
	if rrUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 unauthenticated, got %d", rrUnauth.Code)
	}

	tokA, _ := registerAndGetToken(t, h, "alice@a.com", "Alice")
	tokB, _ := registerAndGetToken(t, h, "bob@b.com", "Bob")

	// Alice creates Org A; Bob creates Org B
	reqA := httptest.NewRequest(http.MethodPost, "/api/v2/orgs", strings.NewReader(`{"name":"Org A","slug":"org-a"}`))
	reqA.Header.Set("Authorization", "Bearer "+tokA)
	rrA := httptest.NewRecorder()
	h.ServeHTTP(rrA, reqA)
	if rrA.Code != http.StatusCreated {
		t.Fatalf("create org A status=%d body=%s", rrA.Code, rrA.Body.String())
	}
	var orgA repository.Organization
	_ = json.Unmarshal(rrA.Body.Bytes(), &orgA)

	reqB := httptest.NewRequest(http.MethodPost, "/api/v2/orgs", strings.NewReader(`{"name":"Org B","slug":"org-b"}`))
	reqB.Header.Set("Authorization", "Bearer "+tokB)
	rrB := httptest.NewRecorder()
	h.ServeHTTP(rrB, reqB)
	if rrB.Code != http.StatusCreated {
		t.Fatalf("create org B status=%d", rrB.Code)
	}
	var orgB repository.Organization
	_ = json.Unmarshal(rrB.Body.Bytes(), &orgB)

	// Duplicate slug -> 409
	reqDup := httptest.NewRequest(http.MethodPost, "/api/v2/orgs", strings.NewReader(`{"name":"Org A2","slug":"org-a"}`))
	reqDup.Header.Set("Authorization", "Bearer "+tokA)
	rrDup := httptest.NewRecorder()
	h.ServeHTTP(rrDup, reqDup)
	if rrDup.Code != http.StatusConflict {
		t.Fatalf("duplicate slug status=%d, want 409", rrDup.Code)
	}

	// Unknown JSON field -> 400
	reqBad := httptest.NewRequest(http.MethodPost, "/api/v2/orgs", strings.NewReader(`{"name":"X","slug":"x-org","unknown":1}`))
	reqBad.Header.Set("Authorization", "Bearer "+tokA)
	rrBad := httptest.NewRecorder()
	h.ServeHTTP(rrBad, reqBad)
	if rrBad.Code != http.StatusBadRequest {
		t.Fatalf("unknown field status=%d, want 400", rrBad.Code)
	}

	// Oversize body -> 413
	big := strings.Repeat("a", (1<<20)+100)
	reqBig := httptest.NewRequest(http.MethodPost, "/api/v2/orgs", strings.NewReader(`{"name":"`+big+`","slug":"big-org"}`))
	reqBig.Header.Set("Authorization", "Bearer "+tokA)
	rrBig := httptest.NewRecorder()
	h.ServeHTTP(rrBig, reqBig)
	if rrBig.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize body status=%d, want 413", rrBig.Code)
	}

	// Alice accessing Org B (even with forged X-Dev-Org-ID) must fail with 403 Forbidden
	reqCross := httptest.NewRequest(http.MethodGet, "/api/v2/orgs/"+orgB.ID+"/projects", nil)
	reqCross.Header.Set("Authorization", "Bearer "+tokA)
	reqCross.Header.Set("X-Dev-Org-ID", orgB.ID)
	rrCross := httptest.NewRecorder()
	h.ServeHTTP(rrCross, reqCross)
	if rrCross.Code != http.StatusForbidden {
		t.Fatalf("cross-tenant GET projects status=%d, want 403", rrCross.Code)
	}

	// Forged X-Dev-Org-ID alone without Bearer/Cookie must fail with 401
	reqForge := httptest.NewRequest(http.MethodGet, "/api/v2/orgs/"+orgB.ID, nil)
	reqForge.Header.Set("X-Dev-Org-ID", orgB.ID)
	rrForge := httptest.NewRecorder()
	h.ServeHTTP(rrForge, reqForge)
	if rrForge.Code != http.StatusUnauthorized {
		t.Fatalf("forged X-Dev-Org-ID status=%d, want 401", rrForge.Code)
	}
}
