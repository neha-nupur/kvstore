package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kvstore/internal/controlplane/api"
	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/security"
)

func TestS1_MFAChallengeSecurity(t *testing.T) {
	h, database := newTenancyTestServer(t, true)
	ctx := context.Background()

	// Register User A and enable MFA.
	regA := doJSON(t, h, http.MethodPost, "/api/v2/auth/register", "",
		`{"email":"mfa-a@kv.io","name":"User A","password":"StrongPass123"}`)
	if regA.Code != http.StatusCreated {
		t.Fatalf("register A: %d %s", regA.Code, regA.Body.String())
	}
	var authA struct {
		AccessToken string `json:"access_token"`
		User        struct {
			ID string `json:"id"`
		} `json:"user"`
	}
	_ = json.Unmarshal(regA.Body.Bytes(), &authA)

	// Enroll & activate MFA for User A.
	enr := doJSON(t, h, http.MethodPost, "/api/v2/auth/mfa/enroll", authA.AccessToken, "")
	if enr.Code != http.StatusOK {
		t.Fatalf("enroll: %d", enr.Code)
	}
	var enrBody struct {
		Secret string `json:"secret"`
	}
	_ = json.Unmarshal(enr.Body.Bytes(), &enrBody)
	totpCode, _ := security.ComputeTOTPAt(enrBody.Secret, time.Now().UTC())
	act := doJSON(t, h, http.MethodPost, "/api/v2/auth/mfa/activate", authA.AccessToken, `{"code":"`+totpCode+`"}`)
	if act.Code != http.StatusOK {
		t.Fatalf("activate: %d %s", act.Code, act.Body.String())
	}
	var actBody struct {
		RecoveryCodes []string `json:"recovery_codes"`
	}
	_ = json.Unmarshal(act.Body.Bytes(), &actBody)

	// Register User B and enable MFA.
	regB := doJSON(t, h, http.MethodPost, "/api/v2/auth/register", "",
		`{"email":"mfa-b@kv.io","name":"User B","password":"StrongPass123"}`)
	var authB struct {
		AccessToken string `json:"access_token"`
		User        struct {
			ID string `json:"id"`
		} `json:"user"`
	}
	_ = json.Unmarshal(regB.Body.Bytes(), &authB)
	enrB := doJSON(t, h, http.MethodPost, "/api/v2/auth/mfa/enroll", authB.AccessToken, "")
	var enrBBody struct {
		Secret string `json:"secret"`
	}
	_ = json.Unmarshal(enrB.Body.Bytes(), &enrBBody)
	totpB, _ := security.ComputeTOTPAt(enrBBody.Secret, time.Now().UTC())
	_ = doJSON(t, h, http.MethodPost, "/api/v2/auth/mfa/activate", authB.AccessToken, `{"code":"`+totpB+`"}`)

	// 1. Forged token signed with legacy static key must be rejected.
	legacyKey := "mfa-challenge-domain-separator-" + string(rune(len("kvcontrol"))) + "-kvcontrol-v2-secret-key-material"
	forgedMgr, _ := security.NewJWTManager([]byte(legacyKey), "kvcontrol-mfa", "", 5*time.Minute)
	forgedTok, _, _ := forgedMgr.Sign(authA.User.ID, "mfa-pending")
	rrForged := doJSON(t, h, http.MethodPost, "/api/v2/auth/mfa/verify", "",
		`{"mfa_token":"`+forgedTok+`","code":"`+totpCode+`"}`)
	if rrForged.Code != http.StatusUnauthorized {
		t.Fatalf("forged static-key MFA token got %d, want 401", rrForged.Code)
	}

	// 2. Access token substituted as mfa_token must be rejected.
	rrSub := doJSON(t, h, http.MethodPost, "/api/v2/auth/mfa/verify", "",
		`{"mfa_token":"`+authA.AccessToken+`","code":"`+totpCode+`"}`)
	if rrSub.Code != http.StatusUnauthorized {
		t.Fatalf("access token substituted as MFA challenge got %d, want 401", rrSub.Code)
	}

	// 3. Challenge token for User B with User A's TOTP code must be rejected.
	loginB := doJSON(t, h, http.MethodPost, "/api/v2/auth/login", "",
		`{"email":"mfa-b@kv.io","password":"StrongPass123"}`)
	var loginBBody struct {
		MFAToken string `json:"mfa_token"`
	}
	_ = json.Unmarshal(loginB.Body.Bytes(), &loginBBody)
	rrWrongUser := doJSON(t, h, http.MethodPost, "/api/v2/auth/mfa/verify", "",
		`{"mfa_token":"`+loginBBody.MFAToken+`","code":"`+totpCode+`"}`)
	if rrWrongUser.Code != http.StatusUnauthorized && totpCode != totpB {
		t.Fatalf("wrong user TOTP against User B challenge got %d, want 401", rrWrongUser.Code)
	}

	// 4. Expired MFA challenge token must be rejected.
	testJWT, _ := security.NewJWTManager([]byte("0123456789abcdef0123456789abcdef"), "kvcontrol", "", 15*time.Minute)
	expSub, _ := testJWT.DeriveSubManager("mfa-challenge-v1", "kvcontrol-mfa", -1*time.Minute)
	expTok, _, _ := expSub.SignWithUse(authA.User.ID, "mfa-pending", "mfa_challenge")
	rrExp := doJSON(t, h, http.MethodPost, "/api/v2/auth/mfa/verify", "",
		`{"mfa_token":"`+expTok+`","code":"`+totpCode+`"}`)
	if rrExp.Code != http.StatusUnauthorized {
		t.Fatalf("expired MFA challenge got %d, want 401", rrExp.Code)
	}

	// 5. Valid login challenge works with both TOTP and recovery code.
	loginA := doJSON(t, h, http.MethodPost, "/api/v2/auth/login", "",
		`{"email":"mfa-a@kv.io","password":"StrongPass123"}`)
	var loginABody struct {
		MFARequired bool   `json:"mfa_required"`
		MFAToken    string `json:"mfa_token"`
	}
	_ = json.Unmarshal(loginA.Body.Bytes(), &loginABody)
	if !loginABody.MFARequired || loginABody.MFAToken == "" {
		t.Fatalf("expected mfa_required=true")
	}
	rrOK := doJSON(t, h, http.MethodPost, "/api/v2/auth/mfa/verify", "",
		`{"mfa_token":"`+loginABody.MFAToken+`","code":"`+totpCode+`"}`)
	if rrOK.Code != http.StatusOK {
		t.Fatalf("valid TOTP MFA verify got %d %s", rrOK.Code, rrOK.Body.String())
	}

	rrRec := doJSON(t, h, http.MethodPost, "/api/v2/auth/mfa/verify", "",
		`{"mfa_token":"`+loginABody.MFAToken+`","recovery_code":"`+actBody.RecoveryCodes[0]+`"}`)
	if rrRec.Code != http.StatusOK {
		t.Fatalf("valid recovery-code MFA verify got %d %s", rrRec.Code, rrRec.Body.String())
	}
	_ = database.Close()
	_ = ctx
}

func TestS2_APIKeyPrivilegeEscalationDenied(t *testing.T) {
	h, database := newTenancyTestServer(t, true)
	ctx := context.Background()

	// Owner creates org.
	regOwner := doJSON(t, h, http.MethodPost, "/api/v2/auth/register", "",
		`{"email":"owner-s2@kv.io","name":"Owner","password":"StrongPass123"}`)
	var ownerAuth struct {
		AccessToken string `json:"access_token"`
		User        struct {
			ID string `json:"id"`
		} `json:"user"`
	}
	_ = json.Unmarshal(regOwner.Body.Bytes(), &ownerAuth)

	orgRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs", ownerAuth.AccessToken,
		`{"name":"SecOrg","slug":"secorg-s2"}`)
	if orgRes.Code != http.StatusCreated {
		t.Fatalf("create org: %d %s", orgRes.Code, orgRes.Body.String())
	}
	var org repository.Organization
	_ = json.Unmarshal(orgRes.Body.Bytes(), &org)

	// Owner mints a restricted API key with ONLY apikey:manage.
	keyRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/api-keys", ownerAuth.AccessToken,
		`{"name":"key-mgr","scopes":["apikey:manage"],"expires_in_days":30}`)
	if keyRes.Code != http.StatusCreated {
		t.Fatalf("owner create key: %d %s", keyRes.Code, keyRes.Body.String())
	}
	var keyBody struct {
		Secret string `json:"secret"`
	}
	_ = json.Unmarshal(keyRes.Body.Bytes(), &keyBody)

	// Owner also mints a high-privilege key with org:delete + apikey:manage.
	hiRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/api-keys", ownerAuth.AccessToken,
		`{"name":"high-priv","scopes":["org:delete","apikey:manage"]}`)
	if hiRes.Code != http.StatusCreated {
		t.Fatalf("owner create high-priv key: %d", hiRes.Code)
	}
	var hiBody struct {
		APIKey repository.APIKey `json:"api_key"`
	}
	_ = json.Unmarshal(hiRes.Body.Bytes(), &hiBody)

	// 1. Restricted API key attempting to mint org:delete must be 403.
	esc1 := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/api-keys", keyBody.Secret,
		`{"name":"esc1","scopes":["org:delete"]}`)
	if esc1.Code != http.StatusForbidden {
		t.Fatalf("API key minting org:delete got %d, want 403 (%s)", esc1.Code, esc1.Body.String())
	}

	// 2. Restricted API key attempting to mint security:manage must be 403.
	esc2 := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/api-keys", keyBody.Secret,
		`{"name":"esc2","scopes":["security:manage"]}`)
	if esc2.Code != http.StatusForbidden {
		t.Fatalf("API key minting security:manage got %d, want 403", esc2.Code)
	}

	// 3. Unknown permission scope must be rejected (400).
	badScope := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/api-keys", ownerAuth.AccessToken,
		`{"name":"bad","scopes":["not:a:real:perm"]}`)
	if badScope.Code != http.StatusBadRequest {
		t.Fatalf("unknown permission scope got %d, want 400", badScope.Code)
	}

	// 4. Restricted API key attempting to rotate high-privilege key must be 403.
	escRot := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/api-keys/"+hiBody.APIKey.ID+"/rotate", keyBody.Secret, "")
	if escRot.Code != http.StatusForbidden {
		t.Fatalf("restricted API key rotating high-priv key got %d, want 403", escRot.Code)
	}

	// 5. Developer user cannot create key (403 from RBAC middleware).
	regDev := doJSON(t, h, http.MethodPost, "/api/v2/auth/register", "",
		`{"email":"dev-s2@kv.io","name":"Dev","password":"StrongPass123"}`)
	var devAuth struct {
		AccessToken string `json:"access_token"`
		User        struct {
			ID string `json:"id"`
		} `json:"user"`
	}
	_ = json.Unmarshal(regDev.Body.Bytes(), &devAuth)
	_, _ = database.UpsertOrgMembership(ctx, org.ID, devAuth.User.ID, rbac.RoleDeveloper)
	devEsc := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/api-keys", devAuth.AccessToken,
		`{"name":"dev-key","scopes":["org:delete"]}`)
	if devEsc.Code != http.StatusForbidden {
		t.Fatalf("developer creating key got %d, want 403", devEsc.Code)
	}

	// 6. Restricted API key CAN mint a key with subset of its own scope (apikey:manage).
	okSub := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/api-keys", keyBody.Secret,
		`{"name":"sub-key","scopes":["apikey:manage"]}`)
	if okSub.Code != http.StatusCreated {
		t.Fatalf("API key minting same scope got %d, want 201 (%s)", okSub.Code, okSub.Body.String())
	}

	// 7. Owner CAN rotate high-privilege key.
	okRot := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/api-keys/"+hiBody.APIKey.ID+"/rotate", ownerAuth.AccessToken, "")
	if okRot.Code != http.StatusOK {
		t.Fatalf("owner rotating key got %d, want 200", okRot.Code)
	}
}

func TestS3_PasswordChangeRevokesOtherSessions(t *testing.T) {
	h, _ := newTenancyTestServer(t, true)

	_ = doJSON(t, h, http.MethodPost, "/api/v2/auth/register", "",
		`{"email":"pw-s3@kv.io","name":"PW User","password":"StrongPass123"}`)

	// Session A
	loginA := doJSON(t, h, http.MethodPost, "/api/v2/auth/login", "",
		`{"email":"pw-s3@kv.io","password":"StrongPass123"}`)
	var sesA struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.Unmarshal(loginA.Body.Bytes(), &sesA)

	// Session B
	loginB := doJSON(t, h, http.MethodPost, "/api/v2/auth/login", "",
		`{"email":"pw-s3@kv.io","password":"StrongPass123"}`)
	var sesB struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.Unmarshal(loginB.Body.Bytes(), &sesB)

	// Change password via Session A.
	chg := doJSON(t, h, http.MethodPost, "/api/v2/auth/change-password", sesA.AccessToken,
		`{"current_password":"StrongPass123","new_password":"NewStrongPass456"}`)
	if chg.Code != http.StatusOK {
		t.Fatalf("change password: %d %s", chg.Code, chg.Body.String())
	}

	// Session A remains valid.
	meA := doJSON(t, h, http.MethodGet, "/api/v2/auth/me", sesA.AccessToken, "")
	if meA.Code != http.StatusOK {
		t.Fatalf("current session A should remain valid, got %d", meA.Code)
	}

	// Session B access token is revoked.
	meB := doJSON(t, h, http.MethodGet, "/api/v2/auth/me", sesB.AccessToken, "")
	if meB.Code != http.StatusUnauthorized {
		t.Fatalf("other session B access token should be 401, got %d", meB.Code)
	}

	// Session B refresh token is revoked.
	refB := doJSON(t, h, http.MethodPost, "/api/v2/auth/refresh", "", `{"refresh_token":"`+sesB.RefreshToken+`"}`)
	if refB.Code != http.StatusUnauthorized {
		t.Fatalf("other session B refresh token should be 401, got %d", refB.Code)
	}
}

func TestS4_CreateOrgRequiresJWTSession(t *testing.T) {
	h, _ := newTenancyTestServer(t, true)

	reg := doJSON(t, h, http.MethodPost, "/api/v2/auth/register", "",
		`{"email":"org-s4@kv.io","name":"Org Creator","password":"StrongPass123"}`)
	var auth struct {
		AccessToken string `json:"access_token"`
	}
	_ = json.Unmarshal(reg.Body.Bytes(), &auth)

	// JWT user can create org.
	orgRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs", auth.AccessToken,
		`{"name":"S4 Org","slug":"s4-org"}`)
	if orgRes.Code != http.StatusCreated {
		t.Fatalf("JWT create org: %d %s", orgRes.Code, orgRes.Body.String())
	}
	var org repository.Organization
	_ = json.Unmarshal(orgRes.Body.Bytes(), &org)

	// Mint API key inside org.
	keyRes := doJSON(t, h, http.MethodPost, "/api/v2/orgs/"+org.ID+"/api-keys", auth.AccessToken,
		`{"name":"api-s4","scopes":["org:update"]}`)
	var keyBody struct {
		Secret string `json:"secret"`
	}
	_ = json.Unmarshal(keyRes.Body.Bytes(), &keyBody)

	// API key CANNOT create a new organization.
	apiOrg := doJSON(t, h, http.MethodPost, "/api/v2/orgs", keyBody.Secret,
		`{"name":"Illegal Org","slug":"illegal-org"}`)
	if apiOrg.Code != http.StatusForbidden {
		t.Fatalf("API key creating org got %d, want 403 (%s)", apiOrg.Code, apiOrg.Body.String())
	}
}

type failingAuditRepo struct {
	repository.SecurityRepository
}

func (f failingAuditRepo) AppendAuditEvent(ctx context.Context, ev repository.AuditEvent) error {
	return errors.New("simulated audit store outage")
}

func TestS6_AuditWriteFailureFailsClosedOnCriticalOps(t *testing.T) {
	ctx := context.Background()
	dsn := filepath.Join(t.TempDir(), "s6.db")
	d, err := db.Open(ctx, config.DriverSQLite, dsn)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := migrations.Run(ctx, d.SQL, config.DriverSQLite); err != nil {
		t.Fatalf("migrations: %v", err)
	}

	logger := slog.New(slog.DiscardHandler)
	jwtMgr, _ := security.NewJWTManager([]byte("0123456789abcdef0123456789abcdef"), "kvcontrol", "", 15*time.Minute)
	box, _ := security.NewSecretBox([]byte("0123456789abcdef0123456789abcdef"))
	srv := api.NewServer(d, logger, nil, "", api.BuildInfo{}).
		WithTenancy(d, true).
		WithSecurity(failingAuditRepo{SecurityRepository: d}, jwtMgr, box, time.Hour, false)
	h := srv.Handler()

	reg := doJSON(t, h, http.MethodPost, "/api/v2/auth/register", "",
		`{"email":"s6@kv.io","name":"S6","password":"StrongPass123"}`)
	var auth struct {
		AccessToken string `json:"access_token"`
	}
	_ = json.Unmarshal(reg.Body.Bytes(), &auth)

	chg := doJSON(t, h, http.MethodPost, "/api/v2/auth/change-password", auth.AccessToken,
		`{"current_password":"StrongPass123","new_password":"NewStrongPass456"}`)
	if chg.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 audit_unavailable on critical audit failure, got %d %s", chg.Code, chg.Body.String())
	}
}

func doJSON(t *testing.T, h http.Handler, method, path, bearer, body string) *httptest.ResponseRecorder {
	t.Helper()
	var r *http.Request
	if body != "" {
		r = httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
	} else {
		r = httptest.NewRequest(method, path, nil)
	}
	if bearer != "" {
		if strings.HasPrefix(bearer, "kva_") {
			r.Header.Set("X-API-Key", bearer)
		} else {
			r.Header.Set("Authorization", "Bearer "+bearer)
		}
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, r)
	return rr
}
