package api_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/security"
)

func TestAuthRefreshRotationReuseAndMFA(t *testing.T) {
	h, _ := newTenancyTestServer(t, true)

	// 1. Register
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/api/v2/auth/register",
		strings.NewReader(`{"email":"sec@kv.io","name":"Sec","password":"StrongPass123"}`)))
	if rr.Code != http.StatusCreated {
		t.Fatalf("register status=%d body=%s", rr.Code, rr.Body.String())
	}
	var regResp struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &regResp)

	// 2. Refresh rotation
	rrRef := httptest.NewRecorder()
	h.ServeHTTP(rrRef, httptest.NewRequest(http.MethodPost, "/api/v2/auth/refresh",
		strings.NewReader(`{"refresh_token":"`+regResp.RefreshToken+`"}`)))
	if rrRef.Code != http.StatusOK {
		t.Fatalf("refresh status=%d body=%s", rrRef.Code, rrRef.Body.String())
	}
	var refResp struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.Unmarshal(rrRef.Body.Bytes(), &refResp)

	// 3. Reuse of old refresh token must fail AND revoke all sessions!
	rrReuse := httptest.NewRecorder()
	h.ServeHTTP(rrReuse, httptest.NewRequest(http.MethodPost, "/api/v2/auth/refresh",
		strings.NewReader(`{"refresh_token":"`+regResp.RefreshToken+`"}`)))
	if rrReuse.Code != http.StatusUnauthorized {
		t.Fatalf("reuse status=%d, want 401", rrReuse.Code)
	}
	reqMe := httptest.NewRequest(http.MethodGet, "/api/v2/auth/me", nil)
	reqMe.Header.Set("Authorization", "Bearer "+refResp.AccessToken)
	rrMe := httptest.NewRecorder()
	h.ServeHTTP(rrMe, reqMe)
	if rrMe.Code != http.StatusUnauthorized {
		t.Fatalf("expected revoked session after reuse detection, got %d", rrMe.Code)
	}

	// 4. Login again + Enroll & Activate MFA
	rrLog := httptest.NewRecorder()
	h.ServeHTTP(rrLog, httptest.NewRequest(http.MethodPost, "/api/v2/auth/login",
		strings.NewReader(`{"email":"sec@kv.io","password":"StrongPass123"}`)))
	if rrLog.Code != http.StatusOK {
		t.Fatalf("login status=%d", rrLog.Code)
	}
	var logResp struct {
		AccessToken string `json:"access_token"`
	}
	_ = json.Unmarshal(rrLog.Body.Bytes(), &logResp)

	reqEnroll := httptest.NewRequest(http.MethodPost, "/api/v2/auth/mfa/enroll", nil)
	reqEnroll.Header.Set("Authorization", "Bearer "+logResp.AccessToken)
	rrEnroll := httptest.NewRecorder()
	h.ServeHTTP(rrEnroll, reqEnroll)
	if rrEnroll.Code != http.StatusOK {
		t.Fatalf("mfa enroll status=%d body=%s", rrEnroll.Code, rrEnroll.Body.String())
	}
	var enrollResp struct {
		Secret string `json:"secret"`
	}
	_ = json.Unmarshal(rrEnroll.Body.Bytes(), &enrollResp)

	code, err := security.ComputeTOTPAt(enrollResp.Secret, time.Now().UTC())
	if err != nil {
		t.Fatalf("ComputeTOTPAt: %v", err)
	}
	reqAct := httptest.NewRequest(http.MethodPost, "/api/v2/auth/mfa/activate", strings.NewReader(`{"code":"`+code+`"}`))
	reqAct.Header.Set("Authorization", "Bearer "+logResp.AccessToken)
	rrAct := httptest.NewRecorder()
	h.ServeHTTP(rrAct, reqAct)
	if rrAct.Code != http.StatusOK {
		t.Fatalf("mfa activate status=%d body=%s", rrAct.Code, rrAct.Body.String())
	}
	var actResp struct {
		RecoveryCodes []string `json:"recovery_codes"`
	}
	_ = json.Unmarshal(rrAct.Body.Bytes(), &actResp)
	if len(actResp.RecoveryCodes) != 8 {
		t.Fatalf("expected 8 recovery codes, got %d", len(actResp.RecoveryCodes))
	}

	// 5. Login with MFA enabled -> challenge -> verify using single-use recovery code
	rrMfaLog := httptest.NewRecorder()
	h.ServeHTTP(rrMfaLog, httptest.NewRequest(http.MethodPost, "/api/v2/auth/login",
		strings.NewReader(`{"email":"sec@kv.io","password":"StrongPass123"}`)))
	var chal struct {
		MFARequired bool   `json:"mfa_required"`
		MFAToken    string `json:"mfa_token"`
	}
	_ = json.Unmarshal(rrMfaLog.Body.Bytes(), &chal)
	if !chal.MFARequired || chal.MFAToken == "" {
		t.Fatalf("expected MFA challenge, got %s", rrMfaLog.Body.String())
	}

	rrVer := httptest.NewRecorder()
	h.ServeHTTP(rrVer, httptest.NewRequest(http.MethodPost, "/api/v2/auth/mfa/verify",
		strings.NewReader(`{"mfa_token":"`+chal.MFAToken+`","recovery_code":"`+actResp.RecoveryCodes[0]+`"}`)))
	if rrVer.Code != http.StatusOK {
		t.Fatalf("mfa recovery verify status=%d body=%s", rrVer.Code, rrVer.Body.String())
	}
	// Re-using same recovery code must fail
	rrVer2 := httptest.NewRecorder()
	h.ServeHTTP(rrVer2, httptest.NewRequest(http.MethodPost, "/api/v2/auth/mfa/verify",
		strings.NewReader(`{"mfa_token":"`+chal.MFAToken+`","recovery_code":"`+actResp.RecoveryCodes[0]+`"}`)))
	if rrVer2.Code != http.StatusUnauthorized {
		t.Fatalf("expected recovery code single-use failure (401), got %d", rrVer2.Code)
	}
}

func TestRBACInvitationsAPIKeysAndAudit(t *testing.T) {
	h, _ := newTenancyTestServer(t, true)
	tokOwner, ownerID := registerAndGetToken(t, h, "owner@acme.com", "Owner")
	tokDev, devID := registerAndGetToken(t, h, "dev@acme.com", "Dev")

	// Owner creates org
	reqOrg := httptest.NewRequest(http.MethodPost, "/api/v2/orgs", strings.NewReader(`{"name":"Acme","slug":"acme-inc"}`))
	reqOrg.Header.Set("Authorization", "Bearer "+tokOwner)
	rrOrg := httptest.NewRecorder()
	h.ServeHTTP(rrOrg, reqOrg)
	var org repository.Organization
	_ = json.Unmarshal(rrOrg.Body.Bytes(), &org)

	// Owner invites Dev as developer
	reqInv := httptest.NewRequest(http.MethodPost, "/api/v2/orgs/"+org.ID+"/invitations",
		strings.NewReader(`{"email":"dev@acme.com","role_name":"developer"}`))
	reqInv.Header.Set("Authorization", "Bearer "+tokOwner)
	rrInv := httptest.NewRecorder()
	h.ServeHTTP(rrInv, reqInv)
	if rrInv.Code != http.StatusCreated {
		t.Fatalf("invite status=%d body=%s", rrInv.Code, rrInv.Body.String())
	}
	var invResp struct {
		Token string `json:"token"`
	}
	_ = json.Unmarshal(rrInv.Body.Bytes(), &invResp)

	// Dev accepts invitation
	reqAcc := httptest.NewRequest(http.MethodPost, "/api/v2/invitations/accept", strings.NewReader(`{"token":"`+invResp.Token+`"}`))
	reqAcc.Header.Set("Authorization", "Bearer "+tokDev)
	rrAcc := httptest.NewRecorder()
	h.ServeHTTP(rrAcc, reqAcc)
	if rrAcc.Code != http.StatusOK {
		t.Fatalf("accept invite status=%d body=%s", rrAcc.Code, rrAcc.Body.String())
	}

	// Dev cannot create API key (lacks apikey:manage) -> 403
	reqKeyDenied := httptest.NewRequest(http.MethodPost, "/api/v2/orgs/"+org.ID+"/api-keys",
		strings.NewReader(`{"name":"ci","scopes":["project:read"]}`))
	reqKeyDenied.Header.Set("Authorization", "Bearer "+tokDev)
	rrKeyDenied := httptest.NewRecorder()
	h.ServeHTTP(rrKeyDenied, reqKeyDenied)
	if rrKeyDenied.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for dev creating API key, got %d", rrKeyDenied.Code)
	}

	// Owner cannot remove self (last owner) -> 409 Conflict
	reqRem := httptest.NewRequest(http.MethodDelete, "/api/v2/orgs/"+org.ID+"/members/"+ownerID, nil)
	reqRem.Header.Set("Authorization", "Bearer "+tokOwner)
	rrRem := httptest.NewRecorder()
	h.ServeHTTP(rrRem, reqRem)
	if rrRem.Code != http.StatusConflict {
		t.Fatalf("expected 409 removing last owner, got %d", rrRem.Code)
	}

	// Owner creates scoped API key (project:read only)
	reqKey := httptest.NewRequest(http.MethodPost, "/api/v2/orgs/"+org.ID+"/api-keys",
		strings.NewReader(`{"name":"reader","scopes":["project:read"],"expires_in_days":30}`))
	reqKey.Header.Set("Authorization", "Bearer "+tokOwner)
	rrKey := httptest.NewRecorder()
	h.ServeHTTP(rrKey, reqKey)
	if rrKey.Code != http.StatusCreated {
		t.Fatalf("create api key status=%d body=%s", rrKey.Code, rrKey.Body.String())
	}
	var keyResp struct {
		APIKey repository.APIKey `json:"api_key"`
		Secret string            `json:"secret"`
	}
	_ = json.Unmarshal(rrKey.Body.Bytes(), &keyResp)

	// API key can read projects (200) but cannot create project (403)
	reqPRead := httptest.NewRequest(http.MethodGet, "/api/v2/orgs/"+org.ID+"/projects", nil)
	reqPRead.Header.Set("X-API-Key", keyResp.Secret)
	rrPRead := httptest.NewRecorder()
	h.ServeHTTP(rrPRead, reqPRead)
	if rrPRead.Code != http.StatusOK {
		t.Fatalf("api key read projects status=%d", rrPRead.Code)
	}

	reqPWrite := httptest.NewRequest(http.MethodPost, "/api/v2/orgs/"+org.ID+"/projects", strings.NewReader(`{"name":"P","slug":"p-1"}`))
	reqPWrite.Header.Set("X-API-Key", keyResp.Secret)
	rrPWrite := httptest.NewRecorder()
	h.ServeHTTP(rrPWrite, reqPWrite)
	if rrPWrite.Code != http.StatusForbidden {
		t.Fatalf("api key write projects status=%d, want 403", rrPWrite.Code)
	}

	// Revoke key -> 401
	reqRev := httptest.NewRequest(http.MethodDelete, "/api/v2/orgs/"+org.ID+"/api-keys/"+keyResp.APIKey.ID, nil)
	reqRev.Header.Set("Authorization", "Bearer "+tokOwner)
	h.ServeHTTP(httptest.NewRecorder(), reqRev)

	rrAfterRev := httptest.NewRecorder()
	reqPRead2 := httptest.NewRequest(http.MethodGet, "/api/v2/orgs/"+org.ID+"/projects", nil)
	reqPRead2.Header.Set("X-API-Key", keyResp.Secret)
	h.ServeHTTP(rrAfterRev, reqPRead2)
	if rrAfterRev.Code != http.StatusUnauthorized {
		t.Fatalf("revoked api key status=%d, want 401", rrAfterRev.Code)
	}

	// Owner transfers ownership to Dev
	reqXfer := httptest.NewRequest(http.MethodPost, "/api/v2/orgs/"+org.ID+"/transfer-ownership",
		strings.NewReader(`{"new_owner_user_id":"`+devID+`"}`))
	reqXfer.Header.Set("Authorization", "Bearer "+tokOwner)
	rrXfer := httptest.NewRecorder()
	h.ServeHTTP(rrXfer, reqXfer)
	if rrXfer.Code != http.StatusOK {
		t.Fatalf("transfer ownership status=%d body=%s", rrXfer.Code, rrXfer.Body.String())
	}

	// Audit logs recorded and never contain the API key secret
	reqAud := httptest.NewRequest(http.MethodGet, "/api/v2/orgs/"+org.ID+"/audit-logs", nil)
	reqAud.Header.Set("Authorization", "Bearer "+tokDev)
	rrAud := httptest.NewRecorder()
	h.ServeHTTP(rrAud, reqAud)
	if rrAud.Code != http.StatusOK {
		t.Fatalf("audit logs status=%d", rrAud.Code)
	}
	if strings.Contains(rrAud.Body.String(), keyResp.Secret) {
		t.Fatal("audit logs leaked API key secret")
	}
}
