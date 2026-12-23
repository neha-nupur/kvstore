package api

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"kvstore/internal/controlplane/notify"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/security"
	"kvstore/internal/controlplane/tenancy"
)

func (s *Server) registerAuthRoutes() {
	s.mux.HandleFunc("POST /api/v2/auth/register", s.handleRegister)
	s.mux.HandleFunc("POST /api/v2/auth/login", s.handleLogin)
	s.mux.HandleFunc("POST /api/v2/auth/mfa/verify", s.handleMFAVerify)
	s.mux.HandleFunc("POST /api/v2/auth/refresh", s.handleRefresh)
	s.mux.HandleFunc("POST /api/v2/auth/verify-email", s.handleVerifyEmail)
	s.mux.HandleFunc("POST /api/v2/auth/password-reset/request", s.handlePasswordResetRequest)
	s.mux.HandleFunc("POST /api/v2/auth/password-reset/confirm", s.handlePasswordResetConfirm)

	s.mux.HandleFunc("POST /api/v2/auth/logout", s.requireAuth(s.handleLogout))
	s.mux.HandleFunc("POST /api/v2/auth/logout-all", s.requireAuth(s.handleLogoutAll))
	s.mux.HandleFunc("GET /api/v2/auth/me", s.requireAuth(s.handleMe))
	s.mux.HandleFunc("PATCH /api/v2/auth/me", s.requireAuth(s.handleUpdateMe))
	s.mux.HandleFunc("POST /api/v2/auth/change-password", s.requireAuth(s.handleChangePassword))
	s.mux.HandleFunc("GET /api/v2/auth/sessions", s.requireAuth(s.handleListSessions))
	s.mux.HandleFunc("DELETE /api/v2/auth/sessions/{sessionId}", s.requireAuth(s.handleRevokeSession))

	s.mux.HandleFunc("POST /api/v2/auth/mfa/enroll", s.requireAuth(s.handleMFAEnroll))
	s.mux.HandleFunc("POST /api/v2/auth/mfa/activate", s.requireAuth(s.handleMFAActivate))
	s.mux.HandleFunc("POST /api/v2/auth/mfa/disable", s.requireAuth(s.handleMFADisable))
	s.mux.HandleFunc("POST /api/v2/auth/mfa/recovery-codes/rotate", s.requireAuth(s.handleRotateRecoveryCodes))
}

func (s *Server) requireSecurity(w http.ResponseWriter, r *http.Request) bool {
	if s.sec == nil || s.jwt == nil {
		writeError(w, r, http.StatusServiceUnavailable, "security_unavailable", "security subsystem not configured")
		return false
	}
	return true
}

func (s *Server) setAuthCookies(w http.ResponseWriter, accessTok, refreshTok string, accessExp, refreshExp time.Time) {
	csrfTok, _, _ := security.RandomToken(24)
	http.SetCookie(w, &http.Cookie{
		Name:     "kv_access",
		Value:    accessTok,
		Path:     "/api/v2",
		HttpOnly: true,
		Secure:   s.cookieSec,
		SameSite: http.SameSiteLaxMode,
		Expires:  accessExp,
	})
	http.SetCookie(w, &http.Cookie{
		Name:     "kv_refresh",
		Value:    refreshTok,
		Path:     "/api/v2/auth",
		HttpOnly: true,
		Secure:   s.cookieSec,
		SameSite: http.SameSiteStrictMode,
		Expires:  refreshExp,
	})
	http.SetCookie(w, &http.Cookie{
		Name:     "kv_csrf",
		Value:    csrfTok,
		Path:     "/",
		HttpOnly: false,
		Secure:   s.cookieSec,
		SameSite: http.SameSiteLaxMode,
		Expires:  refreshExp,
	})
}

func (s *Server) clearAuthCookies(w http.ResponseWriter) {
	for _, c := range []struct {
		name string
		path string
	}{
		{"kv_access", "/api/v2"},
		{"kv_refresh", "/api/v2/auth"},
		{"kv_csrf", "/"},
	} {
		http.SetCookie(w, &http.Cookie{
			Name:     c.name,
			Value:    "",
			Path:     c.path,
			MaxAge:   -1,
			HttpOnly: c.name != "kv_csrf",
			Secure:   s.cookieSec,
		})
	}
}

func (s *Server) issueSessionResponse(w http.ResponseWriter, r *http.Request, usr repository.AuthUser) {
	refreshPlain, refreshHash, err := security.RandomToken(32)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "internal_error", "failed to generate session token")
		return
	}
	refExp := time.Now().UTC().Add(s.refreshTTL)
	ses, err := s.sec.CreateSession(r.Context(), usr.ID, refreshHash, r.UserAgent(), clientIP(r), refExp)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	accessTok, accExp, err := s.jwt.Sign(usr.ID, ses.ID)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "internal_error", "failed to sign access token")
		return
	}
	_ = s.sec.RecordLogin(r.Context(), usr.ID)
	s.setAuthCookies(w, accessTok, refreshPlain, accExp, refExp)
	s.audit(r, "", usr.ID, "", "auth.login", "session", ses.ID, "success", "{}")

	writeJSON(w, http.StatusOK, map[string]any{
		"user":          usr,
		"access_token":  accessTok,
		"refresh_token": refreshPlain,
		"expires_at":    accExp.Format(time.RFC3339),
	})
}

func (s *Server) handleRegister(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	if !s.authLimiter.Allow("reg:" + clientIP(r)) {
		writeError(w, r, http.StatusTooManyRequests, "rate_limited", "too many registration attempts")
		return
	}
	var in struct {
		Email    string `json:"email"`
		Name     string `json:"name"`
		Password string `json:"password"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if err := security.ValidatePassword(in.Password); err != nil {
		writeError(w, r, http.StatusBadRequest, "weak_password", err.Error())
		return
	}
	hash, err := security.HashPassword(in.Password)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "internal_error", "failed to hash password")
		return
	}
	usr, err := s.sec.RegisterUser(r.Context(), in.Email, in.Name, hash)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}

	verPlain, verHash, _ := security.RandomToken(24)
	_ = s.sec.CreateEmailVerification(r.Context(), usr.ID, verHash, time.Now().UTC().Add(24*time.Hour))

	refreshPlain, refreshHash, err := security.RandomToken(32)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "internal_error", "failed to create session")
		return
	}
	refExp := time.Now().UTC().Add(s.refreshTTL)
	ses, err := s.sec.CreateSession(r.Context(), usr.ID, refreshHash, r.UserAgent(), clientIP(r), refExp)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	accessTok, accExp, _ := s.jwt.Sign(usr.ID, ses.ID)
	s.setAuthCookies(w, accessTok, refreshPlain, accExp, refExp)
	s.audit(r, "", usr.ID, "", "auth.register", "user", usr.ID, "success", "{}")

	resp := map[string]any{
		"user":          usr,
		"access_token":  accessTok,
		"refresh_token": refreshPlain,
		"expires_at":    accExp.Format(time.RFC3339),
	}
	if s.devMode {
		resp["dev_email_verification_token"] = verPlain
	}
	writeJSON(w, http.StatusCreated, resp)
}

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	var in struct {
		Email    string `json:"email"`
		Password string `json:"password"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	email := strings.ToLower(strings.TrimSpace(in.Email))
	if !s.authLimiter.Allow("login:"+clientIP(r)) || !s.authLimiter.Allow("login_email:"+email) {
		writeError(w, r, http.StatusTooManyRequests, "rate_limited", "too many login attempts; please try again later")
		return
	}

	usr, err := s.sec.GetUserByEmail(r.Context(), email)
	if err != nil || usr.Status != "active" || !security.VerifyPassword(in.Password, usr.PasswordHash) {
		s.audit(r, "", usr.ID, "", "auth.login", "user", usr.ID, "failure", "{}")
		writeError(w, r, http.StatusUnauthorized, "invalid_credentials", "invalid email or password")
		return
	}

	if usr.MFAEnabled {
		if s.mfaJWT == nil {
			writeError(w, r, http.StatusInternalServerError, "internal_error", "MFA challenge signing is not configured")
			return
		}
		mfaTok, _, err := s.mfaJWT.SignWithUse(usr.ID, "mfa-pending", "mfa_challenge")
		if err != nil {
			writeError(w, r, http.StatusInternalServerError, "internal_error", "failed to issue MFA challenge")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"mfa_required": true,
			"mfa_token":    mfaTok,
		})
		return
	}

	s.issueSessionResponse(w, r, usr)
}

func (s *Server) handleMFAVerify(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) || s.mfaBox == nil {
		return
	}
	if !s.authLimiter.Allow("mfa:" + clientIP(r)) {
		writeError(w, r, http.StatusTooManyRequests, "rate_limited", "too many MFA attempts")
		return
	}
	var in struct {
		MFAToken     string `json:"mfa_token"`
		Code         string `json:"code"`
		RecoveryCode string `json:"recovery_code"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if s.mfaJWT == nil {
		writeError(w, r, http.StatusInternalServerError, "internal_error", "MFA challenge verification is not configured")
		return
	}
	claims, err := s.mfaJWT.VerifyWithUse(in.MFAToken, "mfa_challenge")
	if err != nil || claims.Sid != "mfa-pending" {
		writeError(w, r, http.StatusUnauthorized, "invalid_mfa_token", "invalid or expired MFA challenge")
		return
	}
	usr, err := s.sec.GetUserByID(r.Context(), claims.Sub)
	if err != nil || !usr.MFAEnabled || usr.Status != "active" {
		writeError(w, r, http.StatusUnauthorized, "unauthorized", "MFA verification failed")
		return
	}

	verified := false
	if in.Code != "" {
		secret, err := s.mfaBox.Decrypt(usr.MFASecretEnc)
		if err == nil && security.VerifyTOTP(secret, in.Code, time.Now().UTC()) {
			verified = true
		}
	} else if in.RecoveryCode != "" {
		ok, err := s.sec.ConsumeRecoveryCode(r.Context(), usr.ID, security.NormalizeRecoveryCode(in.RecoveryCode))
		if err == nil && ok {
			verified = true
		}
	}
	if !verified {
		s.audit(r, "", usr.ID, "", "auth.mfa_verify", "user", usr.ID, "failure", "{}")
		writeError(w, r, http.StatusUnauthorized, "invalid_mfa_code", "invalid MFA or recovery code")
		return
	}

	s.issueSessionResponse(w, r, usr)
}

func (s *Server) handleRefresh(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	var rawRefresh string
	if c, err := r.Cookie("kv_refresh"); err == nil && c.Value != "" {
		rawRefresh = c.Value
	} else {
		var in struct {
			RefreshToken string `json:"refresh_token"`
		}
		if r.Body != nil && r.ContentLength != 0 {
			_ = decodeJSONBody(w, r, &in)
			rawRefresh = in.RefreshToken
		}
	}
	if rawRefresh == "" {
		writeError(w, r, http.StatusUnauthorized, "missing_refresh", "refresh token required")
		return
	}

	newPlain, newHash, err := security.RandomToken(32)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "internal_error", "failed to rotate token")
		return
	}
	newExp := time.Now().UTC().Add(s.refreshTTL)
	ses, reuse, err := s.sec.RotateSessionRefresh(r.Context(), security.HashToken(rawRefresh), newHash, newExp)
	if reuse {
		s.audit(r, "", "", "", "session.reuse_detected", "session", "", "failure", "{}")
		s.clearAuthCookies(w)
		writeError(w, r, http.StatusUnauthorized, "token_reuse", "refresh token reuse detected; all sessions revoked")
		return
	}
	if err != nil {
		s.clearAuthCookies(w)
		writeError(w, r, http.StatusUnauthorized, "invalid_refresh", "invalid or expired refresh token")
		return
	}
	accessTok, accExp, err := s.jwt.Sign(ses.UserID, ses.ID)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "internal_error", "failed to sign access token")
		return
	}
	s.setAuthCookies(w, accessTok, newPlain, accExp, newExp)
	writeJSON(w, http.StatusOK, map[string]any{
		"access_token":  accessTok,
		"refresh_token": newPlain,
		"expires_at":    accExp.Format(time.RFC3339),
	})
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	if tok := s.extractBearerOrCookie(r); tok != "" {
		if claims, err := s.jwt.Verify(tok); err == nil {
			_ = s.sec.RevokeSession(r.Context(), scope.ActorUserID, claims.Sid)
			s.audit(r, "", scope.ActorUserID, "", "auth.logout", "session", claims.Sid, "success", "{}")
		}
	}
	s.clearAuthCookies(w)
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleLogoutAll(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	if err := s.sec.RevokeAllUserSessions(r.Context(), scope.ActorUserID); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	s.audit(r, "", scope.ActorUserID, "", "auth.logout_all", "user", scope.ActorUserID, "success", "{}")
	s.clearAuthCookies(w)
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) extractBearerOrCookie(r *http.Request) string {
	if authz := r.Header.Get("Authorization"); strings.HasPrefix(authz, "Bearer ") {
		return strings.TrimSpace(strings.TrimPrefix(authz, "Bearer "))
	}
	if c, err := r.Cookie("kv_access"); err == nil {
		return c.Value
	}
	return ""
}

func (s *Server) handleMe(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	if scope.ActorUserID == "" {
		writeError(w, r, http.StatusForbidden, "forbidden", "user session required")
		return
	}
	usr, err := s.sec.GetUserByID(r.Context(), scope.ActorUserID)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, usr)
}

func (s *Server) handleUpdateMe(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	var in struct {
		Name string `json:"name"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	usr, err := s.sec.UpdateUserProfile(r.Context(), scope.ActorUserID, in.Name)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, usr)
}

func (s *Server) handleChangePassword(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	var in struct {
		CurrentPassword string `json:"current_password"`
		NewPassword     string `json:"new_password"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	usr, err := s.sec.GetUserByID(r.Context(), scope.ActorUserID)
	if err != nil || !security.VerifyPassword(in.CurrentPassword, usr.PasswordHash) {
		s.audit(r, "", scope.ActorUserID, "", "auth.password_change", "user", scope.ActorUserID, "failure", "{}")
		writeError(w, r, http.StatusUnauthorized, "invalid_credentials", "current password is incorrect")
		return
	}
	if err := security.ValidatePassword(in.NewPassword); err != nil {
		writeError(w, r, http.StatusBadRequest, "weak_password", err.Error())
		return
	}
	hash, err := security.HashPassword(in.NewPassword)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "internal_error", "failed to hash password")
		return
	}
	if err := s.sec.UpdateUserPasswordAndRevokeOthers(r.Context(), usr.ID, hash, scope.SessionID); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if !s.auditCritical(w, r, "", usr.ID, "", "auth.password_change", "user", usr.ID, "success", `{"other_sessions_revoked":true}`) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleVerifyEmail(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	var in struct {
		Token string `json:"token"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	uid, err := s.sec.VerifyEmailToken(r.Context(), security.HashToken(in.Token))
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "invalid_token", "invalid or expired verification token")
		return
	}
	s.audit(r, "", uid, "", "auth.email_verified", "user", uid, "success", "{}")
	writeJSON(w, http.StatusOK, map[string]bool{"verified": true})
}

func (s *Server) handlePasswordResetRequest(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	if !s.authLimiter.Allow("reset:" + clientIP(r)) {
		writeError(w, r, http.StatusTooManyRequests, "rate_limited", "too many reset requests")
		return
	}
	var in struct {
		Email string `json:"email"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	resp := map[string]any{"ok": true, "message": "if the account exists, a reset workflow has been initiated"}
	if usr, err := s.sec.GetUserByEmail(r.Context(), in.Email); err == nil {
		plain, hash, _ := security.RandomToken(24)
		_ = s.sec.CreatePasswordReset(r.Context(), usr.ID, hash, time.Now().UTC().Add(30*time.Minute))
		if s.emailSvc != nil {
			_, _ = s.emailSvc.SendTransactional(r.Context(), notify.Message{
				OrgID:     notify.SystemEmailOrgID,
				Recipient: usr.Email,
				Template:  "password_reset",
				Vars:      map[string]string{"token": plain},
			})
		}
		if s.devMode {
			resp["dev_reset_token"] = plain
		}
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handlePasswordResetConfirm(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	var in struct {
		Token       string `json:"token"`
		NewPassword string `json:"new_password"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	if err := security.ValidatePassword(in.NewPassword); err != nil {
		writeError(w, r, http.StatusBadRequest, "weak_password", err.Error())
		return
	}
	hash, err := security.HashPassword(in.NewPassword)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "internal_error", "failed to hash password")
		return
	}
	uid, err := s.sec.ConsumePasswordReset(r.Context(), security.HashToken(in.Token), hash)
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "invalid_token", "invalid or expired reset token")
		return
	}
	s.audit(r, "", uid, "", "auth.password_reset", "user", uid, "success", "{}")
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleListSessions(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	items, err := s.sec.ListUserSessions(r.Context(), scope.ActorUserID)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleRevokeSession(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	sid := r.PathValue("sessionId")
	if err := s.sec.RevokeSession(r.Context(), scope.ActorUserID, sid); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	s.audit(r, "", scope.ActorUserID, "", "session.revoked", "session", sid, "success", "{}")
	writeJSON(w, http.StatusOK, map[string]bool{"revoked": true})
}

func (s *Server) handleMFAEnroll(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) || s.mfaBox == nil {
		writeError(w, r, http.StatusServiceUnavailable, "mfa_unavailable", "MFA encryption key not configured")
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	usr, err := s.sec.GetUserByID(r.Context(), scope.ActorUserID)
	if err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	sec, err := security.GenerateTOTPSecret()
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "internal_error", "failed to generate MFA secret")
		return
	}
	enc, err := s.mfaBox.Encrypt(sec)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "internal_error", "failed to encrypt MFA secret")
		return
	}
	if err := s.sec.SetMFASecret(r.Context(), usr.ID, enc, false, nil); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"secret":      sec,
		"otpauth_uri": security.TOTPProvisioningURI("KVStore Enterprise", usr.Email, sec),
	})
}

func (s *Server) handleMFAActivate(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) || s.mfaBox == nil {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	var in struct {
		Code string `json:"code"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	usr, err := s.sec.GetUserByID(r.Context(), scope.ActorUserID)
	if err != nil || usr.MFASecretEnc == "" {
		writeError(w, r, http.StatusBadRequest, "mfa_not_enrolled", "enroll MFA before activating")
		return
	}
	sec, err := s.mfaBox.Decrypt(usr.MFASecretEnc)
	if err != nil || !security.VerifyTOTP(sec, in.Code, time.Now().UTC()) {
		writeError(w, r, http.StatusBadRequest, "invalid_mfa_code", "invalid TOTP verification code")
		return
	}
	plainCodes, hashes, err := security.GenerateRecoveryCodes(8)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "internal_error", "failed to generate recovery codes")
		return
	}
	if err := s.sec.SetMFASecret(r.Context(), usr.ID, usr.MFASecretEnc, true, hashes); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	if !s.auditCritical(w, r, "", usr.ID, "", "mfa.enabled", "user", usr.ID, "success", "{}") {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"mfa_enabled":    true,
		"recovery_codes": plainCodes,
	})
}

func (s *Server) handleMFADisable(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	var in struct {
		Password string `json:"password"`
	}
	if !decodeJSONBody(w, r, &in) {
		return
	}
	usr, err := s.sec.GetUserByID(r.Context(), scope.ActorUserID)
	if err != nil || !security.VerifyPassword(in.Password, usr.PasswordHash) {
		writeError(w, r, http.StatusUnauthorized, "invalid_credentials", "password reauthentication failed")
		return
	}
	if err := s.sec.DisableMFA(r.Context(), usr.ID); err != nil {
		if !errors.Is(err, repository.ErrNotFound) {
			s.writeRepoError(w, r, err)
			return
		}
	}
	if !s.auditCritical(w, r, "", usr.ID, "", "mfa.disabled", "user", usr.ID, "success", "{}") {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"mfa_enabled": false})
}

func (s *Server) handleRotateRecoveryCodes(w http.ResponseWriter, r *http.Request) {
	if !s.requireSecurity(w, r) {
		return
	}
	scope, _ := tenancy.FromContext(r.Context())
	usr, err := s.sec.GetUserByID(r.Context(), scope.ActorUserID)
	if err != nil || !usr.MFAEnabled {
		writeError(w, r, http.StatusBadRequest, "mfa_not_enabled", "MFA is not enabled")
		return
	}
	plain, hashes, err := security.GenerateRecoveryCodes(8)
	if err != nil {
		writeError(w, r, http.StatusInternalServerError, "internal_error", "failed to generate recovery codes")
		return
	}
	if err := s.sec.ReplaceRecoveryCodes(r.Context(), usr.ID, hashes); err != nil {
		s.writeRepoError(w, r, err)
		return
	}
	s.audit(r, "", usr.ID, "", "mfa.recovery_rotated", "user", usr.ID, "success", "{}")
	writeJSON(w, http.StatusOK, map[string]any{"recovery_codes": plain})
}
