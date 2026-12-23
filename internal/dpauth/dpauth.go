// Package dpauth implements scoped, expiring, revocable Data Plane KV client
// credentials with completely offline node/gateway verification and zero runtime
// dependency on the Control Plane.
//
// Security invariants:
//   - Client auth signing keys MUST be distinct from administrative HMAC secrets.
//   - Tokens carry explicit jti, kid, org/cluster bindings, scopes, and expiry.
//   - Revocations are checked locally against an in-memory and optionally
//     disk-backed CRL pushed out-of-band; verification never blocks on kvcontrol.
package dpauth

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	TokenPrefix = "kvc1."
	Issuer      = "kvstore-dp"

	MinDevSecretLen  = 16
	MinProdSecretLen = 32
	MaxTokenTTL      = 365 * 24 * time.Hour

	ScopeKVRead           = "kv:read"
	ScopeKVWrite          = "kv:write"
	ScopeStatusRead       = "status:read"
	ScopeMetricsRead      = "metrics:read"
	ScopeEventsRead       = "events:read"
	ScopeAIRead           = "ai:read"
	ScopeAIQuery          = "ai:query"
	ScopeDataRead         = "data:read"
	ScopeDataKeysList     = "data:keys:list"
	ScopeDataHistoryRead  = "data:history:read"
	ScopeDataTxnsRead     = "data:transactions:read"
	ScopeDataMetadataRead = "data:metadata:read"
	ScopeDataExport       = "data:export"
	ScopeTelemetryWrite   = "telemetry:write"
	ScopeTelemetryRead    = "telemetry:read"
)

var (
	ErrMissingSecret   = errors.New("dpauth: client auth secret not configured")
	ErrWeakSecret      = errors.New("dpauth: client auth secret is too short")
	ErrSecretReuse     = errors.New("dpauth: client auth secret must not match admin HMAC secret")
	ErrInvalidToken    = errors.New("dpauth: invalid or malformed client credential")
	ErrExpiredToken    = errors.New("dpauth: client credential expired")
	ErrNotYetValid     = errors.New("dpauth: client credential not yet valid")
	ErrRevokedToken    = errors.New("dpauth: client credential revoked")
	ErrMissingScope    = errors.New("dpauth: insufficient credential scope")
	ErrTenantMismatch  = errors.New("dpauth: credential org or cluster binding mismatch")
	ErrInvalidScope    = errors.New("dpauth: unsupported client scope")
	ErrInvalidDuration = errors.New("dpauth: expiration must be positive")
)

var validScopes = []string{
	ScopeKVRead,
	ScopeKVWrite,
	ScopeStatusRead,
	ScopeMetricsRead,
	ScopeEventsRead,
	ScopeAIRead,
	ScopeAIQuery,
	ScopeDataRead,
	ScopeDataKeysList,
	ScopeDataHistoryRead,
	ScopeDataTxnsRead,
	ScopeDataMetadataRead,
	ScopeDataExport,
	ScopeTelemetryWrite,
	ScopeTelemetryRead,
}

// ValidScopes returns a copy of all valid Data Plane client credential scopes.
func ValidScopes() []string {
	out := make([]string, len(validScopes))
	copy(out, validScopes)
	return out
}

// ValidateScopes verifies that scopes is non-empty and contains only supported scopes.
func ValidateScopes(scopes []string) error {
	if len(scopes) == 0 {
		return fmt.Errorf("%w: at least one scope is required", ErrInvalidScope)
	}
	for _, sc := range scopes {
		if !slices.Contains(validScopes, sc) {
			return fmt.Errorf("%w: %q", ErrInvalidScope, sc)
		}
	}
	return nil
}

// ValidateDistinctSecret enforces cryptographic separation between Data Plane client
// signing material and the administrative HMAC secret.
func ValidateDistinctSecret(clientSecret, adminSecret string, production bool) error {
	cs := strings.TrimSpace(clientSecret)
	if cs == "" {
		return ErrMissingSecret
	}
	minLen := MinDevSecretLen
	if production {
		minLen = MinProdSecretLen
	}
	if len(cs) < minLen {
		return fmt.Errorf("%w: must be at least %d bytes", ErrWeakSecret, minLen)
	}
	as := strings.TrimSpace(adminSecret)
	if as != "" && subtle.ConstantTimeCompare([]byte(cs), []byte(as)) == 1 {
		return ErrSecretReuse
	}
	return nil
}

// Claims represents verified claims inside a signed Data Plane client credential.
type Claims struct {
	JTI       string   `json:"jti"`
	KID       string   `json:"kid"`
	Iss       string   `json:"iss"`
	Sub       string   `json:"sub"`
	OrgID     string   `json:"org,omitempty"`
	ClusterID string   `json:"cid,omitempty"`
	Scopes    []string `json:"scp"`
	Iat       int64    `json:"iat"`
	Nbf       int64    `json:"nbf"`
	Exp       int64    `json:"exp"`
}

// IssueInput describes parameters for issuing a signed Data Plane client credential.
type IssueInput struct {
	JTI       string
	Subject   string
	OrgID     string
	ClusterID string
	Scopes    []string
	TTL       time.Duration
	NotBefore time.Time
}

// KeyEntry identifies one active signing/verification key in a keyring.
type KeyEntry struct {
	KID    string
	Secret []byte
}

// Authority mints signed Data Plane client credentials using an active KID.
type Authority struct {
	activeKID string
	keys      map[string][]byte
	nowFn     func() time.Time
}

// NewAuthority creates an Authority from a single secret (kid "v1").
func NewAuthority(secret string) (*Authority, error) {
	if err := ValidateDistinctSecret(secret, "", false); err != nil {
		return nil, err
	}
	return NewAuthorityKeyring("v1", map[string]string{"v1": secret})
}

// NewAuthorityKeyring creates an Authority supporting key rotation across KIDs.
func NewAuthorityKeyring(activeKID string, secrets map[string]string) (*Authority, error) {
	if strings.TrimSpace(activeKID) == "" {
		return nil, errors.New("dpauth: active KID is required")
	}
	if len(secrets) == 0 {
		return nil, ErrMissingSecret
	}
	keys := make(map[string][]byte, len(secrets))
	for kid, sec := range secrets {
		if strings.TrimSpace(kid) == "" {
			return nil, errors.New("dpauth: empty KID in keyring")
		}
		if err := ValidateDistinctSecret(sec, "", false); err != nil {
			return nil, fmt.Errorf("key %q: %w", kid, err)
		}
		keys[kid] = deriveClientSubkey(kid, []byte(sec))
	}
	if _, ok := keys[activeKID]; !ok {
		return nil, fmt.Errorf("dpauth: active KID %q missing from keyring", activeKID)
	}
	return &Authority{
		activeKID: activeKID,
		keys:      keys,
		nowFn:     func() time.Time { return time.Now().UTC() },
	}, nil
}

// Issue mints a signed, expiring, scoped client credential and returns (token, claims, sha256Hex, error).
func (a *Authority) Issue(in IssueInput) (string, Claims, string, error) {
	if a == nil {
		return "", Claims{}, "", ErrMissingSecret
	}
	if err := ValidateScopes(in.Scopes); err != nil {
		return "", Claims{}, "", err
	}
	if in.TTL <= 0 || in.TTL > MaxTokenTTL {
		return "", Claims{}, "", ErrInvalidDuration
	}
	jti := strings.TrimSpace(in.JTI)
	if jti == "" {
		r, err := RandomID("kvc")
		if err != nil {
			return "", Claims{}, "", err
		}
		jti = r
	}
	sub := strings.TrimSpace(in.Subject)
	if sub == "" {
		sub = "dp-client"
	}
	now := a.nowFn().UTC()
	nbf := now
	if !in.NotBefore.IsZero() {
		nbf = in.NotBefore.UTC()
	}
	exp := now.Add(in.TTL)
	claims := Claims{
		JTI:       jti,
		KID:       a.activeKID,
		Iss:       Issuer,
		Sub:       sub,
		OrgID:     strings.TrimSpace(in.OrgID),
		ClusterID: strings.TrimSpace(in.ClusterID),
		Scopes:    dedupSorted(in.Scopes),
		Iat:       now.Unix(),
		Nbf:       nbf.Unix(),
		Exp:       exp.Unix(),
	}
	payloadBytes, err := json.Marshal(claims)
	if err != nil {
		return "", Claims{}, "", err
	}
	payloadEnc := base64.RawURLEncoding.EncodeToString(payloadBytes)
	signingInput := TokenPrefix + payloadEnc
	sig := hmacSign(a.keys[a.activeKID], []byte(signingInput))
	token := signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
	return token, claims, HashToken(token), nil
}

// AsVerifier returns an offline Verifier sharing the Authority's active signing keys.
func (a *Authority) AsVerifier() *Verifier {
	if a == nil {
		return nil
	}
	cloned := make(map[string][]byte, len(a.keys))
	for k, v := range a.keys {
		buf := make([]byte, len(v))
		copy(buf, v)
		cloned[k] = buf
	}
	nowFn := a.nowFn
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &Verifier{
		keys:    cloned,
		revoked: make(map[string]time.Time),
		nowFn:   nowFn,
	}
}

// VerifierOptions configures offline Data Plane token verification and optional revocation persistence.
type VerifierOptions struct {
	Keys              map[string]string
	ExpectedOrgID     string
	ExpectedClusterID string
	RevocationFile    string
	StaticHashes      map[string]StaticTokenPolicy // optional SHA-256 hex digest -> policy
	NowFn             func() time.Time             // optional clock override for deterministic tests
}

// StaticTokenPolicy defines permissions for an optional pre-hashed static bearer credential.
type StaticTokenPolicy struct {
	Subject   string
	OrgID     string
	ClusterID string
	Scopes    []string
	ExpiresAt *time.Time
}

// Verifier validates client credentials completely offline without calling the Control Plane.
type Verifier struct {
	mu           sync.RWMutex
	keys         map[string][]byte
	expectedOrg  string
	expectedCID  string
	revoked      map[string]time.Time // jti -> expires_at
	revFile      string
	staticHashes map[string]StaticTokenPolicy
	nowFn        func() time.Time
}

// NewVerifier constructs an offline Verifier. If RevocationFile is non-empty and exists,
// existing unexpired revocations are loaded on startup.
func NewVerifier(opts VerifierOptions) (*Verifier, error) {
	if len(opts.Keys) == 0 && len(opts.StaticHashes) == 0 {
		return nil, ErrMissingSecret
	}
	keys := make(map[string][]byte, len(opts.Keys))
	for kid, sec := range opts.Keys {
		if strings.TrimSpace(kid) == "" {
			return nil, errors.New("dpauth: empty KID in keyring")
		}
		if err := ValidateDistinctSecret(sec, "", false); err != nil {
			return nil, fmt.Errorf("key %q: %w", kid, err)
		}
		keys[kid] = deriveClientSubkey(kid, []byte(sec))
	}
	nowFn := opts.NowFn
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	v := &Verifier{
		keys:         keys,
		expectedOrg:  strings.TrimSpace(opts.ExpectedOrgID),
		expectedCID:  strings.TrimSpace(opts.ExpectedClusterID),
		revoked:      make(map[string]time.Time),
		revFile:      strings.TrimSpace(opts.RevocationFile),
		staticHashes: opts.StaticHashes,
		nowFn:        nowFn,
	}
	if err := v.loadRevocations(); err != nil {
		return nil, err
	}
	return v, nil
}

// NewSingleKeyVerifier builds a Verifier from a single client-auth secret (kid "v1").
func NewSingleKeyVerifier(secret, revocationFile string) (*Verifier, error) {
	if err := ValidateDistinctSecret(secret, "", false); err != nil {
		return nil, err
	}
	return NewVerifier(VerifierOptions{
		Keys:           map[string]string{"v1": secret},
		RevocationFile: revocationFile,
	})
}

// Revoke records a revoked jti until exp (or default 30d if zero) and persists cleanly if configured.
func (v *Verifier) Revoke(jti string, exp time.Time) error {
	jti = strings.TrimSpace(jti)
	if jti == "" {
		return errors.New("dpauth: jti is required for revocation")
	}
	now := v.nowFn().UTC()
	if exp.IsZero() {
		exp = now.Add(30 * 24 * time.Hour)
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.pruneRevokedLocked(now)
	v.revoked[jti] = exp.UTC()
	return v.saveRevocationsLocked()
}

// UpdateKeys replaces active verification keys atomically (supporting key rotation).
func (v *Verifier) UpdateKeys(secrets map[string]string) error {
	if len(secrets) == 0 {
		return ErrMissingSecret
	}
	keys := make(map[string][]byte, len(secrets))
	for kid, sec := range secrets {
		if strings.TrimSpace(kid) == "" {
			return errors.New("dpauth: empty KID in keyring")
		}
		if err := ValidateDistinctSecret(sec, "", false); err != nil {
			return fmt.Errorf("key %q: %w", kid, err)
		}
		keys[kid] = deriveClientSubkey(kid, []byte(sec))
	}
	v.mu.Lock()
	v.keys = keys
	v.mu.Unlock()
	return nil
}

// Verify checks token format, signature/hash in constant time, temporal validity,
// revocation status, optional org/cluster bindings, and requiredScope (if non-empty).
func (v *Verifier) Verify(token, requiredScope string) (Claims, error) {
	if v == nil {
		return Claims{}, ErrMissingSecret
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return Claims{}, ErrInvalidToken
	}

	if strings.HasPrefix(token, TokenPrefix) {
		return v.verifySigned(token, requiredScope)
	}
	return v.verifyStaticHash(token, requiredScope)
}

func (v *Verifier) verifySigned(token, requiredScope string) (Claims, error) {
	rest := strings.TrimPrefix(token, TokenPrefix)
	parts := strings.Split(rest, ".")
	if len(parts) != 2 {
		return Claims{}, ErrInvalidToken
	}
	payloadEnc, sigEnc := parts[0], parts[1]
	payloadBytes, err := base64.RawURLEncoding.DecodeString(payloadEnc)
	if err != nil {
		return Claims{}, ErrInvalidToken
	}
	sigBytes, err := base64.RawURLEncoding.DecodeString(sigEnc)
	if err != nil {
		return Claims{}, ErrInvalidToken
	}

	var claims Claims
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return Claims{}, ErrInvalidToken
	}
	if claims.JTI == "" || claims.KID == "" || claims.Iss != Issuer || claims.Exp <= 0 {
		return Claims{}, ErrInvalidToken
	}

	v.mu.RLock()
	key, okKey := v.keys[claims.KID]
	expRev, isRevoked := v.revoked[claims.JTI]
	expectedOrg := v.expectedOrg
	expectedCID := v.expectedCID
	v.mu.RUnlock()

	if !okKey {
		return Claims{}, ErrInvalidToken
	}
	expectedSig := hmacSign(key, []byte(TokenPrefix+payloadEnc))
	if !hmac.Equal(sigBytes, expectedSig) {
		return Claims{}, ErrInvalidToken
	}

	now := v.nowFn().UTC()
	nowUnix := now.Unix()
	if claims.Nbf > 0 && nowUnix < claims.Nbf {
		return Claims{}, ErrNotYetValid
	}
	if nowUnix >= claims.Exp {
		return Claims{}, ErrExpiredToken
	}
	if isRevoked && now.Before(expRev.Add(time.Minute)) {
		return Claims{}, ErrRevokedToken
	}
	if expectedOrg != "" && claims.OrgID != "" && claims.OrgID != expectedOrg {
		return Claims{}, ErrTenantMismatch
	}
	if expectedOrg != "" && claims.OrgID == "" {
		return Claims{}, ErrTenantMismatch
	}
	if expectedCID != "" && claims.ClusterID != "" && claims.ClusterID != expectedCID {
		return Claims{}, ErrTenantMismatch
	}
	if requiredScope != "" && !slices.Contains(claims.Scopes, requiredScope) {
		return Claims{}, fmt.Errorf("%w: need %s", ErrMissingScope, requiredScope)
	}
	return claims, nil
}

func (v *Verifier) verifyStaticHash(raw, requiredScope string) (Claims, error) {
	v.mu.RLock()
	staticMap := v.staticHashes
	expectedOrg := v.expectedOrg
	expectedCID := v.expectedCID
	v.mu.RUnlock()

	if len(staticMap) == 0 {
		return Claims{}, ErrInvalidToken
	}
	gotHash := HashToken(raw)
	now := v.nowFn().UTC()
	var matched *StaticTokenPolicy
	for digest, pol := range staticMap {
		if subtle.ConstantTimeCompare([]byte(digest), []byte(gotHash)) == 1 {
			cp := pol
			matched = &cp
		}
	}
	if matched == nil {
		return Claims{}, ErrInvalidToken
	}
	if matched.ExpiresAt != nil && !now.Before(*matched.ExpiresAt) {
		return Claims{}, ErrExpiredToken
	}
	if expectedOrg != "" && matched.OrgID != expectedOrg {
		return Claims{}, ErrTenantMismatch
	}
	if expectedCID != "" && matched.ClusterID != "" && matched.ClusterID != expectedCID {
		return Claims{}, ErrTenantMismatch
	}
	if requiredScope != "" && !slices.Contains(matched.Scopes, requiredScope) {
		return Claims{}, fmt.Errorf("%w: need %s", ErrMissingScope, requiredScope)
	}
	return Claims{
		JTI:       "static-" + gotHash[:12],
		KID:       "static",
		Iss:       Issuer,
		Sub:       matched.Subject,
		OrgID:     matched.OrgID,
		ClusterID: matched.ClusterID,
		Scopes:    matched.Scopes,
	}, nil
}

func (v *Verifier) pruneRevokedLocked(now time.Time) {
	for jti, exp := range v.revoked {
		if !now.Before(exp.Add(time.Minute)) {
			delete(v.revoked, jti)
		}
	}
}

func (v *Verifier) loadRevocations() error {
	if v.revFile == "" {
		return nil
	}
	data, err := os.ReadFile(v.revFile)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("dpauth: reading revocation file: %w", err)
	}
	var loaded map[string]time.Time
	if err := json.Unmarshal(data, &loaded); err != nil {
		return fmt.Errorf("dpauth: parsing revocation file: %w", err)
	}
	now := v.nowFn().UTC()
	for jti, exp := range loaded {
		if now.Before(exp.Add(time.Minute)) {
			v.revoked[jti] = exp.UTC()
		}
	}
	return nil
}

func (v *Verifier) saveRevocationsLocked() error {
	if v.revFile == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(v.revFile), 0o755); err != nil {
		return err
	}
	data, err := json.Marshal(v.revoked)
	if err != nil {
		return err
	}
	tmp := v.revFile + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, v.revFile)
}

func deriveClientSubkey(kid string, master []byte) []byte {
	h := hmac.New(sha256.New, master)
	_, _ = h.Write([]byte("kvstore-dpauth-key-v1:" + kid))
	return h.Sum(nil)
}

func hmacSign(key, msg []byte) []byte {
	h := hmac.New(sha256.New, key)
	_, _ = h.Write(msg)
	return h.Sum(nil)
}

// HashToken returns the SHA-256 hex digest of a credential token.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// RandomID generates a prefixed URL-safe random identifier.
func RandomID(prefix string) (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return prefix + "_" + hex.EncodeToString(b[:]), nil
}

func dedupSorted(in []string) []string {
	out := make([]string, 0, len(in))
	seen := make(map[string]bool, len(in))
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	slices.Sort(out)
	return out
}
