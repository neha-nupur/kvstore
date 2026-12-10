// Package security implements cryptographic primitives for authentication,
// sessions, MFA, API keys, and rate limiting in KVStore Enterprise.
package security

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

var (
	ErrInvalidToken = errors.New("security: invalid or malformed token")
	ErrExpiredToken = errors.New("security: token expired")
)

// Claims represents verified JWT access-token claims.
type Claims struct {
	Sub string `json:"sub"` // UserID
	Sid string `json:"sid"` // SessionID
	Use string `json:"use,omitempty"`
	Iss string `json:"iss"`
	Aud string `json:"aud,omitempty"`
	Iat int64  `json:"iat"`
	Exp int64  `json:"exp"`
}

// JWTManager signs and verifies HS256 access tokens.
type JWTManager struct {
	secret   []byte
	issuer   string
	audience string
	ttl      time.Duration
}

// NewJWTManager constructs a JWTManager. secret must be at least 32 bytes.
func NewJWTManager(secret []byte, issuer, audience string, ttl time.Duration) (*JWTManager, error) {
	if len(secret) < 32 {
		return nil, errors.New("security: JWT signing secret must be at least 32 bytes")
	}
	if issuer == "" {
		issuer = "kvcontrol"
	}
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
	cp := make([]byte, len(secret))
	copy(cp, secret)
	return &JWTManager{secret: cp, issuer: issuer, audience: audience, ttl: ttl}, nil
}

// DeriveSubManager derives an isolated, purpose-specific JWTManager using HMAC-SHA256
// over the parent manager's signing key so sub-tokens (e.g. MFA challenges) never share
// signing material with access tokens.
func (m *JWTManager) DeriveSubManager(purpose, issuer string, ttl time.Duration) (*JWTManager, error) {
	if purpose == "" {
		return nil, errors.New("purpose is required")
	}
	derived := m.mac([]byte("kvcontrol-subkey:" + purpose))
	return NewJWTManager(derived, issuer, "", ttl)
}

// Sign issues a signed HS256 access JWT for userID and sessionID.
func (m *JWTManager) Sign(userID, sessionID string) (string, time.Time, error) {
	return m.SignWithUse(userID, sessionID, "access")
}

// SignWithUse issues a signed HS256 JWT with an explicit token purpose ("use" claim).
func (m *JWTManager) SignWithUse(userID, sessionID, use string) (string, time.Time, error) {
	now := time.Now().UTC()
	exp := now.Add(m.ttl)
	headerJSON, _ := json.Marshal(map[string]string{"alg": "HS256", "typ": "JWT"})
	claims := Claims{
		Sub: userID,
		Sid: sessionID,
		Use: use,
		Iss: m.issuer,
		Aud: m.audience,
		Iat: now.Unix(),
		Exp: exp.Unix(),
	}
	claimsJSON, err := json.Marshal(claims)
	if err != nil {
		return "", time.Time{}, err
	}
	hEnc := base64.RawURLEncoding.EncodeToString(headerJSON)
	cEnc := base64.RawURLEncoding.EncodeToString(claimsJSON)
	signingInput := hEnc + "." + cEnc
	sig := m.mac([]byte(signingInput))
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), exp, nil
}

// Verify validates signature, alg == HS256, issuer, audience (if set), expiration, and access purpose.
func (m *JWTManager) Verify(token string) (Claims, error) {
	return m.VerifyWithUse(token, "access")
}

// VerifyWithUse validates signature, alg == HS256, issuer, audience (if set), expiration, and expected purpose.
func (m *JWTManager) VerifyWithUse(token, expectedUse string) (Claims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return Claims{}, ErrInvalidToken
	}
	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return Claims{}, ErrInvalidToken
	}
	var hdr struct {
		Alg string `json:"alg"`
		Typ string `json:"typ"`
	}
	if err := json.Unmarshal(headerBytes, &hdr); err != nil || hdr.Alg != "HS256" {
		return Claims{}, ErrInvalidToken
	}

	sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return Claims{}, ErrInvalidToken
	}
	expectedSig := m.mac([]byte(parts[0] + "." + parts[1]))
	if !hmac.Equal(sigBytes, expectedSig) {
		return Claims{}, ErrInvalidToken
	}

	claimsBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return Claims{}, ErrInvalidToken
	}
	var claims Claims
	if err := json.Unmarshal(claimsBytes, &claims); err != nil {
		return Claims{}, ErrInvalidToken
	}
	if claims.Sub == "" || claims.Sid == "" || claims.Iss != m.issuer {
		return Claims{}, ErrInvalidToken
	}
	if expectedUse != "" && claims.Use != expectedUse {
		return Claims{}, ErrInvalidToken
	}
	if m.audience != "" && claims.Aud != m.audience {
		return Claims{}, ErrInvalidToken
	}
	if time.Now().UTC().Unix() >= claims.Exp {
		return Claims{}, ErrExpiredToken
	}
	return claims, nil
}

func (m *JWTManager) mac(data []byte) []byte {
	h := hmac.New(sha256.New, m.secret)
	_, _ = h.Write(data)
	return h.Sum(nil)
}

// RandomToken returns a cryptographically random URL-safe token and its SHA-256 hex hash.
func RandomToken(numBytes int) (plain string, hashHex string, err error) {
	b := make([]byte, numBytes)
	if _, err := rand.Read(b); err != nil {
		return "", "", fmt.Errorf("security: random token: %w", err)
	}
	plain = base64.RawURLEncoding.EncodeToString(b)
	return plain, HashToken(plain), nil
}

// HashToken returns the SHA-256 hex digest of a secret token or recovery code.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}
