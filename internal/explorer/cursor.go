package explorer

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"kvstore/internal/hlc"
)

var (
	ErrInvalidCursor         = errors.New("explorer: invalid pagination cursor")
	ErrExpiredCursor         = errors.New("explorer: pagination cursor expired")
	ErrCursorQueryMismatch   = errors.New("explorer: pagination cursor does not match query filters or consistency mode")
	ErrCursorTopologyChanged = errors.New("explorer: cluster topology changed since cursor was issued")
)

// PageCursor captures validated pagination state across bounded requests.
type PageCursor struct {
	Version         int             `json:"v"`
	AfterKey        string          `json:"after_key"`
	Prefix          string          `json:"prefix,omitempty"`
	StartKey        string          `json:"start_key,omitempty"`
	EndKey          string          `json:"end_key,omitempty"`
	IncludeStart    bool            `json:"include_start"`
	IncludeEnd      bool            `json:"include_end"`
	Consistency     ConsistencyMode `json:"consistency"`
	TopologyVersion uint64          `json:"topology_version,omitempty"`
	AsOf            hlc.Timestamp   `json:"as_of,omitempty"`
	IssuedAtUnix    int64           `json:"issued_at"`
	ExpiresAtUnix   int64           `json:"expires_at"`
}

// QueryFilter identifies the filter + consistency tuple that a cursor is bound to.
type QueryFilter struct {
	Prefix          string
	StartKey        string
	EndKey          string
	IncludeStart    bool
	IncludeEnd      bool
	Consistency     ConsistencyMode
	TopologyVersion uint64
}

type signedCursorEnvelope struct {
	Payload string `json:"p"`
	MAC     string `json:"m,omitempty"`
}

// EncodeCursor serializes c and optionally signs it with secret (recommended in production).
func EncodeCursor(c PageCursor, secret string, now time.Time, ttl time.Duration) (string, error) {
	if c.Version == 0 {
		c.Version = 1
	}
	if ttl <= 0 {
		ttl = DefaultCursorTTL
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	c.IssuedAtUnix = now.Unix()
	c.ExpiresAtUnix = now.Add(ttl).Unix()
	raw, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	payloadB64 := base64.RawURLEncoding.EncodeToString(raw)
	env := signedCursorEnvelope{Payload: payloadB64}
	if strings.TrimSpace(secret) != "" {
		env.MAC = signCursorPayload(payloadB64, secret)
	}
	out, err := json.Marshal(env)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(out), nil
}

// DecodeCursor validates integrity, expiration, filter binding, consistency preservation,
// and optional topology version match.
func DecodeCursor(token, secret string, expected QueryFilter, now time.Time) (PageCursor, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return PageCursor{}, nil
	}
	rawEnv, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return PageCursor{}, ErrInvalidCursor
	}
	var env signedCursorEnvelope
	if err := json.Unmarshal(rawEnv, &env); err != nil || env.Payload == "" {
		return PageCursor{}, ErrInvalidCursor
	}
	if strings.TrimSpace(secret) != "" {
		want := signCursorPayload(env.Payload, secret)
		if !hmac.Equal([]byte(env.MAC), []byte(want)) {
			return PageCursor{}, ErrInvalidCursor
		}
	}
	rawPayload, err := base64.RawURLEncoding.DecodeString(env.Payload)
	if err != nil {
		return PageCursor{}, ErrInvalidCursor
	}
	var cur PageCursor
	if err := json.Unmarshal(rawPayload, &cur); err != nil || cur.Version != 1 {
		return PageCursor{}, ErrInvalidCursor
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if cur.ExpiresAtUnix <= 0 || now.Unix() > cur.ExpiresAtUnix {
		return PageCursor{}, ErrExpiredCursor
	}
	if cur.Prefix != expected.Prefix ||
		cur.StartKey != expected.StartKey ||
		cur.EndKey != expected.EndKey ||
		cur.IncludeStart != expected.IncludeStart ||
		cur.IncludeEnd != expected.IncludeEnd ||
		cur.Consistency != expected.Consistency {
		return PageCursor{}, ErrCursorQueryMismatch
	}
	if expected.TopologyVersion > 0 && cur.TopologyVersion > 0 && cur.TopologyVersion != expected.TopologyVersion {
		return PageCursor{}, fmt.Errorf("%w: cursor version %d != active %d", ErrCursorTopologyChanged, cur.TopologyVersion, expected.TopologyVersion)
	}
	return cur, nil
}

func signCursorPayload(payloadB64, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte("kvstore-explorer-cursor-v1:"))
	_, _ = mac.Write([]byte(payloadB64))
	return hex.EncodeToString(mac.Sum(nil))
}
