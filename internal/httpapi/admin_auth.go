package httpapi

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	headerAdminTimestamp = "X-KV-Timestamp"
	headerAdminNonce     = "X-KV-Nonce"
	headerAdminSignature = "X-KV-Signature"

	adminMaxSkew       = 60 * time.Second
	adminNonceTTL      = 2 * adminMaxSkew
	maxAdminBodyBytes  = 64 << 10 // 64 KiB
	maxAdminNonceBytes = 128
)

// adminNonceCache tracks recently seen request nonces to prevent replay attacks
// within the signature validity window.
type adminNonceCache struct {
	mu   sync.Mutex
	seen map[string]time.Time
}

func newAdminNonceCache() *adminNonceCache {
	return &adminNonceCache{
		seen: make(map[string]time.Time),
	}
}

// checkAndRecord returns false if nonce was already seen and has not expired.
func (c *adminNonceCache) checkAndRecord(nonce string, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	for k, exp := range c.seen {
		if !now.Before(exp) {
			delete(c.seen, k)
		}
	}
	if _, exists := c.seen[nonce]; exists {
		return false
	}
	c.seen[nonce] = now.Add(adminNonceTTL)
	return true
}

// SignAdminRequest signs an HTTP request using HMAC-SHA256 over method, path,
// timestamp, nonce, and SHA-256 body digest, setting X-KV-Timestamp,
// X-KV-Nonce, and X-KV-Signature headers.
func SignAdminRequest(req *http.Request, secret string, body []byte, now time.Time, nonce string) error {
	if req == nil {
		return errors.New("nil request")
	}
	if secret == "" {
		return errors.New("admin secret is empty")
	}
	if nonce == "" || len(nonce) > maxAdminNonceBytes {
		return errors.New("invalid nonce")
	}
	ts := strconv.FormatInt(now.UTC().Unix(), 10)
	sig := computeAdminSignature(secret, req.Method, req.URL.Path, ts, nonce, body)
	req.Header.Set(headerAdminTimestamp, ts)
	req.Header.Set(headerAdminNonce, nonce)
	req.Header.Set(headerAdminSignature, sig)
	return nil
}

func computeAdminSignature(secret, method, path, timestamp, nonce string, body []byte) string {
	bodySum := sha256.Sum256(body)
	canonical := strings.ToUpper(method) + "\n" +
		path + "\n" +
		timestamp + "\n" +
		nonce + "\n" +
		hex.EncodeToString(bodySum[:])

	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(canonical))
	return hex.EncodeToString(mac.Sum(nil))
}

func parseAdminTimestamp(raw string) (time.Time, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}, errors.New("missing timestamp")
	}
	if unixSec, err := strconv.ParseInt(raw, 10, 64); err == nil {
		return time.Unix(unixSec, 0).UTC(), nil
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t.UTC(), nil
	}
	return time.Time{}, errors.New("invalid timestamp format")
}

func isLoopbackRemoteAddr(remoteAddr string) bool {
	if remoteAddr == "" {
		return false
	}
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	ip := net.ParseIP(strings.TrimSpace(host))
	return ip != nil && ip.IsLoopback()
}

// requireAdminAuth enforces transport security, configured admin secret,
// timestamp freshness, nonce uniqueness, and constant-time HMAC-SHA256
// verification on mutating cluster administration endpoints.
func (s *Server) requireAdminAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.AdminSecret == "" {
			writeJSONError(w, http.StatusServiceUnavailable, "cluster admin authentication is not configured")
			return
		}
		if r.TLS == nil && !s.cfg.AdminAllowInsecureHTTP && !isLoopbackRemoteAddr(r.RemoteAddr) {
			writeJSONError(w, http.StatusForbidden, "TLS is required for non-loopback cluster admin requests")
			return
		}
		if q := r.URL.Query(); q.Get("signature") != "" || q.Get("token") != "" || q.Get("secret") != "" {
			writeJSONError(w, http.StatusUnauthorized, "credentials must not be supplied via query parameters")
			return
		}

		tsRaw := r.Header.Get(headerAdminTimestamp)
		nonce := strings.TrimSpace(r.Header.Get(headerAdminNonce))
		sigHex := strings.TrimSpace(r.Header.Get(headerAdminSignature))
		if tsRaw == "" || nonce == "" || sigHex == "" {
			writeJSONError(w, http.StatusUnauthorized, "missing admin authentication headers")
			return
		}
		if len(nonce) > maxAdminNonceBytes {
			writeJSONError(w, http.StatusUnauthorized, "invalid admin nonce")
			return
		}

		ts, err := parseAdminTimestamp(tsRaw)
		if err != nil {
			writeJSONError(w, http.StatusUnauthorized, "invalid admin timestamp")
			return
		}
		now := time.Now().UTC()
		skew := now.Sub(ts)
		if skew < 0 {
			skew = -skew
		}
		if skew > adminMaxSkew {
			writeJSONError(w, http.StatusUnauthorized, "expired admin request timestamp")
			return
		}

		gotSig, err := hex.DecodeString(sigHex)
		if err != nil || len(gotSig) != sha256.Size {
			writeJSONError(w, http.StatusUnauthorized, "invalid admin signature")
			return
		}

		var bodyBytes []byte
		if r.Body != nil {
			limited := io.LimitReader(r.Body, maxAdminBodyBytes+1)
			bodyBytes, err = io.ReadAll(limited)
			if err != nil {
				writeJSONError(w, http.StatusBadRequest, "failed to read request body")
				return
			}
			if len(bodyBytes) > maxAdminBodyBytes {
				writeJSONError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("request body exceeds %d bytes", maxAdminBodyBytes))
				return
			}
		}
		r.Body = io.NopCloser(bytes.NewReader(bodyBytes))

		expectedHex := computeAdminSignature(s.cfg.AdminSecret, r.Method, r.URL.Path, tsRaw, nonce, bodyBytes)
		expectedSig, _ := hex.DecodeString(expectedHex)
		if !hmac.Equal(gotSig, expectedSig) {
			writeJSONError(w, http.StatusUnauthorized, "invalid admin signature")
			return
		}

		if !s.nonces.checkAndRecord(nonce, now) {
			writeJSONError(w, http.StatusUnauthorized, "replayed admin request nonce")
			return
		}

		next(w, r)
	}
}
