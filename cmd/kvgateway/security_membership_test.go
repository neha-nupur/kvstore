package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"kvstore/internal/dpauth"
	"kvstore/internal/shard"
	"kvstore/internal/tlsutil"
)

func writeGatewayTestCerts(t *testing.T, dir string) (string, string, string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 64))
	tmpl := x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "kvgateway-test"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IsCA:                  true,
		BasicConstraintsValid: true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	keyDER, _ := x509.MarshalECPrivateKey(priv)
	certPath := filepath.Join(dir, "gw.crt")
	keyPath := filepath.Join(dir, "gw.key")
	_ = os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600)
	_ = os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600)
	return certPath, keyPath, certPath
}

func TestGatewayPreflightAndNativeHTTPS(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile, caFile := writeGatewayTestCerts(t, dir)

	base := gatewaySecurityConfig{
		Env:              "production",
		ListenAddr:       "0.0.0.0:8090",
		HTTPSEnabled:     false,
		ClientAuthSecret: "gateway-client-auth-32-bytes-key!",
		AdminSecret:      "gateway-admin-hmac-32-bytes-key!!",
		ShardsRaw:        "shard-a=127.0.0.1:9001",
	}
	// Production plaintext HTTP must fail closed.
	if _, _, err := validateGatewayPreflight(base); err == nil {
		t.Fatal("expected production plaintext HTTP gateway config to fail preflight")
	}

	// Production HTTPS with reused admin/client secret must fail.
	reused := base
	reused.HTTPSEnabled = true
	reused.HTTPCertFile = certFile
	reused.HTTPKeyFile = keyFile
	reused.ClientAuthSecret = reused.AdminSecret
	if _, _, err := validateGatewayPreflight(reused); err == nil {
		t.Fatal("expected reused admin/client secret to fail preflight")
	}

	// Valid production HTTPS config succeeds and serves real TLS 1.2+.
	valid := reused
	valid.ClientAuthSecret = "gateway-client-auth-32-bytes-key!"
	httpTLS, _, err := validateGatewayPreflight(valid)
	if err != nil {
		t.Fatalf("valid production preflight failed: %v", err)
	}

	m, _ := shard.ParseMap(valid.ShardsRaw)
	g := newGatewayBackend(m)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &http.Server{Handler: g.handler(), TLSConfig: httpTLS}
	go func() { _ = srv.Serve(tls.NewListener(ln, httpTLS)) }()
	defer srv.Close()

	cliTLS, err := tlsutil.ClientTLSConfig(tlsutil.Config{ClientCAFile: caFile})
	if err != nil {
		t.Fatalf("ClientTLSConfig: %v", err)
	}
	hc := &http.Client{Transport: &http.Transport{TLSClientConfig: cliTLS}}
	resp, err := hc.Get("https://" + ln.Addr().String() + "/api/v1/health")
	if err != nil {
		t.Fatalf("HTTPS GET /api/v1/health failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTPS GET /api/v1/health got %d, want 200", resp.StatusCode)
	}
}

func TestGatewayMembershipVisibilityAndAuth(t *testing.T) {
	addrA, shutdownA := bootShard(t, 1)
	defer shutdownA()
	addrB, shutdownB := bootShard(t, 2)

	m := shard.NewMap(map[shard.ID][]string{
		"shard-a": {addrA},
		"shard-b": {addrB},
	})
	g := newGatewayBackend(m)
	waitReady(t, g, "gw-vis-warmup-a")

	const clientSec = "gateway-client-auth-32-bytes-key!"
	const adminSec = "gateway-admin-hmac-32-bytes-key!!"
	ver, err := dpauth.NewSingleKeyVerifier(clientSec, filepath.Join(t.TempDir(), "gw_rev.json"))
	if err != nil {
		t.Fatalf("NewSingleKeyVerifier: %v", err)
	}
	auth, err := dpauth.NewAuthority(clientSec)
	if err != nil {
		t.Fatalf("NewAuthority: %v", err)
	}
	g.WithAuth(ver, true, true, adminSec)

	// Unauthenticated status/KV rejected.
	rrUnauth := httptest.NewRecorder()
	g.handler().ServeHTTP(rrUnauth, httptest.NewRequest(http.MethodGet, "/api/v1/status", nil))
	if rrUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated gateway /status got %d, want 401", rrUnauth.Code)
	}

	// Token with status:read retrieves authoritative live shard members.
	stTok, _, _, _ := auth.Issue(dpauth.IssueInput{
		Subject: "monitor",
		Scopes:  []string{dpauth.ScopeStatusRead},
		TTL:     5 * time.Minute,
	})
	rrStatus := httptest.NewRecorder()
	reqSt := httptest.NewRequest(http.MethodGet, "/api/v1/status", nil)
	reqSt.Header.Set("Authorization", "Bearer "+stTok)
	g.handler().ServeHTTP(rrStatus, reqSt)
	if rrStatus.Code != http.StatusOK {
		t.Fatalf("authenticated /status got %d: %s", rrStatus.Code, rrStatus.Body.String())
	}

	var statusBody struct {
		Shards []struct {
			ID        string   `json:"id"`
			Members   []string `json:"members"`
			Available bool     `json:"available"`
			LeaderID  uint64   `json:"leader_id"`
			Details   []struct {
				NodeID   uint64 `json:"node_id"`
				Role     string `json:"role"`
				IsLeader bool   `json:"is_leader"`
			} `json:"details"`
		} `json:"shards"`
	}
	if err := json.Unmarshal(rrStatus.Body.Bytes(), &statusBody); err != nil {
		t.Fatalf("unmarshal /status: %v", err)
	}
	if len(statusBody.Shards) != 2 {
		t.Fatalf("expected 2 shards, got %d", len(statusBody.Shards))
	}
	for _, sh := range statusBody.Shards {
		if !sh.Available || len(sh.Members) != 1 || sh.LeaderID == 0 || len(sh.Details) != 1 || !sh.Details[0].IsLeader {
			t.Fatalf("expected live observed membership for %s, got %+v", sh.ID, sh)
		}
	}

	// Stop shard-b and force cache expiry -> status reports unavailable and does not fabricate members!
	shutdownB()
	g.statusMu.Lock()
	obs := g.statusCache["shard-b"]
	obs.ObservedAt = time.Now().UTC().Add(-time.Minute)
	g.statusCache["shard-b"] = obs
	g.statusMu.Unlock()

	rrDown := httptest.NewRecorder()
	reqDown := httptest.NewRequest(http.MethodGet, "/api/v1/status", nil)
	reqDown.Header.Set("Authorization", "Bearer "+stTok)
	g.handler().ServeHTTP(rrDown, reqDown)
	var downBody struct {
		Shards []struct {
			ID        string   `json:"id"`
			Members   []string `json:"members"`
			Available bool     `json:"available"`
			Error     string   `json:"error"`
		} `json:"shards"`
	}
	_ = json.Unmarshal(rrDown.Body.Bytes(), &downBody)
	for _, sh := range downBody.Shards {
		if sh.ID == "shard-b" {
			if sh.Available || len(sh.Members) != 0 || strings.TrimSpace(sh.Error) == "" {
				t.Fatalf("expected unavailable shard-b with empty members and explicit error, got %+v", sh)
			}
		}
	}

	// Test revocation push via Admin HMAC on gateway.
	kvTok, kvClaims, _, _ := auth.Issue(dpauth.IssueInput{
		Subject: "kv-client",
		Scopes:  []string{dpauth.ScopeKVRead, dpauth.ScopeKVWrite},
		TTL:     5 * time.Minute,
	})
	revPayload, _ := json.Marshal(map[string]string{
		"jti":        kvClaims.JTI,
		"expires_at": time.Unix(kvClaims.Exp, 0).UTC().Format(time.RFC3339),
	})
	revReq := httptest.NewRequest(http.MethodPost, "/api/v1/cluster/revocations", bytes.NewReader(revPayload))
	ts := strconv.FormatInt(time.Now().UTC().Unix(), 10)
	nonce := "gw-rev-nonce-1"
	sum := sha256.Sum256(revPayload)
	canonical := "POST\n/api/v1/cluster/revocations\n" + ts + "\n" + nonce + "\n" + hex.EncodeToString(sum[:])
	mac := hmac.New(sha256.New, []byte(adminSec))
	_, _ = mac.Write([]byte(canonical))
	revReq.Header.Set("X-KV-Timestamp", ts)
	revReq.Header.Set("X-KV-Nonce", nonce)
	revReq.Header.Set("X-KV-Signature", hex.EncodeToString(mac.Sum(nil)))
	rrRev := httptest.NewRecorder()
	g.handler().ServeHTTP(rrRev, revReq)
	if rrRev.Code != http.StatusOK {
		t.Fatalf("gateway revocation got %d: %s", rrRev.Code, rrRev.Body.String())
	}

	rrRevokedKV := httptest.NewRecorder()
	reqKV := httptest.NewRequest(http.MethodGet, "/api/v1/kv/somekey", nil)
	reqKV.Header.Set("Authorization", "Bearer "+kvTok)
	g.handler().ServeHTTP(rrRevokedKV, reqKV)
	if rrRevokedKV.Code != http.StatusUnauthorized {
		t.Fatalf("revoked kvTok got %d, want 401", rrRevokedKV.Code)
	}
}
