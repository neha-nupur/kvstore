package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"kvstore/internal/raft"
)

func TestBuildInitialClusterConfigJoinMode(t *testing.T) {
	cfg, peerAddrs, err := buildInitialClusterConfig(4, "127.0.0.1:9004", "", true)
	if err != nil {
		t.Fatalf("join mode failed: %v", err)
	}
	if len(cfg.Voters) != 0 {
		t.Fatalf("expected empty voters in join mode, got %v", cfg.Voters)
	}
	if len(cfg.Learners) != 0 {
		t.Fatalf("expected empty learners in join mode, got %v", cfg.Learners)
	}
	if cfg.Joint {
		t.Fatal("expected Joint=false in join mode")
	}
	if len(peerAddrs) != 1 || peerAddrs[0] != "127.0.0.1:9004" {
		t.Fatalf("unexpected peerAddrs: %v", peerAddrs)
	}
}

func TestBuildInitialClusterConfigJoinRejectsPeers(t *testing.T) {
	if _, _, err := buildInitialClusterConfig(4, "127.0.0.1:9004", "1=127.0.0.1:9001", true); err == nil {
		t.Fatal("expected error when -join is combined with -peers")
	}
}

func TestBuildInitialClusterConfigNormalMode(t *testing.T) {
	cfg, peerAddrs, err := buildInitialClusterConfig(2, "127.0.0.1:9002", "1=127.0.0.1:9001,2=127.0.0.1:9002", false)
	if err != nil {
		t.Fatalf("normal mode failed: %v", err)
	}
	if !cfg.IsVoter(raft.NodeID(1)) || !cfg.IsVoter(raft.NodeID(2)) {
		t.Fatalf("expected voters 1 and 2, got %v", cfg.Voters)
	}
	if len(peerAddrs) != 2 {
		t.Fatalf("expected 2 peerAddrs, got %v", peerAddrs)
	}
}

func writeTestCertPair(t *testing.T, dir string) (string, string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 64))
	if err != nil {
		t.Fatalf("serial: %v", err)
	}
	tmpl := x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "kvnode-http-test"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IsCA:                  true,
		BasicConstraintsValid: true,
		DNSNames:              []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("MarshalECPrivateKey: %v", err)
	}
	certPath := filepath.Join(dir, "http.crt")
	keyPath := filepath.Join(dir, "http.key")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	return certPath, keyPath
}

func TestBuildHTTPTLSConfigDisabledAllowsPlaintextAndRejectsOrphanFlags(t *testing.T) {
	srvCfg, cliCfg, err := buildHTTPTLSConfig(false, "", "", "", "127.0.0.1:8081", false, false)
	if err != nil {
		t.Fatalf("disabled HTTP TLS failed: %v", err)
	}
	if srvCfg != nil || cliCfg != nil {
		t.Fatal("expected nil TLS configs when -http-tls is disabled")
	}

	for _, tc := range []struct {
		name, cert, key, ca string
		allowDev            bool
	}{
		{"cert only", "c.pem", "", "", false},
		{"key only", "", "k.pem", "", false},
		{"ca only", "", "", "ca.pem", false},
		{"allow-insecure-dev without http-tls", "", "", "", true},
	} {
		if _, _, err := buildHTTPTLSConfig(false, tc.cert, tc.key, tc.ca, "127.0.0.1:8081", tc.allowDev, false); err == nil {
			t.Fatalf("%s: expected error when HTTP TLS flags are set without -http-tls", tc.name)
		}
	}
}

func TestBuildHTTPTLSConfigValidationAndCertLoading(t *testing.T) {
	// Self-signed dev mode on loopback without explicit override does NOT silently enable InsecureSkipVerify.
	srvCfg, cliCfg, err := buildHTTPTLSConfig(true, "", "", "", "127.0.0.1:8081", false, false)
	if err != nil {
		t.Fatalf("loopback self-signed HTTP TLS failed: %v", err)
	}
	if srvCfg == nil || len(srvCfg.Certificates) == 0 || cliCfg == nil || cliCfg.InsecureSkipVerify {
		t.Fatalf("expected InsecureSkipVerify=false without explicit dev override, got srv=%+v cli=%+v", srvCfg, cliCfg)
	}

	// Self-signed dev mode on non-loopback or production without explicit override is rejected.
	if _, _, err := buildHTTPTLSConfig(true, "", "", "", "0.0.0.0:8081", false, false); err == nil {
		t.Fatal("expected error for self-signed HTTP TLS on non-loopback address without override")
	}
	if _, _, err := buildHTTPTLSConfig(true, "", "", "", "127.0.0.1:8081", false, true); err == nil {
		t.Fatal("expected error for self-signed HTTP TLS in production mode without override")
	}

	// Explicit dev override enables InsecureSkipVerify for local dev self-signed testing.
	srvCfg, cliCfg, err = buildHTTPTLSConfig(true, "", "", "", "0.0.0.0:8081", true, false)
	if err != nil || srvCfg == nil || cliCfg == nil || !cliCfg.InsecureSkipVerify {
		t.Fatalf("expected explicit dev override to succeed with InsecureSkipVerify=true, err=%v", err)
	}

	// Half-specified cert/key must fail.
	if _, _, err := buildHTTPTLSConfig(true, "only-cert.pem", "", "", "0.0.0.0:8081", false, true); err == nil {
		t.Fatal("expected error when -http-tls-cert is set without -http-tls-key")
	}
	if _, _, err := buildHTTPTLSConfig(true, "", "only-key.pem", "", "0.0.0.0:8081", false, true); err == nil {
		t.Fatal("expected error when -http-tls-key is set without -http-tls-cert")
	}

	// Missing cert/key files must fail clearly.
	if _, _, err := buildHTTPTLSConfig(true, "missing.crt", "missing.key", "", "0.0.0.0:8081", false, true); err == nil {
		t.Fatal("expected error for missing cert/key files")
	}

	// Valid cert/key + client CA loads both server and mTLS client verification config (never InsecureSkipVerify).
	dir := t.TempDir()
	certPath, keyPath := writeTestCertPair(t, dir)
	srvCfg, cliCfg, err = buildHTTPTLSConfig(true, certPath, keyPath, certPath, "0.0.0.0:8081", false, true)
	if err != nil {
		t.Fatalf("valid cert/key/ca failed: %v", err)
	}
	if srvCfg == nil || srvCfg.ClientCAs == nil || cliCfg == nil || cliCfg.InsecureSkipVerify {
		t.Fatalf("expected verified TLS + mTLS configs, got srv=%+v cli=%+v", srvCfg, cliCfg)
	}
}
