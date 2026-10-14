// Package tlsutil provides everything needed to run the cluster's TCP
// (raft + client) and HTTP transports over TLS: loading a cert/key pair
// from disk, generating a self-signed one for development, and building
// tls.Config values for both server and client sides, including optional
// mutual TLS (mTLS) where peers authenticate each other with a shared CA.
//
// Nothing here is invasive: every caller in transport/httpapi treats a nil
// *tls.Config as "run in plaintext, exactly as before" — TLS is strictly
// additive and opt-in, so the extensive fault-injection test suite that
// talks to raw TCP loopback connections keeps working unmodified.
package tlsutil

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"time"
)

// Config describes how to obtain the TLS material for one node. Either
// CertFile/KeyFile point at existing PEM files on disk, or (with both
// empty) a fresh self-signed certificate is generated in memory — useful
// for development clusters and tests where standing up a real CA is
// unnecessary overhead. ClientCAFile, if set, enables mutual TLS: only
// clients presenting a certificate signed by that CA are accepted.
type Config struct {
	CertFile     string
	KeyFile      string
	ClientCAFile string   // enables mTLS on the server side when set
	ServerName   string   // used by clients to verify the server's cert
	InsecureSkip bool     // client-side only: skip verification (dev/testing)
	SelfSignedIP []net.IP // IPs to embed in a generated self-signed cert
}

// ServerTLSConfig builds a *tls.Config suitable for net.Listen-style
// servers (raft/client TCP transport and the HTTP API), loading real
// material from disk if configured or minting a self-signed certificate
// otherwise.
func ServerTLSConfig(cfg Config) (*tls.Config, error) {
	cert, err := loadOrGenerate(cfg)
	if err != nil {
		return nil, err
	}
	tlsCfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}
	if cfg.ClientCAFile != "" {
		pool, err := loadCAPool(cfg.ClientCAFile)
		if err != nil {
			return nil, fmt.Errorf("tlsutil: loading client CA pool: %w", err)
		}
		tlsCfg.ClientCAs = pool
		tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return tlsCfg, nil
}

// ClientTLSConfig builds a *tls.Config for dialing a TLS-enabled peer.
func ClientTLSConfig(cfg Config) (*tls.Config, error) {
	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		ServerName:         cfg.ServerName,
		InsecureSkipVerify: cfg.InsecureSkip,
	}
	// For mutual TLS the client also needs a certificate to present.
	if cfg.CertFile != "" && cfg.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("tlsutil: loading client keypair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	if cfg.ClientCAFile != "" {
		pool, err := loadCAPool(cfg.ClientCAFile)
		if err != nil {
			return nil, fmt.Errorf("tlsutil: loading server CA pool: %w", err)
		}
		tlsCfg.RootCAs = pool
	}
	return tlsCfg, nil
}

func loadOrGenerate(cfg Config) (tls.Certificate, error) {
	if cfg.CertFile != "" && cfg.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return tls.Certificate{}, fmt.Errorf("tlsutil: loading keypair: %w", err)
		}
		return cert, nil
	}
	return GenerateSelfSigned(cfg.SelfSignedIP)
}

func loadCAPool(path string) (*x509.CertPool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		return nil, fmt.Errorf("tlsutil: no certificates found in %s", path)
	}
	return pool, nil
}

// GenerateSelfSigned mints a fresh ECDSA (P-256) self-signed certificate
// valid for one year, with the given IPs (loopback is always included) as
// Subject Alternative Names. It never touches disk — everything stays in
// memory for the lifetime of the process, which is appropriate for a
// development cluster running on one machine.
func GenerateSelfSigned(ips []net.IP) (tls.Certificate, error) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("tlsutil: generating key: %w", err)
	}

	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("tlsutil: generating serial: %w", err)
	}

	sanIPs := append([]net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback}, ips...)

	template := x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{Organization: []string{"kvstore self-signed"}, CommonName: "kvstore-node"},
		NotBefore:             time.Now().Add(-5 * time.Minute),
		NotAfter:              time.Now().Add(365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IsCA:                  true, // self-signed leaf doubles as its own trust anchor
		BasicConstraintsValid: true,
		IPAddresses:           sanIPs,
		DNSNames:              []string{"localhost"},
	}

	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &priv.PublicKey, priv)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("tlsutil: creating certificate: %w", err)
	}

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyBytes, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("tlsutil: marshaling key: %w", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyBytes})

	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("tlsutil: assembling keypair: %w", err)
	}
	return cert, nil
}
