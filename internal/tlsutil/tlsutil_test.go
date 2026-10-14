package tlsutil

import (
	"crypto/tls"
	"io"
	"net"
	"testing"
	"time"
)

func TestGenerateSelfSignedProducesUsableCert(t *testing.T) {
	cert, err := GenerateSelfSigned(nil)
	if err != nil {
		t.Fatalf("GenerateSelfSigned: %v", err)
	}
	if len(cert.Certificate) == 0 {
		t.Fatal("expected at least one DER certificate")
	}
}

func TestServerAndClientTLSHandshake(t *testing.T) {
	srvCfg, err := ServerTLSConfig(Config{})
	if err != nil {
		t.Fatalf("ServerTLSConfig: %v", err)
	}

	ln, err := tls.Listen("tcp", "127.0.0.1:0", srvCfg)
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	defer ln.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		buf := make([]byte, 5)
		_, _ = io.ReadFull(conn, buf)
		_, _ = conn.Write([]byte("pong"))
	}()

	clientCfg, err := ClientTLSConfig(Config{InsecureSkip: true})
	if err != nil {
		t.Fatalf("ClientTLSConfig: %v", err)
	}

	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", ln.Addr().String(), clientCfg)
	if err != nil {
		t.Fatalf("tls dial failed: %v", err)
	}
	defer conn.Close()

	if _, err := conn.Write([]byte("hello")); err != nil {
		t.Fatalf("write: %v", err)
	}
	reply := make([]byte, 4)
	if _, err := io.ReadFull(conn, reply); err != nil {
		t.Fatalf("read reply: %v", err)
	}
	if string(reply) != "pong" {
		t.Fatalf("reply = %q, want pong", reply)
	}

	<-done
}

func TestClientRejectsUntrustedServerWithoutInsecureSkip(t *testing.T) {
	srvCfg, err := ServerTLSConfig(Config{})
	if err != nil {
		t.Fatalf("ServerTLSConfig: %v", err)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", srvCfg)
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	defer ln.Close()
	go func() {
		conn, err := ln.Accept()
		if err == nil {
			conn.Close()
		}
	}()

	clientCfg, err := ClientTLSConfig(Config{}) // no InsecureSkip, no CA pool
	if err != nil {
		t.Fatalf("ClientTLSConfig: %v", err)
	}
	_, err = tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", ln.Addr().String(), clientCfg)
	if err == nil {
		t.Fatal("expected handshake to fail against an untrusted self-signed cert with no configured trust")
	}
}
