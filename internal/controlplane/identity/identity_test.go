package identity

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"math/big"
	"testing"
	"time"
)

func TestJWKSAndSAMLXMLSignatureVerification(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey: %v", err)
	}
	key := jwkKey{
		Kty: "RSA",
		Kid: "k1",
		N:   base64.RawURLEncoding.EncodeToString(priv.PublicKey.N.Bytes()),
		E:   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(priv.PublicKey.E)).Bytes()),
	}
	hdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","kid":"k1"}`))
	pay := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"u1","email":"u1@example.com"}`))
	input := []byte(hdr + "." + pay)
	sum := sha256.Sum256(input)
	sig, err := rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, sum[:])
	if err != nil {
		t.Fatalf("SignPKCS1v15: %v", err)
	}
	if !verifyJWTSig("RS256", key, input, sig) {
		t.Fatal("expected valid RS256 JWK signature verification")
	}
	if verifyJWTSig("RS256", key, []byte(hdr+".tampered"), sig) {
		t.Fatal("expected tampered JWT payload verification failure")
	}

	// Self-signed X.509 cert + SAML XML signature verification.
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "idp.example.com"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	certPEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	pinned, err := parsePinnedSAMLCerts(certPEM, "")
	if err != nil || len(pinned) != 1 {
		t.Fatalf("parsePinnedSAMLCerts: %v", err)
	}
	inner := `<Subject><NameID>alice@example.com</NameID></Subject>`
	signedXML := SignSAMLXMLForTest(inner, "a1", priv, cert)
	if err := verifySAMLXMLSignature([]byte(signedXML), &samlSignatureXML{
		SignatureValue: extractTagValue(signedXML, "SignatureValue"),
	}, "Assertion", "a1", pinned); err != nil {
		t.Fatalf("verifySAMLXMLSignature failed: %v", err)
	}
}

func extractTagValue(xmlStr, tag string) string {
	open := "<" + tag + ">"
	closeTag := "</" + tag + ">"
	i := indexOf(xmlStr, open)
	j := indexOf(xmlStr, closeTag)
	if i < 0 || j <= i {
		return ""
	}
	return xmlStr[i+len(open) : j]
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
