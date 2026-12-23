package storagecrypto

import (
	"bytes"
	"testing"
)

func TestEnvelopeEncryptionAndLegacyCompatibility(t *testing.T) {
	kr, err := NewKeyring("k1", map[string][]byte{"k1": []byte("01234567890123456789012345678901")})
	if err != nil {
		t.Fatalf("NewKeyring: %v", err)
	}

	legacy := []byte("legacy-unencrypted-wal-record")
	plain, _, enc, err := kr.Decrypt(legacy, []byte("wal"))
	if err != nil || enc || !bytes.Equal(plain, legacy) {
		t.Fatalf("legacy decrypt failed: err=%v enc=%v", err, enc)
	}

	sealed, err := kr.Encrypt([]byte("secret-raft-entry"), []byte("wal"))
	if err != nil || !IsEncrypted(sealed) {
		t.Fatalf("Encrypt failed: err=%v", err)
	}

	if err := kr.Rotate("k2", []byte("abcdefghijklmnopqrstuvwxyz123456")); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	sealed2, err := kr.Encrypt([]byte("post-rotation-entry"), []byte("wal"))
	if err != nil {
		t.Fatalf("Encrypt after rotate: %v", err)
	}

	// Old key ID "k1" must still decrypt after rotation to "k2".
	dec1, kid1, enc1, err := kr.Decrypt(sealed, []byte("wal"))
	if err != nil || !enc1 || kid1 != "k1" || string(dec1) != "secret-raft-entry" {
		t.Fatalf("post-rotate old entry decrypt failed: %v %q %q", err, kid1, dec1)
	}
	dec2, kid2, _, err := kr.Decrypt(sealed2, []byte("wal"))
	if err != nil || kid2 != "k2" || string(dec2) != "post-rotation-entry" {
		t.Fatalf("new entry decrypt failed: %v %q %q", err, kid2, dec2)
	}
}
