package security

import (
	"strings"
	"testing"
	"time"
)

func TestPasswordHashAndVerify(t *testing.T) {
	if err := ValidatePassword("short"); err == nil {
		t.Fatal("expected weak password rejection")
	}
	if err := ValidatePassword("StrongPass123"); err != nil {
		t.Fatalf("unexpected error for strong password: %v", err)
	}
	h, err := HashPassword("StrongPass123")
	if err != nil {
		t.Fatalf("HashPassword: %v", err)
	}
	if strings.Contains(h, "StrongPass123") {
		t.Fatal("hash must not contain plaintext")
	}
	if !VerifyPassword("StrongPass123", h) {
		t.Fatal("expected valid password to verify")
	}
	if VerifyPassword("WrongPass123", h) {
		t.Fatal("expected wrong password to fail")
	}
}

func TestJWTSignAndVerify(t *testing.T) {
	mgr, err := NewJWTManager([]byte(strings.Repeat("k", 32)), "kvcontrol", "", 15*time.Minute)
	if err != nil {
		t.Fatalf("NewJWTManager: %v", err)
	}
	tok, _, err := mgr.Sign("usr_1", "ses_1")
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	claims, err := mgr.Verify(tok)
	if err != nil || claims.Sub != "usr_1" || claims.Sid != "ses_1" {
		t.Fatalf("Verify failed: claims=%+v err=%v", claims, err)
	}
	if _, err := mgr.Verify(tok + "tampered"); err == nil {
		t.Fatal("expected tampered token rejection")
	}
}

func TestSecretBoxAndTOTPAndRecoveryCodes(t *testing.T) {
	box, err := NewSecretBox([]byte(strings.Repeat("m", 32)))
	if err != nil {
		t.Fatalf("NewSecretBox: %v", err)
	}
	sec, err := GenerateTOTPSecret()
	if err != nil {
		t.Fatalf("GenerateTOTPSecret: %v", err)
	}
	enc, err := box.Encrypt(sec)
	if err != nil || enc == sec {
		t.Fatalf("Encrypt failed: err=%v", err)
	}
	dec, err := box.Decrypt(enc)
	if err != nil || dec != sec {
		t.Fatalf("Decrypt mismatch")
	}
	now := time.Now().UTC()
	code, err := ComputeTOTPAt(sec, now)
	if err != nil {
		t.Fatalf("ComputeTOTPAt: %v", err)
	}
	if !VerifyTOTP(sec, code, now) {
		t.Fatal("expected TOTP code to verify")
	}
	if VerifyTOTP(sec, "000000", now) && code != "000000" {
		t.Fatal("expected invalid TOTP code to fail")
	}

	plain, hashes, err := GenerateRecoveryCodes(8)
	if err != nil || len(plain) != 8 || len(hashes) != 8 {
		t.Fatalf("GenerateRecoveryCodes: err=%v", err)
	}
	if NormalizeRecoveryCode(plain[0]) != hashes[0] {
		t.Fatal("recovery code hash mismatch")
	}
}
