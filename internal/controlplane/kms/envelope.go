// Package kms implements provider-independent envelope encryption, KMS
// provider health & availability checks, and non-destructive key rotation.
package kms

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"kvstore/internal/backup"
)

const EnvelopeVersion = 1

var (
	ErrProviderUnavailable = errors.New("kms: external KMS provider is not configured or unavailable")
	ErrKeyNotFound         = errors.New("kms: encryption key version not found")
	ErrCorruptEnvelope     = errors.New("kms: encrypted envelope is corrupt or tampered")
)

// Envelope represents an AES-256-GCM encrypted secret carrying key lineage.
type Envelope struct {
	Version    int    `json:"v"`
	KeyID      string `json:"kid"`
	KeyVersion int    `json:"kv"`
	Algorithm  string `json:"alg"`
	Nonce      string `json:"n"`
	Ciphertext string `json:"ct"`
}

// KeyManagementProvider wraps and unwraps 32-byte Data Encryption Keys (DEKs).
type KeyManagementProvider interface {
	Kind() string
	Available() (bool, string)
	WrapDEK(keyID string, dek []byte) (string, error)
	UnwrapDEK(keyID string, wrapped string) ([]byte, error)
}

// SealEnvelope encrypts plaintext with an AES-256 DEK and returns a JSON string
// with explicit version, key ID, and algorithm metadata.
func SealEnvelope(keyID string, keyVersion int, dek []byte, plaintext string, aad string) (string, error) {
	if len(dek) != 32 {
		return "", errors.New("kms: DEK must be 32 bytes")
	}
	block, err := aes.NewCipher(dek)
	if err != nil {
		return "", err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	sealed := aead.Seal(nil, nonce, []byte(plaintext), []byte(aad))
	env := Envelope{
		Version:    EnvelopeVersion,
		KeyID:      keyID,
		KeyVersion: keyVersion,
		Algorithm:  "AES-256-GCM",
		Nonce:      base64.StdEncoding.EncodeToString(nonce),
		Ciphertext: base64.StdEncoding.EncodeToString(sealed),
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return "", err
	}
	return "kmsenv:" + string(raw), nil
}

// OpenEnvelope decrypts an envelope produced by SealEnvelope using lookupKey.
// Plaintext values without the "kmsenv:" prefix are treated as legacy/unwrapped
// when allowPlain is true.
func OpenEnvelope(encoded string, aad string, lookupKey func(keyID string) ([]byte, error), allowPlain bool) (string, string, error) {
	if !strings.HasPrefix(encoded, "kmsenv:") {
		if allowPlain {
			return encoded, "", nil
		}
		return "", "", ErrCorruptEnvelope
	}
	var env Envelope
	if err := json.Unmarshal([]byte(strings.TrimPrefix(encoded, "kmsenv:")), &env); err != nil {
		return "", "", fmt.Errorf("%w: %v", ErrCorruptEnvelope, err)
	}
	if env.Version != EnvelopeVersion || env.KeyID == "" {
		return "", "", ErrCorruptEnvelope
	}
	dek, err := lookupKey(env.KeyID)
	if err != nil {
		return "", env.KeyID, err
	}
	nonce, err := base64.StdEncoding.DecodeString(env.Nonce)
	if err != nil {
		return "", env.KeyID, ErrCorruptEnvelope
	}
	ct, err := base64.StdEncoding.DecodeString(env.Ciphertext)
	if err != nil {
		return "", env.KeyID, ErrCorruptEnvelope
	}
	block, err := aes.NewCipher(dek)
	if err != nil {
		return "", env.KeyID, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return "", env.KeyID, err
	}
	plain, err := aead.Open(nil, nonce, ct, []byte(aad))
	if err != nil {
		return "", env.KeyID, fmt.Errorf("%w: %v", ErrCorruptEnvelope, err)
	}
	return string(plain), env.KeyID, nil
}

// GenerateDEK mints a fresh 256-bit cryptographically random DEK.
func GenerateDEK() ([]byte, error) {
	dek := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, dek); err != nil {
		return nil, err
	}
	return dek, nil
}

// DeriveKEK derives a 32-byte key encryption key from configured master bytes.
func DeriveKEK(master []byte) [32]byte {
	return sha256.Sum256(master)
}

// WrapWithKEK performs local AES-256-GCM wrapping of a DEK using KEK.
func WrapWithKEK(kek [32]byte, keyID string, dek []byte) (string, error) {
	block, err := aes.NewCipher(kek[:])
	if err != nil {
		return "", err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	sealed := aead.Seal(nonce, nonce, dek, []byte(keyID))
	return base64.StdEncoding.EncodeToString(sealed), nil
}

// UnwrapWithKEK decrypts a KEK-wrapped DEK.
func UnwrapWithKEK(kek [32]byte, keyID string, wrappedB64 string) ([]byte, error) {
	raw, err := base64.StdEncoding.DecodeString(wrappedB64)
	if err != nil {
		return nil, ErrCorruptEnvelope
	}
	block, err := aes.NewCipher(kek[:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	ns := aead.NonceSize()
	if len(raw) < ns {
		return nil, ErrCorruptEnvelope
	}
	plain, err := aead.Open(nil, raw[:ns], raw[ns:], []byte(keyID))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruptEnvelope, err)
	}
	return plain, nil
}

// BackupKeyAdapter bridges the Phase 12 KMS manager into Phase 7 backup.KeyProvider
// so backup encryption/decryption participates in versioned key rotation cleanly.
type BackupKeyAdapter struct {
	svc   *Service
	orgID string
}

func (a *BackupKeyAdapter) Kind() string { return "kms_envelope" }

func (a *BackupKeyAdapter) ActiveKeyID() string {
	id, _, err := a.EncryptKey()
	if err != nil {
		return ""
	}
	return id
}

func (a *BackupKeyAdapter) EncryptKey() (string, []byte, error) {
	if a.svc == nil {
		return "", nil, ErrProviderUnavailable
	}
	k, dek, err := a.svc.EnsureOrgActiveKey(nil, a.orgID)
	if err != nil {
		return "", nil, err
	}
	return k.KeyID, dek, nil
}

func (a *BackupKeyAdapter) DecryptKey(keyID string) ([]byte, error) {
	if a.svc == nil {
		return nil, ErrProviderUnavailable
	}
	return a.svc.DecryptOrgKey(nil, a.orgID, keyID)
}

var _ backup.KeyProvider = (*BackupKeyAdapter)(nil)
