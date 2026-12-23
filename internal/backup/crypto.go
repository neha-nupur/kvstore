package backup

import (
	"bytes"
	"compress/gzip"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"strings"
)

const (
	AES256KeyBytes = 32
	GCMNonceBytes  = 12
)

var (
	ErrMissingKey      = errors.New("backup: encryption key not found")
	ErrInvalidKey      = errors.New("backup: encryption key must be 32 bytes")
	ErrKeySeparation   = errors.New("backup: backup encryption key must be distinct from admin and client secrets")
	ErrDecryptFailed   = errors.New("backup: ciphertext authentication failed")
	ErrDecompressLimit = errors.New("backup: decompressed payload exceeded safety bound")
)

// KeyProvider abstracts versioned encryption key lookup and rotation.
// Local keyring and explicit dev providers are implemented; external KMS
// adapters can implement this interface directly.
type KeyProvider interface {
	Kind() string
	ActiveKeyID() string
	EncryptKey() (keyID string, key []byte, err error)
	DecryptKey(keyID string) ([]byte, error)
}

// StaticKeyringProvider holds an explicit map of keyID -> 32-byte AES-256 keys,
// enabling non-destructive key rotation without hardcoding production keys.
type StaticKeyringProvider struct {
	kind        string
	activeKeyID string
	keys        map[string][]byte
}

// NewStaticKeyringProvider constructs a validated AES-256 keyring provider.
func NewStaticKeyringProvider(activeKeyID string, rawKeys map[string][]byte) (*StaticKeyringProvider, error) {
	if strings.TrimSpace(activeKeyID) == "" || len(rawKeys) == 0 {
		return nil, ErrMissingKey
	}
	cloned := make(map[string][]byte, len(rawKeys))
	for id, k := range rawKeys {
		if strings.TrimSpace(id) == "" || len(k) != AES256KeyBytes {
			return nil, fmt.Errorf("%w: key %q", ErrInvalidKey, id)
		}
		cp := make([]byte, AES256KeyBytes)
		copy(cp, k)
		cloned[id] = cp
	}
	if _, ok := cloned[activeKeyID]; !ok {
		return nil, fmt.Errorf("%w: active key %q missing from keyring", ErrMissingKey, activeKeyID)
	}
	return &StaticKeyringProvider{
		kind:        "static_keyring",
		activeKeyID: activeKeyID,
		keys:        cloned,
	}, nil
}

// NewDevKeyProvider constructs an explicit development-only AES-256 key provider
// that generates an in-memory key if rawKey is omitted. Must not be used in production.
func NewDevKeyProvider(rawKey []byte) (*StaticKeyringProvider, error) {
	key := make([]byte, AES256KeyBytes)
	if len(rawKey) > 0 {
		if len(rawKey) != AES256KeyBytes {
			return nil, ErrInvalidKey
		}
		copy(key, rawKey)
	} else {
		if _, err := rand.Read(key); err != nil {
			return nil, err
		}
	}
	return &StaticKeyringProvider{
		kind:        "dev_only",
		activeKeyID: "dev-local-1",
		keys:        map[string][]byte{"dev-local-1": key},
	}, nil
}

func (p *StaticKeyringProvider) Kind() string        { return p.kind }
func (p *StaticKeyringProvider) ActiveKeyID() string { return p.activeKeyID }

func (p *StaticKeyringProvider) EncryptKey() (string, []byte, error) {
	k, ok := p.keys[p.activeKeyID]
	if !ok {
		return "", nil, ErrMissingKey
	}
	cp := make([]byte, len(k))
	copy(cp, k)
	return p.activeKeyID, cp, nil
}

func (p *StaticKeyringProvider) DecryptKey(keyID string) ([]byte, error) {
	k, ok := p.keys[keyID]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrMissingKey, keyID)
	}
	cp := make([]byte, len(k))
	copy(cp, k)
	return cp, nil
}

// ValidateKeySeparation ensures backup encryption material never reuses
// admin HMAC or Data Plane client secrets.
func ValidateKeySeparation(backupKey []byte, forbiddenSecrets ...string) error {
	if len(backupKey) != AES256KeyBytes {
		return ErrInvalidKey
	}
	for _, s := range forbiddenSecrets {
		if s == "" {
			continue
		}
		if len(s) == len(backupKey) && subtle.ConstantTimeCompare(backupKey, []byte(s)) == 1 {
			return ErrKeySeparation
		}
	}
	return nil
}

// EncryptArtifact encrypts plaintext using AES-256-GCM with a unique CSPRNG
// 12-byte nonce and authenticated associated data aad.
func EncryptArtifact(key []byte, aad, plaintext []byte) ([]byte, error) {
	if len(key) != AES256KeyBytes {
		return nil, ErrInvalidKey
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, GCMNonceBytes)
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	sealed := aead.Seal(nonce, nonce, plaintext, aad)
	return sealed, nil
}

// DecryptArtifact verifies AES-256-GCM authentication tag and decrypts payload.
func DecryptArtifact(key []byte, aad, ciphertext []byte) ([]byte, error) {
	if len(key) != AES256KeyBytes {
		return nil, ErrInvalidKey
	}
	if len(ciphertext) < GCMNonceBytes+16 {
		return nil, ErrDecryptFailed
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := ciphertext[:GCMNonceBytes]
	body := ciphertext[GCMNonceBytes:]
	plain, err := aead.Open(nil, nonce, body, aad)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDecryptFailed, err)
	}
	return plain, nil
}

// CompressPayload compresses data using the specified algorithm.
func CompressPayload(algo CompressionAlgo, raw []byte) ([]byte, error) {
	switch algo {
	case "", CompressionNone:
		cp := make([]byte, len(raw))
		copy(cp, raw)
		return cp, nil
	case CompressionGzip:
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		if _, err := gz.Write(raw); err != nil {
			_ = gz.Close()
			return nil, err
		}
		if err := gz.Close(); err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	default:
		return nil, fmt.Errorf("backup: unsupported compression %q", algo)
	}
}

// DecompressPayloadBounded decompresses payload while strictly enforcing maxBytes
// to prevent unbounded memory allocation from corrupt or malicious archives.
func DecompressPayloadBounded(algo CompressionAlgo, compressed []byte, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxDecompressedBytes
	}
	switch algo {
	case "", CompressionNone:
		if int64(len(compressed)) > maxBytes {
			return nil, ErrDecompressLimit
		}
		cp := make([]byte, len(compressed))
		copy(cp, compressed)
		return cp, nil
	case CompressionGzip:
		gz, err := gzip.NewReader(bytes.NewReader(compressed))
		if err != nil {
			return nil, fmt.Errorf("backup: invalid gzip stream: %w", err)
		}
		defer gz.Close()
		out, err := io.ReadAll(io.LimitReader(gz, maxBytes+1))
		if err != nil {
			return nil, fmt.Errorf("backup: gzip decompression failed: %w", err)
		}
		if int64(len(out)) > maxBytes {
			return nil, fmt.Errorf("%w: exceeded %d bytes", ErrDecompressLimit, maxBytes)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("backup: unsupported compression %q", algo)
	}
}
