// Package storagecrypto provides backward-compatible authenticated envelope
// encryption for Data Plane persistence layers (WAL records, Raft snapshots,
// and integration credentials).
//
// Legacy unencrypted blobs (without the KVE1 envelope magic prefix) remain
// readable transparently during upgrades and key rotations.
package storagecrypto

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
)

var magicHeader = [4]byte{'K', 'V', 'E', '1'}

var (
	ErrMissingKey      = errors.New("storagecrypto: key id not found in keyring")
	ErrCorruptEnvelope = errors.New("storagecrypto: corrupt encrypted envelope")
)

// Keyring holds an active AES-256 key and retained historical keys so existing
// encrypted WAL segments and snapshots remain readable across key rotations.
type Keyring struct {
	mu          sync.RWMutex
	activeKeyID string
	keys        map[string][32]byte
}

// NewKeyring constructs a Keyring from keyID -> raw secret or 32-byte key map.
// Keys shorter or longer than 32 bytes are normalized via SHA-256 if derive=true.
func NewKeyring(activeKeyID string, rawKeys map[string][]byte) (*Keyring, error) {
	if activeKeyID == "" || len(rawKeys) == 0 {
		return nil, errors.New("storagecrypto: active key ID and at least one key required")
	}
	kr := &Keyring{
		activeKeyID: activeKeyID,
		keys:        make(map[string][32]byte, len(rawKeys)),
	}
	for id, raw := range rawKeys {
		if id == "" || len(raw) == 0 {
			return nil, fmt.Errorf("storagecrypto: invalid key entry %q", id)
		}
		var k [32]byte
		if len(raw) == 32 {
			copy(k[:], raw)
		} else {
			k = sha256.Sum256(raw)
		}
		kr.keys[id] = k
	}
	if _, ok := kr.keys[activeKeyID]; !ok {
		return nil, fmt.Errorf("%w: active key %q", ErrMissingKey, activeKeyID)
	}
	return kr, nil
}

// ActiveKeyID returns the currently active key identifier used for new writes.
func (kr *Keyring) ActiveKeyID() string {
	if kr == nil {
		return ""
	}
	kr.mu.RLock()
	defer kr.mu.RUnlock()
	return kr.activeKeyID
}

// Rotate switches future Encrypt calls to newKeyID while retaining all older
// keys for decryption.
func (kr *Keyring) Rotate(newKeyID string, rawKey []byte) error {
	if kr == nil || newKeyID == "" || len(rawKey) == 0 {
		return errors.New("storagecrypto: invalid rotation parameters")
	}
	var k [32]byte
	if len(rawKey) == 32 {
		copy(k[:], rawKey)
	} else {
		k = sha256.Sum256(rawKey)
	}
	kr.mu.Lock()
	defer kr.mu.Unlock()
	kr.keys[newKeyID] = k
	kr.activeKeyID = newKeyID
	return nil
}

// Encrypt wraps plaintext with AES-256-GCM envelope framing ("KVE1" + keyID + nonce + ciphertext).
// If kr is nil, plaintext is returned unchanged for zero-overhead plaintext compatibility.
func (kr *Keyring) Encrypt(plaintext []byte, aad []byte) ([]byte, error) {
	if kr == nil {
		return plaintext, nil
	}
	kr.mu.RLock()
	keyID := kr.activeKeyID
	kek, ok := kr.keys[keyID]
	kr.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrMissingKey, keyID)
	}

	// Envelope encryption: fresh 256-bit DEK per blob wrapped by KEK.
	var dek [32]byte
	if _, err := io.ReadFull(rand.Reader, dek[:]); err != nil {
		return nil, err
	}
	kekBlock, err := aes.NewCipher(kek[:])
	if err != nil {
		return nil, err
	}
	kekGCM, err := cipher.NewGCM(kekBlock)
	if err != nil {
		return nil, err
	}
	wrapNonce := make([]byte, kekGCM.NonceSize())
	if _, err := io.ReadFull(rand.Reader, wrapNonce); err != nil {
		return nil, err
	}
	wrappedDEK := kekGCM.Seal(nil, wrapNonce, dek[:], []byte(keyID))

	dekBlock, err := aes.NewCipher(dek[:])
	if err != nil {
		return nil, err
	}
	dekGCM, err := cipher.NewGCM(dekBlock)
	if err != nil {
		return nil, err
	}
	dataNonce := make([]byte, dekGCM.NonceSize())
	if _, err := io.ReadFull(rand.Reader, dataNonce); err != nil {
		return nil, err
	}
	sealed := dekGCM.Seal(nil, dataNonce, plaintext, aad)

	// Wire layout:
	// [4] magic ("KVE1")
	// [2] keyID len
	// [keyID]
	// [1] wrapNonce len | [wrapNonce]
	// [2] wrappedDEK len | [wrappedDEK]
	// [1] dataNonce len | [dataNonce]
	// [ciphertext]
	var out bytes.Buffer
	out.Write(magicHeader[:])
	_ = binary.Write(&out, binary.BigEndian, uint16(len(keyID)))
	out.WriteString(keyID)
	out.WriteByte(byte(len(wrapNonce)))
	out.Write(wrapNonce)
	_ = binary.Write(&out, binary.BigEndian, uint16(len(wrappedDEK)))
	out.Write(wrappedDEK)
	out.WriteByte(byte(len(dataNonce)))
	out.Write(dataNonce)
	out.Write(sealed)
	return out.Bytes(), nil
}

// IsEncrypted reports whether payload carries the KVE1 envelope header.
func IsEncrypted(payload []byte) bool {
	return len(payload) >= len(magicHeader) && bytes.Equal(payload[:4], magicHeader[:])
}

// Decrypt unwraps KVE1 envelopes using kr. Legacy blobs without KVE1 are returned
// as-is with encrypted=false for upgrade compatibility.
func (kr *Keyring) Decrypt(payload []byte, aad []byte) (plain []byte, keyID string, encrypted bool, err error) {
	if !IsEncrypted(payload) {
		return payload, "", false, nil
	}
	if kr == nil {
		return nil, "", true, fmt.Errorf("%w: encrypted payload requires configured keyring", ErrMissingKey)
	}
	r := bytes.NewReader(payload[4:])
	var idLen uint16
	if err := binary.Read(r, binary.BigEndian, &idLen); err != nil || int(idLen) == 0 || int(idLen) > 256 {
		return nil, "", true, ErrCorruptEnvelope
	}
	idBuf := make([]byte, idLen)
	if _, err := io.ReadFull(r, idBuf); err != nil {
		return nil, "", true, ErrCorruptEnvelope
	}
	keyID = string(idBuf)

	kr.mu.RLock()
	kek, ok := kr.keys[keyID]
	kr.mu.RUnlock()
	if !ok {
		return nil, keyID, true, fmt.Errorf("%w: %s", ErrMissingKey, keyID)
	}

	wnLen, err := r.ReadByte()
	if err != nil || wnLen == 0 {
		return nil, keyID, true, ErrCorruptEnvelope
	}
	wrapNonce := make([]byte, wnLen)
	if _, err := io.ReadFull(r, wrapNonce); err != nil {
		return nil, keyID, true, ErrCorruptEnvelope
	}
	var wdekLen uint16
	if err := binary.Read(r, binary.BigEndian, &wdekLen); err != nil || wdekLen == 0 {
		return nil, keyID, true, ErrCorruptEnvelope
	}
	wrappedDEK := make([]byte, wdekLen)
	if _, err := io.ReadFull(r, wrappedDEK); err != nil {
		return nil, keyID, true, ErrCorruptEnvelope
	}
	dnLen, err := r.ReadByte()
	if err != nil || dnLen == 0 {
		return nil, keyID, true, ErrCorruptEnvelope
	}
	dataNonce := make([]byte, dnLen)
	if _, err := io.ReadFull(r, dataNonce); err != nil {
		return nil, keyID, true, ErrCorruptEnvelope
	}
	ciphertext, err := io.ReadAll(r)
	if err != nil || len(ciphertext) == 0 {
		return nil, keyID, true, ErrCorruptEnvelope
	}

	kekBlock, err := aes.NewCipher(kek[:])
	if err != nil {
		return nil, keyID, true, err
	}
	kekGCM, err := cipher.NewGCM(kekBlock)
	if err != nil {
		return nil, keyID, true, err
	}
	dek, err := kekGCM.Open(nil, wrapNonce, wrappedDEK, []byte(keyID))
	if err != nil {
		return nil, keyID, true, fmt.Errorf("%w: dek unwrap: %v", ErrCorruptEnvelope, err)
	}
	dekBlock, err := aes.NewCipher(dek)
	if err != nil {
		return nil, keyID, true, err
	}
	dekGCM, err := cipher.NewGCM(dekBlock)
	if err != nil {
		return nil, keyID, true, err
	}
	plain, err = dekGCM.Open(nil, dataNonce, ciphertext, aad)
	if err != nil {
		return nil, keyID, true, fmt.Errorf("%w: payload auth: %v", ErrCorruptEnvelope, err)
	}
	return plain, keyID, true, nil
}
