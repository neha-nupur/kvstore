package security

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1"
	"crypto/subtle"
	"encoding/base32"
	"encoding/binary"
	"fmt"
	"net/url"
	"strings"
	"time"
)

const (
	totpPeriod = 30
	totpDigits = 6
)

// GenerateTOTPSecret generates a 20-byte base32-encoded TOTP secret.
func GenerateTOTPSecret() (string, error) {
	raw := make([]byte, 20)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(raw), nil
}

// TOTPProvisioningURI builds an otpauth:// URI compatible with authenticator apps.
func TOTPProvisioningURI(issuer, accountEmail, secret string) string {
	label := url.PathEscape(issuer + ":" + accountEmail)
	q := url.Values{}
	q.Set("secret", secret)
	q.Set("issuer", issuer)
	q.Set("algorithm", "SHA1")
	q.Set("digits", "6")
	q.Set("period", "30")
	return fmt.Sprintf("otpauth://totp/%s?%s", label, q.Encode())
}

// VerifyTOTP checks a 6-digit TOTP code against secret within +/-1 time step (30s).
func VerifyTOTP(secret, code string, now time.Time) bool {
	code = strings.TrimSpace(code)
	if len(code) != totpDigits {
		return false
	}
	key, err := base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(strings.ToUpper(strings.TrimSpace(secret)))
	if err != nil {
		return false
	}
	step := now.UTC().Unix() / totpPeriod
	for delta := int64(-1); delta <= 1; delta++ {
		expected := computeTOTP(key, uint64(step+delta))
		if subtle.ConstantTimeCompare([]byte(expected), []byte(code)) == 1 {
			return true
		}
	}
	return false
}

// ComputeTOTPAt returns the 6-digit TOTP code for secret at time t (useful in tests).
func ComputeTOTPAt(secret string, t time.Time) (string, error) {
	key, err := base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(strings.ToUpper(strings.TrimSpace(secret)))
	if err != nil {
		return "", err
	}
	return computeTOTP(key, uint64(t.UTC().Unix()/totpPeriod)), nil
}

func computeTOTP(key []byte, counter uint64) string {
	var msg [8]byte
	binary.BigEndian.PutUint64(msg[:], counter)
	mac := hmac.New(sha1.New, key)
	_, _ = mac.Write(msg[:])
	sum := mac.Sum(nil)
	offset := sum[len(sum)-1] & 0x0f
	binCode := (uint32(sum[offset])&0x7f)<<24 |
		(uint32(sum[offset+1])&0xff)<<16 |
		(uint32(sum[offset+2])&0xff)<<8 |
		(uint32(sum[offset+3]) & 0xff)
	return fmt.Sprintf("%06d", binCode%1000000)
}

// GenerateRecoveryCodes generates n human-readable 10-character recovery codes
// along with their SHA-256 hex hashes.
func GenerateRecoveryCodes(n int) (plain []string, hashes []string, err error) {
	const alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
	plain = make([]string, n)
	hashes = make([]string, n)
	buf := make([]byte, 10)
	for i := 0; i < n; i++ {
		if _, err := rand.Read(buf); err != nil {
			return nil, nil, err
		}
		var sb strings.Builder
		for j, b := range buf {
			if j == 5 {
				sb.WriteByte('-')
			}
			sb.WriteByte(alphabet[int(b)%len(alphabet)])
		}
		code := sb.String()
		plain[i] = code
		hashes[i] = HashToken(strings.ToUpper(strings.ReplaceAll(code, "-", "")))
	}
	return plain, hashes, nil
}

// NormalizeRecoveryCode normalizes user input before hashing.
func NormalizeRecoveryCode(code string) string {
	return HashToken(strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(code), "-", "")))
}
