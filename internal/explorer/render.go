package explorer

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"kvstore/internal/hlc"
)

// FormatVersionID formats a committed HLC timestamp into a URL-safe, reversible ID.
func FormatVersionID(ts hlc.Timestamp) string {
	return strconv.FormatInt(ts.Physical, 10) + "-" + strconv.FormatUint(uint64(ts.Logical), 10) + "-" + strconv.FormatUint(ts.NodeID, 10)
}

// ParseVersionID parses either "<phys>-<log>-<node>" or "<phys>.<log>@<node>".
func ParseVersionID(raw string) (hlc.Timestamp, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return hlc.Zero, false
	}
	if strings.Contains(s, "@") && strings.Contains(s, ".") {
		atIdx := strings.LastIndex(s, "@")
		dotIdx := strings.Index(s[:atIdx], ".")
		if dotIdx <= 0 {
			return hlc.Zero, false
		}
		phys, err1 := strconv.ParseInt(s[:dotIdx], 10, 64)
		logi, err2 := strconv.ParseUint(s[dotIdx+1:atIdx], 10, 32)
		node, err3 := strconv.ParseUint(s[atIdx+1:], 10, 64)
		if err1 != nil || err2 != nil || err3 != nil {
			return hlc.Zero, false
		}
		return hlc.Timestamp{Physical: phys, Logical: uint32(logi), NodeID: node}, true
	}
	parts := strings.Split(s, "-")
	if len(parts) != 3 {
		return hlc.Zero, false
	}
	phys, err1 := strconv.ParseInt(parts[0], 10, 64)
	logi, err2 := strconv.ParseUint(parts[1], 10, 32)
	node, err3 := strconv.ParseUint(parts[2], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil {
		return hlc.Zero, false
	}
	return hlc.Timestamp{Physical: phys, Logical: uint32(logi), NodeID: node}, true
}

// RenderValue safely classifies and serializes raw bytes without risking unsafe
// HTML/script execution or loading oversized blobs unboundedly.
func RenderValue(raw []byte, maxPreview int, includeFull bool) RenderedValue {
	if maxPreview <= 0 {
		maxPreview = DefaultPreviewBytes
	}
	if maxPreview > MaxPreviewBytes {
		maxPreview = MaxPreviewBytes
	}

	out := RenderedValue{
		ByteLength: len(raw),
	}
	if len(raw) == 0 {
		out.Encoding = EncodingEmpty
		sum := sha256.Sum256(nil)
		out.ChecksumSHA256 = hex.EncodeToString(sum[:])
		return out
	}

	sum := sha256.Sum256(raw)
	out.ChecksumSHA256 = hex.EncodeToString(sum[:])
	enc := detectEncoding(raw)
	out.Encoding = enc

	hexSlice := raw
	if len(hexSlice) > 256 {
		hexSlice = hexSlice[:256]
	}
	out.HexPreview = hex.EncodeToString(hexSlice)

	maxFull := MaxFullValueBytes
	if enc == EncodingBinary {
		b64Slice := raw
		if !includeFull && len(b64Slice) > maxPreview {
			b64Slice = b64Slice[:maxPreview]
			out.Truncated = true
		} else if len(b64Slice) > maxFull {
			b64Slice = b64Slice[:maxFull]
			out.Truncated = true
		}
		out.Base64 = base64.StdEncoding.EncodeToString(b64Slice)
		previewBytes := raw
		if len(previewBytes) > 64 {
			previewBytes = previewBytes[:64]
		}
		out.Preview = "[binary " + strconv.Itoa(len(raw)) + " bytes] hex:" + hex.EncodeToString(previewBytes)
		return out
	}

	// Valid UTF-8 or JSON text.
	previewStr, cut := truncateUTF8(raw, maxPreview)
	out.Preview = previewStr
	out.Truncated = cut

	if includeFull {
		fullSlice := raw
		if len(fullSlice) > maxFull {
			fullSlice = fullSlice[:maxFull]
			out.Truncated = true
		}
		fullStr, fullCut := truncateUTF8(fullSlice, len(fullSlice))
		if fullCut {
			out.Truncated = true
		}
		out.Text = fullStr
		out.Base64 = base64.StdEncoding.EncodeToString(fullSlice)
	} else {
		b64Slice := raw
		if len(b64Slice) > maxPreview {
			b64Slice = b64Slice[:maxPreview]
		}
		out.Base64 = base64.StdEncoding.EncodeToString(b64Slice)
	}
	return out
}

func detectEncoding(raw []byte) ValueEncoding {
	if len(raw) == 0 {
		return EncodingEmpty
	}
	if !utf8.Valid(raw) {
		return EncodingBinary
	}
	for _, r := range string(raw) {
		if r == utf8.RuneError {
			return EncodingBinary
		}
		if unicode.IsControl(r) && r != '\n' && r != '\r' && r != '\t' {
			return EncodingBinary
		}
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[') && json.Valid(trimmed) {
		return EncodingJSON
	}
	return EncodingUTF8
}

func truncateUTF8(raw []byte, maxBytes int) (string, bool) {
	if len(raw) <= maxBytes {
		return string(raw), false
	}
	cut := raw[:maxBytes]
	for len(cut) > 0 && !utf8.Valid(cut) {
		cut = cut[:len(cut)-1]
	}
	return string(cut), true
}
