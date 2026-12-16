package explorer

import (
	"errors"
	"strings"
	"testing"
	"time"

	"kvstore/internal/hlc"
)

func TestRenderValueEncodingsAndSafety(t *testing.T) {
	empty := RenderValue(nil, 0, false)
	if empty.Encoding != EncodingEmpty || empty.ByteLength != 0 {
		t.Fatalf("unexpected empty render: %+v", empty)
	}

	js := RenderValue([]byte(`{"hello":"<script>alert(1)</script>","n":42}`), 0, true)
	if js.Encoding != EncodingJSON || js.Truncated || js.Text == "" {
		t.Fatalf("unexpected json render: %+v", js)
	}

	uni := RenderValue([]byte("héllo-世界-🔑"), 10, false)
	if uni.Encoding != EncodingUTF8 || !uni.Truncated || !strings.HasPrefix(uni.Preview, "héllo-") {
		t.Fatalf("unexpected unicode truncated render: %+v", uni)
	}

	bin := RenderValue([]byte{0x00, 0xff, 0x10, 0xfe, 0x80}, 0, false)
	if bin.Encoding != EncodingBinary || bin.Base64 == "" || bin.Text != "" {
		t.Fatalf("unexpected binary render: %+v", bin)
	}

	badUTF8 := RenderValue([]byte{0xc3, 0x28}, 0, true)
	if badUTF8.Encoding != EncodingBinary || badUTF8.Text != "" {
		t.Fatalf("invalid UTF-8 should classify as binary, got: %+v", badUTF8)
	}

	large := RenderValue([]byte(strings.Repeat("a", MaxFullValueBytes+500)), 128, true)
	if !large.Truncated || len(large.Preview) != 128 || len(large.Text) != MaxFullValueBytes {
		t.Fatalf("large render bounds failed: lenPreview=%d lenText=%d truncated=%v", len(large.Preview), len(large.Text), large.Truncated)
	}
}

func TestVersionIDRoundTrip(t *testing.T) {
	ts := hlc.Timestamp{Physical: 1765800000123456789, Logical: 7, NodeID: 2}
	id := FormatVersionID(ts)
	parsed, ok := ParseVersionID(id)
	if !ok || !parsed.Equal(ts) {
		t.Fatalf("round trip failed: %q -> %+v ok=%v", id, parsed, ok)
	}
	if parsed2, ok := ParseVersionID(ts.String()); !ok || !parsed2.Equal(ts) {
		t.Fatalf("hlc String parse failed: %+v ok=%v", parsed2, ok)
	}
}

func TestCursorValidationAndExpiry(t *testing.T) {
	now := time.Unix(1765800000, 0).UTC()
	cur := PageCursor{
		Version:         1,
		AfterKey:        "users/042",
		Prefix:          "users/",
		IncludeStart:    true,
		Consistency:     ConsistencyLinearizable,
		TopologyVersion: 3,
	}
	tok, err := EncodeCursor(cur, "cursor-secret", now, 2*time.Minute)
	if err != nil {
		t.Fatalf("EncodeCursor: %v", err)
	}

	expected := QueryFilter{
		Prefix:          "users/",
		IncludeStart:    true,
		Consistency:     ConsistencyLinearizable,
		TopologyVersion: 3,
	}
	dec, err := DecodeCursor(tok, "cursor-secret", expected, now.Add(30*time.Second))
	if err != nil || dec.AfterKey != "users/042" {
		t.Fatalf("DecodeCursor failed: dec=%+v err=%v", dec, err)
	}

	if _, err := DecodeCursor(tok, "wrong-secret", expected, now.Add(30*time.Second)); !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("expected ErrInvalidCursor on bad MAC, got %v", err)
	}
	if _, err := DecodeCursor(tok, "cursor-secret", expected, now.Add(3*time.Minute)); !errors.Is(err, ErrExpiredCursor) {
		t.Fatalf("expected ErrExpiredCursor, got %v", err)
	}

	badConsistency := expected
	badConsistency.Consistency = ConsistencySnapshot
	if _, err := DecodeCursor(tok, "cursor-secret", badConsistency, now.Add(30*time.Second)); !errors.Is(err, ErrCursorQueryMismatch) {
		t.Fatalf("expected ErrCursorQueryMismatch on consistency change, got %v", err)
	}

	topoChanged := expected
	topoChanged.TopologyVersion = 4
	if _, err := DecodeCursor(tok, "cursor-secret", topoChanged, now.Add(30*time.Second)); !errors.Is(err, ErrCursorTopologyChanged) {
		t.Fatalf("expected ErrCursorTopologyChanged, got %v", err)
	}
}
