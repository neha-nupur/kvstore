package kms

import "testing"

func TestEnvelopeAndProviderHonesty(t *testing.T) {
	dek, err := GenerateDEK()
	if err != nil {
		t.Fatalf("GenerateDEK: %v", err)
	}
	sealed, err := SealEnvelope("dek-1", 1, dek, "top-secret-client", "sso:1")
	if err != nil {
		t.Fatalf("SealEnvelope: %v", err)
	}
	plain, kid, err := OpenEnvelope(sealed, "sso:1", func(k string) ([]byte, error) {
		return dek, nil
	}, false)
	if err != nil || kid != "dek-1" || plain != "top-secret-client" {
		t.Fatalf("OpenEnvelope failed: %v kid=%q plain=%q", err, kid, plain)
	}
	if _, _, err := OpenEnvelope(sealed, "wrong-aad", func(k string) ([]byte, error) { return dek, nil }, false); err == nil {
		t.Fatal("expected AAD mismatch failure")
	}

	for _, st := range InspectProviders() {
		if st.Kind == ProviderAWSKMS && st.Available && len(st.Reason) == 0 {
			t.Fatal("unexpected unconfigured AWS provider availability")
		}
	}
}
