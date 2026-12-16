package dpauth

import (
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestAuthorityIssueVerifyAndScopes(t *testing.T) {
	const clientSecret = "dedicated-dp-client-secret-32bytes!!"
	auth, err := NewAuthority(clientSecret)
	if err != nil {
		t.Fatalf("NewAuthority: %v", err)
	}
	v, err := NewVerifier(VerifierOptions{
		Keys:              map[string]string{"v1": clientSecret},
		ExpectedOrgID:     "org_1",
		ExpectedClusterID: "clu_1",
	})
	if err != nil {
		t.Fatalf("NewVerifier: %v", err)
	}

	tok, claims, hash, err := auth.Issue(IssueInput{
		Subject:   "svc-reader",
		OrgID:     "org_1",
		ClusterID: "clu_1",
		Scopes:    []string{ScopeKVRead},
		TTL:       5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if claims.JTI == "" || hash != HashToken(tok) {
		t.Fatalf("unexpected claims/hash: jti=%q hash=%q", claims.JTI, hash)
	}

	got, err := v.Verify(tok, ScopeKVRead)
	if err != nil {
		t.Fatalf("Verify(ScopeKVRead): %v", err)
	}
	if got.Sub != "svc-reader" || got.OrgID != "org_1" || got.ClusterID != "clu_1" {
		t.Fatalf("unexpected verified claims: %+v", got)
	}

	if _, err := v.Verify(tok, ScopeKVWrite); !errors.Is(err, ErrMissingScope) {
		t.Fatalf("Verify(ScopeKVWrite) got %v, want ErrMissingScope", err)
	}

	// Wrong tenant/cluster verifier rejects token.
	otherV, _ := NewVerifier(VerifierOptions{
		Keys:              map[string]string{"v1": clientSecret},
		ExpectedOrgID:     "org_2",
		ExpectedClusterID: "clu_1",
	})
	if _, err := otherV.Verify(tok, ScopeKVRead); !errors.Is(err, ErrTenantMismatch) {
		t.Fatalf("cross-tenant verify got %v, want ErrTenantMismatch", err)
	}
}

func TestVerifierExpiryRevocationPersistenceAndKeyRotation(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	revFile := filepath.Join(t.TempDir(), "dp_revocations.json")

	authV1, err := NewAuthorityKeyring("v1", map[string]string{
		"v1": "client-key-version-one-32bytes!!",
	})
	if err != nil {
		t.Fatalf("NewAuthorityKeyring v1: %v", err)
	}
	authV1.nowFn = func() time.Time { return now }

	tok, claims, _, err := authV1.Issue(IssueInput{
		Subject: "app-1",
		Scopes:  []string{ScopeKVRead, ScopeKVWrite},
		TTL:     2 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	v, err := NewVerifier(VerifierOptions{
		Keys: map[string]string{
			"v1": "client-key-version-one-32bytes!!",
			"v2": "client-key-version-two-32bytes!!",
		},
		RevocationFile: revFile,
		NowFn:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewVerifier: %v", err)
	}

	if _, err := v.Verify(tok, ScopeKVWrite); err != nil {
		t.Fatalf("valid token failed before expiry/revocation: %v", err)
	}

	// Revoke token and verify persistence across a fresh Verifier instance (offline CRL).
	if err := v.Revoke(claims.JTI, now.Add(10*time.Minute)); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	vReloaded, err := NewVerifier(VerifierOptions{
		Keys: map[string]string{
			"v1": "client-key-version-one-32bytes!!",
			"v2": "client-key-version-two-32bytes!!",
		},
		RevocationFile: revFile,
		NowFn:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewVerifier reload: %v", err)
	}
	if _, err := vReloaded.Verify(tok, ScopeKVRead); !errors.Is(err, ErrRevokedToken) {
		t.Fatalf("revoked reloaded verify got %v, want ErrRevokedToken", err)
	}

	// Unrevoked token minted with v2 succeeds; after advancing past expiry -> ErrExpiredToken.
	authV2, _ := NewAuthorityKeyring("v2", map[string]string{
		"v1": "client-key-version-one-32bytes!!",
		"v2": "client-key-version-two-32bytes!!",
	})
	authV2.nowFn = func() time.Time { return now }
	tok2, _, _, err := authV2.Issue(IssueInput{
		Subject: "app-2",
		Scopes:  []string{ScopeStatusRead},
		TTL:     1 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Issue v2: %v", err)
	}
	if _, err := vReloaded.Verify(tok2, ScopeStatusRead); err != nil {
		t.Fatalf("v2 token verify failed: %v", err)
	}

	vReloaded.nowFn = func() time.Time { return now.Add(2 * time.Minute) }
	if _, err := vReloaded.Verify(tok2, ScopeStatusRead); !errors.Is(err, ErrExpiredToken) {
		t.Fatalf("expired token verify got %v, want ErrExpiredToken", err)
	}

	// Retiring v1 invalidates v1 tokens cleanly while v2 stays valid.
	vReloaded.nowFn = func() time.Time { return now }
	if err := vReloaded.UpdateKeys(map[string]string{"v2": "client-key-version-two-32bytes!!"}); err != nil {
		t.Fatalf("UpdateKeys: %v", err)
	}
	tokV1Fresh, _, _, _ := authV1.Issue(IssueInput{Subject: "x", Scopes: []string{ScopeKVRead}, TTL: time.Minute})
	if _, err := vReloaded.Verify(tokV1Fresh, ScopeKVRead); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("retired kid verify got %v, want ErrInvalidToken", err)
	}
}

func TestValidateDistinctSecretAndStaticHashes(t *testing.T) {
	const admin = "shared-admin-secret-32-bytes-min!!"
	if err := ValidateDistinctSecret(admin, admin, true); !errors.Is(err, ErrSecretReuse) {
		t.Fatalf("expected ErrSecretReuse, got %v", err)
	}
	if err := ValidateDistinctSecret("short", admin, true); !errors.Is(err, ErrWeakSecret) {
		t.Fatalf("expected ErrWeakSecret, got %v", err)
	}

	const rawStatic = "kvs_static_token_example_value_32b"
	v, err := NewVerifier(VerifierOptions{
		StaticHashes: map[string]StaticTokenPolicy{
			HashToken(rawStatic): {
				Subject: "static-prom",
				Scopes:  []string{ScopeMetricsRead},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewVerifier static: %v", err)
	}
	if _, err := v.Verify(rawStatic, ScopeMetricsRead); err != nil {
		t.Fatalf("static hash verify failed: %v", err)
	}
	if _, err := v.Verify(rawStatic, ScopeKVWrite); !errors.Is(err, ErrMissingScope) {
		t.Fatalf("static insufficient scope got %v, want ErrMissingScope", err)
	}
}
