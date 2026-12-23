package siem

import (
	"testing"
	"time"

	"kvstore/internal/controlplane/repository"
)

func TestSIEMEndpointValidationRedactionAndCEF(t *testing.T) {
	if err := ValidateEndpoint("https_webhook", "http://127.0.0.1:9000/hook", false); err == nil {
		t.Fatal("expected SSRF/https rejection for local http webhook when allow_insecure_local=false")
	}
	if err := ValidateEndpoint("https_webhook", "https://siem.example.com/ingest", false); err != nil {
		t.Fatalf("expected valid https webhook, got %v", err)
	}

	ev := repository.AuditEvent{
		ID:           "aud_1",
		OrgID:        "org_1",
		ActorUserID:  "usr_1",
		EventType:    "sso.provider_created",
		ResourceType: "sso_provider",
		ResourceID:   "sso_1",
		Outcome:      "success",
		MetadataJSON: `{"client_secret":"supersecret","note":"ok"}`,
		CreatedAt:    time.Now().UTC(),
	}
	red := RedactAuditEvent(ev)
	if red.MetadataJSON == ev.MetadataJSON || red.MetadataJSON == "" {
		t.Fatalf("expected secret redaction, got %s", red.MetadataJSON)
	}
	cef := string(FormatEvent("cef", red))
	if cef == "" || cef[:6] != "CEF:0|" {
		t.Fatalf("unexpected CEF payload: %s", cef)
	}
}
