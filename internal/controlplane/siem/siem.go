// Package siem implements structured security event export pipelines (HTTPS
// webhook JSON/CEF and RFC 5424 / CEF Syslog) with bounded asynchronous queues,
// deduplication, retries, backpressure accounting, secret redaction, and SSRF protection.
package siem

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/kms"
	"kvstore/internal/controlplane/repository"
)

const (
	maxQueueSize  = 1024
	maxAttempts   = 3
	dedupCacheTTL = 5 * time.Minute
)

// Service exports security & audit events asynchronously to org SIEM destinations
// without blocking Control Plane API calls or Data Plane operations.
type Service struct {
	repo   repository.IdentityComplianceRepository
	kmsSvc *kms.Service
	logger *slog.Logger
	client *http.Client

	queue  chan repository.AuditEvent
	stopCh chan struct{}
	wg     sync.WaitGroup

	dedupMu sync.Mutex
	seen    map[string]time.Time
}

func NewService(repo repository.IdentityComplianceRepository, kmsSvc *kms.Service, logger *slog.Logger) *Service {
	if logger == nil {
		logger = slog.Default()
	}
	return &Service{
		repo:   repo,
		kmsSvc: kmsSvc,
		logger: logger,
		client: &http.Client{Timeout: 8 * time.Second},
		queue:  make(chan repository.AuditEvent, maxQueueSize),
		stopCh: make(chan struct{}),
		seen:   make(map[string]time.Time),
	}
}

func (s *Service) Start(ctx context.Context) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case <-s.stopCh:
				return
			case ev := <-s.queue:
				s.dispatchEvent(ev)
			}
		}
	}()
}

func (s *Service) Stop() {
	select {
	case <-s.stopCh:
	default:
		close(s.stopCh)
	}
	s.wg.Wait()
}

// Emit enqueues ev non-blockingly. If the bounded queue is full, the event is
// dropped with backpressure logging so callers never stall.
func (s *Service) Emit(ev repository.AuditEvent) bool {
	if s == nil || ev.OrgID == "" {
		return false
	}
	select {
	case s.queue <- ev:
		return true
	default:
		s.logger.Warn("siem queue full: dropping event under backpressure",
			slog.String("org_id", ev.OrgID),
			slog.String("event_type", ev.EventType))
		return false
	}
}

// ValidateEndpoint enforces SSRF protections on SIEM webhook and syslog targets.
func ValidateEndpoint(kind, endpoint string, allowInsecureLocal bool) error {
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		return fmt.Errorf("%w: endpoint is required", repository.ErrValidation)
	}
	switch kind {
	case "https_webhook":
		u, err := dataplane.ValidateEndpointURL(endpoint)
		if err != nil {
			return fmt.Errorf("%w: invalid webhook URL: %v", repository.ErrValidation, err)
		}
		if u.Scheme != "https" && !(allowInsecureLocal && u.Scheme == "http") {
			return fmt.Errorf("%w: webhook endpoint must use https (http allowed only when allow_insecure_local=true)", repository.ErrValidation)
		}
		host := u.Hostname()
		if ip := net.ParseIP(host); ip != nil {
			if err := dataplane.ValidateIP(ip, dataplane.NetworkPolicy{AllowLoopback: allowInsecureLocal}); err != nil {
				return fmt.Errorf("%w: SSRF validation blocked endpoint IP: %v", repository.ErrValidation, err)
			}
		} else if !allowInsecureLocal && (strings.EqualFold(host, "localhost") || strings.HasSuffix(strings.ToLower(host), ".local")) {
			return fmt.Errorf("%w: localhost webhook blocked without allow_insecure_local=true", repository.ErrValidation)
		}
	case "syslog":
		host, port, err := net.SplitHostPort(endpoint)
		if err != nil || host == "" || port == "" {
			return fmt.Errorf("%w: syslog endpoint must be host:port", repository.ErrValidation)
		}
		if ip := net.ParseIP(host); ip != nil && !allowInsecureLocal {
			if ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsPrivate() {
				return fmt.Errorf("%w: syslog private/loopback target requires allow_insecure_local=true", repository.ErrValidation)
			}
		}
	default:
		return fmt.Errorf("%w: unsupported SIEM destination kind %q", repository.ErrValidation, kind)
	}
	return nil
}

func (s *Service) dispatchEvent(ev repository.AuditEvent) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	pol, err := s.repo.GetAuditRetentionPolicy(ctx, ev.OrgID)
	if err == nil && !pol.SIEMForwardEnabled {
		return
	}
	dests, err := s.repo.ListSIEMDestinations(ctx, ev.OrgID)
	if err != nil || len(dests) == 0 {
		return
	}

	sanitized := RedactAuditEvent(ev)
	for _, d := range dests {
		if !d.Enabled {
			continue
		}
		dedupKey := computeDedupKey(d.ID, sanitized)
		if s.isDuplicate(dedupKey) {
			continue
		}
		if vErr := ValidateEndpoint(d.Kind, d.Endpoint, d.AllowInsecureLocal); vErr != nil {
			_ = s.repo.RecordSIEMDelivery(ctx, repository.SIEMDelivery{
				OrgID:         ev.OrgID,
				DestinationID: d.ID,
				EventID:       ev.ID,
				DedupKey:      dedupKey,
				Status:        "dropped",
				Attempts:      0,
				LastError:     vErr.Error(),
			})
			continue
		}
		s.deliverWithRetry(ctx, d, dedupKey, sanitized)
	}
}

func (s *Service) deliverWithRetry(ctx context.Context, d repository.SIEMDestination, dedupKey string, ev repository.AuditEvent) {
	payload := FormatEvent(d.Format, ev)
	var authHeader string
	if d.AuthHeaderEnc != "" && s.kmsSvc != nil {
		authHeader, _ = s.kmsSvc.OpenOrgSecret(ctx, d.OrgID, d.AuthHeaderEnc, "siem:"+d.ID)
	}
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if d.Kind == "https_webhook" {
			lastErr = s.sendHTTP(ctx, d.Endpoint, authHeader, d.Format, d.AllowInsecureLocal, payload)
		} else {
			lastErr = s.sendSyslog(ctx, d.SyslogNetwork, d.Endpoint, payload)
		}
		if lastErr == nil {
			now := time.Now().UTC()
			_ = s.repo.RecordSIEMDelivery(ctx, repository.SIEMDelivery{
				OrgID:         ev.OrgID,
				DestinationID: d.ID,
				EventID:       ev.ID,
				DedupKey:      dedupKey,
				Status:        "delivered",
				Attempts:      attempt,
				DeliveredAt:   &now,
			})
			return
		}
		select {
		case <-s.stopCh:
			return
		case <-time.After(time.Duration(attempt) * 200 * time.Millisecond):
		}
	}
	_ = s.repo.RecordSIEMDelivery(ctx, repository.SIEMDelivery{
		OrgID:         ev.OrgID,
		DestinationID: d.ID,
		EventID:       ev.ID,
		DedupKey:      dedupKey,
		Status:        "failed",
		Attempts:      maxAttempts,
		LastError:     lastErr.Error(),
	})
}

func (s *Service) sendHTTP(ctx context.Context, endpoint, authHeader, format string, allowLocal bool, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	if format == "cef" {
		req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	} else {
		req.Header.Set("Content-Type", "application/json")
	}
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	}
	c := &http.Client{
		Timeout: 8 * time.Second,
		Transport: &http.Transport{
			DialContext: dataplane.SafeDialContext(dataplane.NetworkPolicy{AllowLoopback: allowLocal}, 5*time.Second),
		},
	}
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("siem HTTP status %d", resp.StatusCode)
	}
	return nil
}

func (s *Service) sendSyslog(ctx context.Context, network, endpoint string, payload []byte) error {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	var conn net.Conn
	var err error
	if network == "tls" {
		conn, err = (&tls.Dialer{NetDialer: dialer, Config: &tls.Config{MinVersion: tls.VersionTLS12}}).DialContext(ctx, "tcp", endpoint)
	} else {
		if network != "udp" {
			network = "tcp"
		}
		conn, err = dialer.DialContext(ctx, network, endpoint)
	}
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	line := fmt.Sprintf("<134>1 %s kvcontrol - - - %s\n", time.Now().UTC().Format(time.RFC3339), string(payload))
	_, err = conn.Write([]byte(line))
	return err
}

func (s *Service) isDuplicate(key string) bool {
	s.dedupMu.Lock()
	defer s.dedupMu.Unlock()
	now := time.Now().UTC()
	if len(s.seen) > 2048 {
		for k, ts := range s.seen {
			if now.Sub(ts) > dedupCacheTTL {
				delete(s.seen, k)
			}
		}
	}
	if ts, ok := s.seen[key]; ok && now.Sub(ts) < dedupCacheTTL {
		return true
	}
	s.seen[key] = now
	return false
}

func computeDedupKey(destID string, ev repository.AuditEvent) string {
	sum := sha256.Sum256([]byte(destID + "|" + ev.ID + "|" + ev.EventType))
	return hex.EncodeToString(sum[:16])
}

// RedactAuditEvent returns a copy of ev with credential-like substrings stripped.
func RedactAuditEvent(ev repository.AuditEvent) repository.AuditEvent {
	ev.MetadataJSON = RedactText(ev.MetadataJSON)
	return ev
}

// RedactText masks sensitive patterns before export or logging.
func RedactText(s string) string {
	lower := strings.ToLower(s)
	for _, pat := range []string{"password", "client_secret", "token_hash", "authorization", "private_key", "api_key"} {
		if strings.Contains(lower, pat) {
			var parsed map[string]any
			if json.Unmarshal([]byte(s), &parsed) == nil {
				for k := range parsed {
					kl := strings.ToLower(k)
					if strings.Contains(kl, "secret") || strings.Contains(kl, "password") || strings.Contains(kl, "token") || strings.Contains(kl, "key") || strings.Contains(kl, "auth") {
						parsed[k] = "[REDACTED]"
					}
				}
				if b, err := json.Marshal(parsed); err == nil {
					return string(b)
				}
			}
			break
		}
	}
	return s
}

// FormatEvent formats an AuditEvent as structured JSON or ArcSight CEF.
func FormatEvent(format string, ev repository.AuditEvent) []byte {
	if format == "cef" {
		sev := "3"
		if ev.Outcome == "denied" || ev.Outcome == "failure" {
			sev = "7"
		}
		cef := fmt.Sprintf("CEF:0|KVStore|EnterpriseControlPlane|1.0|%s|%s|%s|org=%s src=%s suid=%s outcome=%s rt=%s",
			cefEscape(ev.EventType), cefEscape(ev.ResourceType+":"+ev.ResourceID), sev,
			cefEscape(ev.OrgID), cefEscape(ev.IPAddr), cefEscape(ev.ActorUserID+ev.ActorAPIKeyID),
			cefEscape(ev.Outcome), ev.CreatedAt.UTC().Format(time.RFC3339))
		return []byte(cef)
	}
	b, _ := json.Marshal(ev)
	return b
}

func cefEscape(s string) string {
	s = strings.ReplaceAll(s, "|", `\|`)
	s = strings.ReplaceAll(s, "=", `\=`)
	return strings.ReplaceAll(s, "\n", " ")
}
