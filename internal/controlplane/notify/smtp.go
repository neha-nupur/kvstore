// Package notify implements configurable transactional email delivery over SMTP
// (STARTTLS, implicit TLS, and plaintext dev) with bounded asynchronous retries
// and honest configuration status reporting.
package notify

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/smtp"
	"strings"
	"sync"
	"time"

	"kvstore/internal/controlplane/kms"
	"kvstore/internal/controlplane/repository"
)

const (
	SystemEmailOrgID = "__system__"
	maxEmailQueue    = 512
	maxEmailAttempts = 3
)

var ErrEmailUnconfigured = errors.New("notify: SMTP email delivery is not configured")

// Message describes a transactional notification to dispatch asynchronously.
type Message struct {
	OrgID     string
	Recipient string
	Template  string
	Subject   string
	Vars      map[string]string
}

type queuedEmail struct {
	deliveryID string
	msg        Message
}

// EmailService sends transactional emails safely without blocking callers or the Data Plane.
type EmailService struct {
	repo   repository.IdentityComplianceRepository
	kmsSvc *kms.Service
	logger *slog.Logger
	queue  chan queuedEmail
	stopCh chan struct{}
	wg     sync.WaitGroup
}

func NewEmailService(repo repository.IdentityComplianceRepository, kmsSvc *kms.Service, logger *slog.Logger) *EmailService {
	if logger == nil {
		logger = slog.Default()
	}
	return &EmailService{
		repo:   repo,
		kmsSvc: kmsSvc,
		logger: logger,
		queue:  make(chan queuedEmail, maxEmailQueue),
		stopCh: make(chan struct{}),
	}
}

func (s *EmailService) Start(ctx context.Context) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case <-s.stopCh:
				return
			case q := <-s.queue:
				s.processQueued(q)
			}
		}
	}()
}

func (s *EmailService) Stop() {
	select {
	case <-s.stopCh:
	default:
		close(s.stopCh)
	}
	s.wg.Wait()
}

// SendTransactional persists the delivery record and either records honest "unconfigured"
// status if SMTP is disabled/unconfigured, or enqueues asynchronous SMTP delivery.
// Sensitive variables (e.g. reset tokens) are never persisted into email_deliveries.
func (s *EmailService) SendTransactional(ctx context.Context, msg Message) (repository.EmailDelivery, error) {
	if strings.TrimSpace(msg.OrgID) == "" {
		msg.OrgID = SystemEmailOrgID
	}
	if !strings.Contains(msg.Recipient, "@") {
		return repository.EmailDelivery{}, fmt.Errorf("%w: valid recipient email required", repository.ErrValidation)
	}
	subject, _ := renderTemplate(msg.Template, msg.Subject, msg.Vars)
	cfg, err := s.effectiveConfig(ctx, msg.OrgID)
	if err != nil {
		return repository.EmailDelivery{}, err
	}
	if !cfg.Enabled || strings.TrimSpace(cfg.Host) == "" || strings.TrimSpace(cfg.FromAddress) == "" {
		del, _ := s.repo.CreateEmailDelivery(ctx, repository.EmailDelivery{
			OrgID:     msg.OrgID,
			Recipient: msg.Recipient,
			Template:  msg.Template,
			Subject:   subject,
			Status:    "unconfigured",
			Attempts:  0,
			LastError: "SMTP host or sender address is not configured",
		})
		return del, ErrEmailUnconfigured
	}
	del, err := s.repo.CreateEmailDelivery(ctx, repository.EmailDelivery{
		OrgID:     msg.OrgID,
		Recipient: msg.Recipient,
		Template:  msg.Template,
		Subject:   subject,
		Status:    "queued",
		Attempts:  0,
	})
	if err != nil {
		return repository.EmailDelivery{}, err
	}
	select {
	case s.queue <- queuedEmail{deliveryID: del.ID, msg: msg}:
	default:
		_ = s.repo.UpdateEmailDelivery(ctx, del.ID, "failed", 0, "outbound email queue full (backpressure)")
		del.Status = "failed"
		del.LastError = "outbound email queue full"
		return del, nil
	}
	return del, nil
}

// TestConnection validates SMTP TCP/TLS/AUTH connectivity synchronously without
// logging credentials.
func (s *EmailService) TestConnection(ctx context.Context, orgID, testRecipient string) error {
	cfg, err := s.effectiveConfig(ctx, orgID)
	if err != nil {
		return err
	}
	if !cfg.Enabled || strings.TrimSpace(cfg.Host) == "" {
		_ = s.repo.UpdateEmailStatus(ctx, orgID, "unconfigured", "SMTP disabled or host empty")
		return ErrEmailUnconfigured
	}
	password, err := s.decryptPassword(ctx, cfg)
	if err != nil {
		_ = s.repo.UpdateEmailStatus(ctx, orgID, "error", "failed to decrypt SMTP password")
		return err
	}
	if strings.TrimSpace(testRecipient) == "" {
		err = s.dialAndAuthCheck(ctx, cfg, password)
	} else {
		_, body := renderTemplate("smtp_test", "KVStore Enterprise SMTP Verification", map[string]string{
			"org_id": orgID,
		})
		err = s.sendSMTP(ctx, cfg, password, testRecipient, "KVStore Enterprise SMTP Verification", body)
	}
	if err != nil {
		_ = s.repo.UpdateEmailStatus(ctx, orgID, "error", sanitizeSMTPError(err))
		return err
	}
	_ = s.repo.UpdateEmailStatus(ctx, orgID, "healthy", "")
	return nil
}

func (s *EmailService) effectiveConfig(ctx context.Context, orgID string) (repository.EmailConfiguration, error) {
	cfg, err := s.repo.GetEmailConfiguration(ctx, orgID)
	if err != nil {
		return cfg, err
	}
	if (!cfg.Enabled || cfg.Host == "") && orgID != SystemEmailOrgID {
		sysCfg, sErr := s.repo.GetEmailConfiguration(ctx, SystemEmailOrgID)
		if sErr == nil && sysCfg.Enabled && sysCfg.Host != "" {
			return sysCfg, nil
		}
	}
	return cfg, nil
}

func (s *EmailService) decryptPassword(ctx context.Context, cfg repository.EmailConfiguration) (string, error) {
	if cfg.PasswordEnc == "" || s.kmsSvc == nil {
		return cfg.PasswordEnc, nil
	}
	return s.kmsSvc.OpenOrgSecret(ctx, cfg.OrgID, cfg.PasswordEnc, "smtp:"+cfg.OrgID)
}

func (s *EmailService) processQueued(q queuedEmail) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	cfg, err := s.effectiveConfig(ctx, q.msg.OrgID)
	if err != nil || !cfg.Enabled || strings.TrimSpace(cfg.Host) == "" {
		_ = s.repo.UpdateEmailDelivery(ctx, q.deliveryID, "unconfigured", 0, "SMTP not configured")
		return
	}
	pass, err := s.decryptPassword(ctx, cfg)
	if err != nil {
		_ = s.repo.UpdateEmailDelivery(ctx, q.deliveryID, "failed", 0, "credential decryption failed")
		return
	}
	subject, body := renderTemplate(q.msg.Template, q.msg.Subject, q.msg.Vars)

	var lastErr error
	for attempt := 1; attempt <= maxEmailAttempts; attempt++ {
		if err := s.sendSMTP(ctx, cfg, pass, q.msg.Recipient, subject, body); err == nil {
			_ = s.repo.UpdateEmailDelivery(ctx, q.deliveryID, "sent", attempt, "")
			return
		} else {
			lastErr = err
		}
		select {
		case <-s.stopCh:
			return
		case <-time.After(time.Duration(attempt) * 300 * time.Millisecond):
		}
	}
	safeErr := sanitizeSMTPError(lastErr)
	_ = s.repo.UpdateEmailDelivery(ctx, q.deliveryID, "failed", maxEmailAttempts, safeErr)
	s.logger.Warn("smtp delivery failed", slog.String("org_id", q.msg.OrgID), slog.String("template", q.msg.Template), slog.String("error", safeErr))
}

func (s *EmailService) dialAndAuthCheck(ctx context.Context, cfg repository.EmailConfiguration, password string) error {
	c, err := dialSMTP(ctx, cfg)
	if err != nil {
		return err
	}
	defer c.Close()
	if cfg.Username != "" {
		auth := smtp.PlainAuth("", cfg.Username, password, cfg.Host)
		if err := c.Auth(auth); err != nil {
			return err
		}
	}
	return c.Quit()
}

func (s *EmailService) sendSMTP(ctx context.Context, cfg repository.EmailConfiguration, password, to, subject, body string) error {
	dTimeout := time.Duration(max(5, cfg.DeliveryTimeoutSec)) * time.Second
	sendCtx, cancel := context.WithTimeout(ctx, dTimeout)
	defer cancel()

	c, err := dialSMTP(sendCtx, cfg)
	if err != nil {
		return err
	}
	defer c.Close()
	if cfg.Username != "" {
		auth := smtp.PlainAuth("", cfg.Username, password, cfg.Host)
		if err := c.Auth(auth); err != nil {
			return err
		}
	}
	if err := c.Mail(cfg.FromAddress); err != nil {
		return err
	}
	if err := c.Rcpt(to); err != nil {
		return err
	}
	wc, err := c.Data()
	if err != nil {
		return err
	}
	cleanSub := strings.ReplaceAll(strings.ReplaceAll(subject, "\r", ""), "\n", " ")
	msg := fmt.Sprintf("From: %s <%s>\r\nTo: %s\r\nSubject: %s\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset=UTF-8\r\n\r\n%s\r\n",
		cfg.FromName, cfg.FromAddress, to, cleanSub, body)
	if _, err := wc.Write([]byte(msg)); err != nil {
		_ = wc.Close()
		return err
	}
	if err := wc.Close(); err != nil {
		return err
	}
	return c.Quit()
}

func dialSMTP(ctx context.Context, cfg repository.EmailConfiguration) (*smtp.Client, error) {
	addr := net.JoinHostPort(strings.TrimSpace(cfg.Host), fmt.Sprintf("%d", cfg.Port))
	cTimeout := time.Duration(max(3, cfg.ConnectTimeoutSec)) * time.Second
	dialer := &net.Dialer{Timeout: cTimeout}

	var conn net.Conn
	var err error
	if cfg.TLSMode == "implicit_tls" {
		tlsDialer := &tls.Dialer{
			NetDialer: dialer,
			Config:    &tls.Config{ServerName: cfg.Host, MinVersion: tls.VersionTLS12},
		}
		conn, err = tlsDialer.DialContext(ctx, "tcp", addr)
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return nil, err
	}
	c, err := smtp.NewClient(conn, cfg.Host)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if cfg.TLSMode == "starttls" {
		if ok, _ := c.Extension("STARTTLS"); ok {
			if err := c.StartTLS(&tls.Config{ServerName: cfg.Host, MinVersion: tls.VersionTLS12}); err != nil {
				_ = c.Close()
				return nil, err
			}
		}
	}
	return c, nil
}

func renderTemplate(templateName, fallbackSubject string, vars map[string]string) (string, string) {
	switch templateName {
	case "email_verification":
		return "Verify your KVStore Enterprise email address",
			fmt.Sprintf("Use the verification code/link below to verify your email address:\n\nToken: %s\n\nIf you did not request this, ignore this email.", vars["token"])
	case "password_reset":
		return "KVStore Enterprise password reset request",
			fmt.Sprintf("A password reset was requested for your account.\n\nSingle-use reset token: %s\nExpires in: 1 hour.\n\nIf you did not request this, no action is needed.", vars["token"])
	case "org_invitation":
		return "You have been invited to a KVStore Enterprise organization",
			fmt.Sprintf("You were invited to join organization %s with role %s.\n\nInvitation token: %s", vars["org_name"], vars["role"], vars["token"])
	case "org_membership":
		return "KVStore Enterprise organization membership update",
			fmt.Sprintf("Your organization membership in %s changed: %s", vars["org_id"], vars["details"])
	case "sso_config_change":
		return "KVStore Enterprise SSO configuration changed",
			fmt.Sprintf("SSO provider %s (%s) was updated for organization %s by %s.", vars["provider"], vars["protocol"], vars["org_id"], vars["actor"])
	case "security_alert":
		return "KVStore Enterprise security alert",
			fmt.Sprintf("Security notification for organization %s:\n\n%s", vars["org_id"], vars["details"])
	case "api_key_expiration":
		return "KVStore Enterprise API key expiration notice",
			fmt.Sprintf("API key %s (%s) in organization %s expires on %s.", vars["key_name"], vars["key_prefix"], vars["org_id"], vars["expires_at"])
	default:
		if fallbackSubject == "" {
			fallbackSubject = "KVStore Enterprise Notification"
		}
		return fallbackSubject, fmt.Sprintf("Notification (%s): %s", templateName, vars["details"])
	}
}

func sanitizeSMTPError(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	if len(msg) > 220 {
		msg = msg[:220]
	}
	return msg
}
