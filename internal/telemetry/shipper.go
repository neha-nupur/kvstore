package telemetry

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"kvstore/internal/dpauth"
	"kvstore/internal/metrics"
)

// ShipperConfig controls non-blocking bounded asynchronous telemetry delivery.
type ShipperConfig struct {
	EndpointURL     string
	OrgID           string
	ClusterID       string
	SenderID        string
	SenderRole      string
	NodeID          uint64
	ShardID         string
	AuthAuthority   *dpauth.Authority // Mints short-lived telemetry:write credentials (never AdminSecret!)
	StaticToken     string
	HTTPClient      *http.Client
	TLSConfig       *tls.Config
	CollectInterval time.Duration
	QueueSize       int
	RetryLimit      int
	DeliveryTimeout time.Duration
	SpoolDir        string
	MaxSpoolBytes   int64
	Metrics         *metrics.Registry
	Sampler         func(now time.Time) []Sample
}

// Shipper asynchronously collects, buffers, spools (bounded), and delivers telemetry
// batches without ever blocking Data Plane reads/writes or Raft consensus.
type Shipper struct {
	cfg     ShipperConfig
	client  *http.Client
	queue   chan Envelope
	seq     atomic.Uint64
	spoolMu sync.Mutex

	mu      sync.Mutex
	started bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

func NewShipper(cfg ShipperConfig) *Shipper {
	if cfg.CollectInterval <= 0 {
		cfg.CollectInterval = 10 * time.Second
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 64
	}
	if cfg.RetryLimit <= 0 {
		cfg.RetryLimit = 3
	}
	if cfg.DeliveryTimeout <= 0 {
		cfg.DeliveryTimeout = 3 * time.Second
	}
	if cfg.MaxSpoolBytes <= 0 {
		cfg.MaxSpoolBytes = 4 << 20 // 4 MiB default bounded local spool
	}
	hc := cfg.HTTPClient
	if hc == nil {
		tr := &http.Transport{}
		if cfg.TLSConfig != nil {
			tr.TLSClientConfig = cfg.TLSConfig.Clone()
		}
		hc = &http.Client{
			Timeout:   cfg.DeliveryTimeout,
			Transport: tr,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	return &Shipper{
		cfg:    cfg,
		client: hc,
		queue:  make(chan Envelope, cfg.QueueSize),
	}
}

// Start launches the non-blocking collector + sender loops.
func (s *Shipper) Start(parent context.Context) {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(parent)
	s.cancel = cancel
	s.started = true
	s.mu.Unlock()

	if s.cfg.SpoolDir != "" {
		_ = os.MkdirAll(s.cfg.SpoolDir, 0o750)
	}

	s.wg.Add(2)
	go s.senderLoop(ctx)
	go s.collectLoop(ctx)
}

func (s *Shipper) Stop() {
	s.mu.Lock()
	cancel := s.cancel
	started := s.started
	s.started = false
	s.mu.Unlock()
	if started && cancel != nil {
		cancel()
		s.wg.Wait()
	}
}

func (s *Shipper) CollectAndEnqueue() {
	if s.cfg.Sampler == nil {
		return
	}
	now := time.Now().UTC()
	samples := s.cfg.Sampler(now)
	if len(samples) == 0 {
		return
	}
	env := Envelope{
		SchemaVersion:     SchemaVersionV1,
		OrgID:             s.cfg.OrgID,
		ClusterID:         s.cfg.ClusterID,
		SenderID:          s.cfg.SenderID,
		SenderRole:        s.cfg.SenderRole,
		NodeID:            s.cfg.NodeID,
		ShardID:           s.cfg.ShardID,
		BatchID:           newBatchID(),
		Sequence:          s.seq.Add(1),
		SentAtUnixNs:      now.UnixNano(),
		CollectedAtUnixNs: now.UnixNano(),
		Samples:           samples,
	}
	s.Enqueue(env)
}

// Enqueue attempts non-blocking queue admission. If full, it drops the oldest entry
// or spills safely into the bounded disk spool, tracking dropped counts on Registry.
func (s *Shipper) Enqueue(env Envelope) {
	select {
	case s.queue <- env:
		if s.cfg.Metrics != nil {
			s.cfg.Metrics.Gauge("telemetry_queue_depth").Set(float64(len(s.queue)))
		}
	default:
		// Queue full: try persisting to bounded spool first; if spool disabled or overflows, drop cleanly.
		if s.cfg.SpoolDir != "" && s.writeSpool(env) == nil {
			return
		}
		// Make room by dropping oldest entry non-blockingly so fresh metrics stay available.
		select {
		case dropped := <-s.queue:
			if s.cfg.Metrics != nil {
				s.cfg.Metrics.Counter("telemetry_dropped_batches_total").Inc()
				s.cfg.Metrics.Counter("telemetry_dropped_samples_total").Add(uint64(len(dropped.Samples)))
			}
			select {
			case s.queue <- env:
			default:
			}
		default:
		}
		if s.cfg.Metrics != nil {
			s.cfg.Metrics.Gauge("telemetry_queue_depth").Set(float64(len(s.queue)))
		}
	}
}

func (s *Shipper) collectLoop(ctx context.Context) {
	defer s.wg.Done()
	s.CollectAndEnqueue()
	ticker := time.NewTicker(s.cfg.CollectInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.CollectAndEnqueue()
		}
	}
}

func (s *Shipper) senderLoop(ctx context.Context) {
	defer s.wg.Done()
	// Drain any previously spooled files after restart first (best-effort, non-blocking).
	s.drainSpool(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case env := <-s.queue:
			if s.cfg.Metrics != nil {
				s.cfg.Metrics.Gauge("telemetry_queue_depth").Set(float64(len(s.queue)))
			}
			if err := s.deliverWithRetry(ctx, env); err != nil {
				if s.cfg.Metrics != nil {
					s.cfg.Metrics.Counter("telemetry_delivery_failures_total").Inc()
				}
				if s.cfg.SpoolDir != "" {
					if serr := s.writeSpool(env); serr != nil && s.cfg.Metrics != nil {
						s.cfg.Metrics.Counter("telemetry_dropped_batches_total").Inc()
						s.cfg.Metrics.Counter("telemetry_dropped_samples_total").Add(uint64(len(env.Samples)))
					}
				} else if s.cfg.Metrics != nil {
					s.cfg.Metrics.Counter("telemetry_dropped_batches_total").Inc()
					s.cfg.Metrics.Counter("telemetry_dropped_samples_total").Add(uint64(len(env.Samples)))
				}
			} else {
				s.drainSpool(ctx)
			}
		}
	}
}

func (s *Shipper) deliverWithRetry(ctx context.Context, env Envelope) error {
	env.SentAtUnixNs = time.Now().UTC().UnixNano()
	raw, err := json.Marshal(env)
	if err != nil {
		return err
	}
	if len(raw) > MaxBatchBytes {
		return ErrBatchTooLarge
	}

	var lastErr error
	for attempt := 0; attempt < s.cfg.RetryLimit; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := s.sendOnce(ctx, raw); err == nil {
			if s.cfg.Metrics != nil {
				s.cfg.Metrics.Counter("telemetry_batches_delivered_total").Inc()
				s.cfg.Metrics.Counter("telemetry_samples_delivered_total").Add(uint64(len(env.Samples)))
			}
			return nil
		} else {
			lastErr = err
		}
		if attempt+1 < s.cfg.RetryLimit {
			backoff := time.Duration(100*(1<<attempt)) * time.Millisecond
			if backoff > 2*time.Second {
				backoff = 2 * time.Second
			}
			jitter := randJitter(backoff / 3)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff + jitter):
			}
		}
	}
	return lastErr
}

func (s *Shipper) sendOnce(ctx context.Context, raw []byte) error {
	dCtx, cancel := context.WithTimeout(ctx, s.cfg.DeliveryTimeout)
	defer cancel()
	url := strings.TrimRight(s.cfg.EndpointURL, "/")
	if !strings.HasSuffix(url, "/api/v2/telemetry/ingest") {
		url += "/api/v2/telemetry/ingest"
	}
	req, err := http.NewRequestWithContext(dCtx, http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	tok, err := s.bearerToken()
	if err != nil {
		return err
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 8192))
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return errors.New("telemetry: unexpected HTTP redirect rejected")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("telemetry: ingest returned status %d", resp.StatusCode)
	}
	return nil
}

func (s *Shipper) bearerToken() (string, error) {
	if s.cfg.AuthAuthority != nil {
		tok, _, _, err := s.cfg.AuthAuthority.Issue(dpauth.IssueInput{
			Subject:   s.cfg.SenderID,
			OrgID:     s.cfg.OrgID,
			ClusterID: s.cfg.ClusterID,
			Scopes:    []string{dpauth.ScopeTelemetryWrite},
			TTL:       2 * time.Minute,
		})
		return tok, err
	}
	return strings.TrimSpace(s.cfg.StaticToken), nil
}

func (s *Shipper) writeSpool(env Envelope) error {
	if s.cfg.SpoolDir == "" {
		return errors.New("spool disabled")
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return err
	}
	s.spoolMu.Lock()
	defer s.spoolMu.Unlock()

	if err := os.MkdirAll(s.cfg.SpoolDir, 0o750); err != nil {
		return err
	}
	// Evict oldest spool files until under MaxSpoolBytes so local disk stays strictly bounded.
	files, totalBytes := s.listSpoolFilesLocked()
	for len(files) > 0 && totalBytes+int64(len(raw)) > s.cfg.MaxSpoolBytes {
		_ = os.Remove(files[0].path)
		totalBytes -= files[0].size
		files = files[1:]
		if s.cfg.Metrics != nil {
			s.cfg.Metrics.Counter("telemetry_dropped_batches_total").Inc()
		}
	}
	name := fmt.Sprintf("%020d-%s.json", env.Sequence, env.BatchID)
	return os.WriteFile(filepath.Join(s.cfg.SpoolDir, name), raw, 0o600)
}

func (s *Shipper) drainSpool(ctx context.Context) {
	if s.cfg.SpoolDir == "" {
		return
	}
	s.spoolMu.Lock()
	files, _ := s.listSpoolFilesLocked()
	s.spoolMu.Unlock()
	for _, f := range files {
		if ctx.Err() != nil {
			return
		}
		raw, err := os.ReadFile(f.path)
		if err != nil {
			continue
		}
		var env Envelope
		if err := json.Unmarshal(raw, &env); err != nil {
			_ = os.Remove(f.path)
			continue
		}
		if err := s.deliverWithRetry(ctx, env); err != nil {
			return // Keep remainder spooled for next recovery attempt.
		}
		_ = os.Remove(f.path)
	}
}

type spoolFile struct {
	path string
	size int64
}

func (s *Shipper) listSpoolFilesLocked() ([]spoolFile, int64) {
	entries, err := os.ReadDir(s.cfg.SpoolDir)
	if err != nil {
		return nil, 0
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".json") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	var out []spoolFile
	var total int64
	for _, n := range names {
		p := filepath.Join(s.cfg.SpoolDir, n)
		if fi, err := os.Stat(p); err == nil {
			out = append(out, spoolFile{path: p, size: fi.Size()})
			total += fi.Size()
		}
	}
	return out, total
}

func newBatchID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "bat_" + hex.EncodeToString(b[:])
}

func randJitter(max time.Duration) time.Duration {
	if max <= 0 {
		return 0
	}
	n, err := rand.Int(rand.Reader, big.NewInt(int64(max)))
	if err != nil {
		return 0
	}
	return time.Duration(n.Int64())
}
