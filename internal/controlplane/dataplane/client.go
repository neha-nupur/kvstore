package dataplane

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
	"net/http"
	"net/url"
	"strings"
	"time"

	"kvstore/internal/backup"
	"kvstore/internal/dpauth"
	"kvstore/internal/hlc"
	"kvstore/internal/httpapi"
	"kvstore/internal/mvcc"
	"kvstore/internal/raft"
	"kvstore/internal/shard"
)

const (
	defaultRequestTimeout  = 2500 * time.Millisecond
	defaultMaxResponseByte = 1 << 20 // 1 MiB
)

// Client is an SSRF-hardened HTTP client for KVStore Data Plane node and
// gateway inspection and HMAC-SHA256 authenticated cluster administration.
type Client struct {
	httpClient     *http.Client
	maxBytes       int64
	adminSecret    string
	clientAuth     *dpauth.Authority
	staticDPBearer string
}

// ClientOptions configures timeouts, response bounds, TLS verification,
// destination network policy, optional HMAC admin secret, and separate
// optional Data Plane client auth authority/token for status/metrics polling.
type ClientOptions struct {
	Timeout             time.Duration
	MaxResponseBytes    int64
	Policy              NetworkPolicy
	TLSConfig           *tls.Config
	AdminSecret         string
	ClientAuthAuthority *dpauth.Authority
	ClientAuthToken     string
}

// NewClient constructs a Data Plane HTTP client with redirects disabled,
// proxy inheritance disabled, and DNS-rebinding-safe dial validation.
func NewClient(opts ClientOptions) *Client {
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = defaultRequestTimeout
	}
	maxBytes := opts.MaxResponseBytes
	if maxBytes <= 0 {
		maxBytes = defaultMaxResponseByte
	}
	connectTimeout := timeout
	if connectTimeout > 2*time.Second {
		connectTimeout = 2 * time.Second
	}

	var tlsCfg *tls.Config
	if opts.TLSConfig != nil {
		tlsCfg = opts.TLSConfig.Clone()
		if tlsCfg.MinVersion == 0 {
			tlsCfg.MinVersion = tls.VersionTLS12
		}
	}

	tr := &http.Transport{
		Proxy:               nil, // Never inherit environment proxies that could bypass SSRF policy.
		DialContext:         safeDialContext(opts.Policy, connectTimeout),
		TLSClientConfig:     tlsCfg,
		ForceAttemptHTTP2:   false,
		MaxIdleConns:        32,
		IdleConnTimeout:     30 * time.Second,
		TLSHandshakeTimeout: connectTimeout,
	}

	hc := &http.Client{
		Transport: tr,
		Timeout:   timeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return &Client{
		httpClient:     hc,
		maxBytes:       maxBytes,
		adminSecret:    opts.AdminSecret,
		clientAuth:     opts.ClientAuthAuthority,
		staticDPBearer: strings.TrimSpace(opts.ClientAuthToken),
	}
}

func (c *Client) attachClientReadToken(req *http.Request) {
	if c.staticDPBearer != "" {
		req.Header.Set("Authorization", "Bearer "+c.staticDPBearer)
		return
	}
	if c.clientAuth != nil {
		if tok, _, _, err := c.clientAuth.Issue(dpauth.IssueInput{
			Subject: "kvcontrol-poller",
			Scopes:  []string{dpauth.ScopeStatusRead, dpauth.ScopeMetricsRead},
			TTL:     2 * time.Minute,
		}); err == nil {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	}
}

func (c *Client) getJSON(ctx context.Context, baseEndpoint, apiPath string, dst any) error {
	u, err := ValidateEndpointURL(baseEndpoint)
	if err != nil {
		return err
	}
	target := &url.URL{
		Scheme: u.Scheme,
		Host:   u.Host,
		Path:   strings.TrimRight(u.Path, "/") + apiPath,
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return fmt.Errorf("%w: build request: %v", ErrEndpointRejected, err)
	}
	req.Header.Set("Accept", "application/json")
	c.attachClientReadToken(req)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if errors.Is(err, ErrEndpointRejected) {
			return err
		}
		return fmt.Errorf("%w: %v", ErrUnreachable, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return fmt.Errorf("%w: HTTP redirects are not permitted (status %d)", ErrEndpointRejected, resp.StatusCode)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return fmt.Errorf("%w: status %d", ErrUnauthorized, resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: unexpected status %d", ErrInvalidResponse, resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, c.maxBytes+1))
	if err != nil {
		return fmt.Errorf("%w: read body: %v", ErrUnreachable, err)
	}
	if int64(len(body)) > c.maxBytes {
		return fmt.Errorf("%w: response exceeded %d bytes", ErrInvalidResponse, c.maxBytes)
	}

	if err := json.Unmarshal(body, dst); err != nil {
		return fmt.Errorf("%w: malformed JSON: %v", ErrInvalidResponse, err)
	}
	return nil
}

// FetchNodeStatus retrieves GET /api/v1/status from a kvnode HTTP endpoint.
func (c *Client) FetchNodeStatus(ctx context.Context, baseEndpoint string) (NodeStatus, error) {
	var st NodeStatus
	if err := c.getJSON(ctx, baseEndpoint, "/api/v1/status", &st); err != nil {
		return NodeStatus{}, err
	}
	if st.NodeID == 0 || strings.TrimSpace(st.Role) == "" {
		return NodeStatus{}, fmt.Errorf("%w: missing node_id or role in status response", ErrInvalidResponse)
	}
	return st, nil
}

// FetchNodeMetrics retrieves GET /api/v1/metrics.json from a kvnode HTTP endpoint.
func (c *Client) FetchNodeMetrics(ctx context.Context, baseEndpoint string) (MetricsSnapshot, error) {
	var snap MetricsSnapshot
	if err := c.getJSON(ctx, baseEndpoint, "/api/v1/metrics.json", &snap); err != nil {
		return MetricsSnapshot{}, err
	}
	return snap, nil
}

// FetchGatewayStatus retrieves GET /api/v1/status from a kvgateway HTTP endpoint.
func (c *Client) FetchGatewayStatus(ctx context.Context, baseEndpoint string) (GatewayStatus, error) {
	var gs GatewayStatus
	if err := c.getJSON(ctx, baseEndpoint, "/api/v1/status", &gs); err != nil {
		return GatewayStatus{}, err
	}
	return gs, nil
}

func randomHexNonce() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func (c *Client) doSignedAdmin(ctx context.Context, baseEndpoint, method, apiPath, opID string, reqBody any) (AdminClusterResult, error) {
	var out AdminClusterResult
	if err := c.doSignedAdminJSON(ctx, baseEndpoint, method, apiPath, opID, reqBody, c.maxBytes, &out); err != nil {
		return AdminClusterResult{}, err
	}
	return out, nil
}

func (c *Client) doSignedAdminJSON(ctx context.Context, baseEndpoint, method, apiPath, opID string, reqBody any, maxBytes int64, dst any) error {
	if c.adminSecret == "" {
		return fmt.Errorf("%w: data plane admin secret is not configured", ErrUnauthorized)
	}
	if maxBytes <= 0 {
		maxBytes = c.maxBytes
	}
	u, err := ValidateEndpointURL(baseEndpoint)
	if err != nil {
		return err
	}
	target := &url.URL{
		Scheme: u.Scheme,
		Host:   u.Host,
		Path:   strings.TrimRight(u.Path, "/") + apiPath,
	}

	var bodyBytes []byte
	if reqBody != nil {
		bodyBytes, err = json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("dataplane: marshal admin body: %w", err)
		}
	}

	var bodyReader io.Reader
	if len(bodyBytes) > 0 {
		bodyReader = bytes.NewReader(bodyBytes)
	}
	req, err := http.NewRequestWithContext(ctx, method, target.String(), bodyReader)
	if err != nil {
		return fmt.Errorf("%w: build request: %v", ErrEndpointRejected, err)
	}
	req.Header.Set("Accept", "application/json")
	if len(bodyBytes) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	if opID != "" {
		req.Header.Set("X-KV-Operation-ID", opID)
	}
	nonce, err := randomHexNonce()
	if err != nil {
		return fmt.Errorf("dataplane: generate nonce: %w", err)
	}
	if err := httpapi.SignAdminRequest(req, c.adminSecret, bodyBytes, time.Now().UTC(), nonce); err != nil {
		return fmt.Errorf("%w: signing request failed", ErrUnauthorized)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if errors.Is(err, ErrEndpointRejected) {
			return err
		}
		return fmt.Errorf("%w: %v", ErrUnreachable, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return fmt.Errorf("%w: HTTP redirects are not permitted (status %d)", ErrEndpointRejected, resp.StatusCode)
	}
	rawResp, readErr := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if readErr != nil {
		return fmt.Errorf("%w: read body: %v", ErrUnreachable, readErr)
	}
	if int64(len(rawResp)) > maxBytes {
		return fmt.Errorf("%w: response exceeded %d bytes", ErrInvalidResponse, maxBytes)
	}

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return fmt.Errorf("%w: status %d", ErrUnauthorized, resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		var errEnv struct {
			Error string `json:"error"`
		}
		msg := fmt.Sprintf("status %d", resp.StatusCode)
		if json.Unmarshal(rawResp, &errEnv) == nil && errEnv.Error != "" {
			msg = fmt.Sprintf("status %d: %s", resp.StatusCode, errEnv.Error)
		}
		if resp.StatusCode == http.StatusGatewayTimeout || resp.StatusCode == http.StatusServiceUnavailable {
			return fmt.Errorf("%w: %s", ErrUnreachable, msg)
		}
		return fmt.Errorf("%w: %s", ErrInvalidResponse, msg)
	}

	if dst != nil {
		if err := json.Unmarshal(rawResp, dst); err != nil {
			return fmt.Errorf("%w: malformed JSON: %v", ErrInvalidResponse, err)
		}
	}
	return nil
}

// AddLearner calls POST /api/v1/cluster/members/learners with HMAC authentication.
func (c *Client) AddLearner(ctx context.Context, baseEndpoint, opID string, nodeID uint64, addr string) (AdminClusterResult, error) {
	return c.doSignedAdmin(ctx, baseEndpoint, http.MethodPost, "/api/v1/cluster/members/learners", opID, map[string]any{
		"node_id": nodeID,
		"addr":    addr,
	})
}

// PromoteLearner calls POST /api/v1/cluster/members/learners/{nodeId}/promote with HMAC authentication.
func (c *Client) PromoteLearner(ctx context.Context, baseEndpoint, opID string, nodeID uint64) (AdminClusterResult, error) {
	return c.doSignedAdmin(ctx, baseEndpoint, http.MethodPost, fmt.Sprintf("/api/v1/cluster/members/learners/%d/promote", nodeID), opID, nil)
}

// RemoveMember calls DELETE /api/v1/cluster/members/{nodeId} with HMAC authentication.
func (c *Client) RemoveMember(ctx context.Context, baseEndpoint, opID string, nodeID uint64) (AdminClusterResult, error) {
	return c.doSignedAdmin(ctx, baseEndpoint, http.MethodDelete, fmt.Sprintf("/api/v1/cluster/members/%d", nodeID), opID, nil)
}

// TransferLeadership calls POST /api/v1/cluster/leadership/transfer with HMAC authentication.
func (c *Client) TransferLeadership(ctx context.Context, baseEndpoint, opID string, target uint64) (AdminClusterResult, error) {
	return c.doSignedAdmin(ctx, baseEndpoint, http.MethodPost, "/api/v1/cluster/leadership/transfer", opID, map[string]any{
		"target": target,
	})
}

// DrainMember calls POST /api/v1/cluster/members/{nodeId}/drain with HMAC authentication.
func (c *Client) DrainMember(ctx context.Context, baseEndpoint, opID string, nodeID, transferTo uint64) (AdminClusterResult, error) {
	var body any
	if transferTo > 0 {
		body = map[string]any{"transfer_to": transferTo}
	} else {
		body = map[string]any{}
	}
	return c.doSignedAdmin(ctx, baseEndpoint, http.MethodPost, fmt.Sprintf("/api/v1/cluster/members/%d/drain", nodeID), opID, body)
}

// PushRevocation propagates a revoked Data Plane client credential jti to a node/gateway
// using the administrative HMAC channel.
func (c *Client) PushRevocation(ctx context.Context, baseEndpoint, jti string, expiresAt time.Time) error {
	_, err := c.doSignedAdmin(ctx, baseEndpoint, http.MethodPost, "/api/v1/cluster/revocations", "", map[string]any{
		"jti":        jti,
		"expires_at": expiresAt.UTC().Format(time.RFC3339),
	})
	return err
}

// TriggerSnapshot calls POST /api/v1/cluster/snapshots with HMAC authentication.
func (c *Client) TriggerSnapshot(ctx context.Context, baseEndpoint, opID string) (SnapshotActionResult, error) {
	var out SnapshotActionResult
	if err := c.doSignedAdminJSON(ctx, baseEndpoint, http.MethodPost, "/api/v1/cluster/snapshots", opID, nil, c.maxBytes, &out); err != nil {
		return SnapshotActionResult{}, err
	}
	return out, nil
}

// GetSnapshotCatalog calls GET /api/v1/cluster/snapshots with HMAC authentication.
func (c *Client) GetSnapshotCatalog(ctx context.Context, baseEndpoint string) (SnapshotListResult, error) {
	var out SnapshotListResult
	if err := c.doSignedAdminJSON(ctx, baseEndpoint, http.MethodGet, "/api/v1/cluster/snapshots", "", nil, c.maxBytes, &out); err != nil {
		return SnapshotListResult{}, err
	}
	return out, nil
}

// ExportBackupState captures a crash-consistent snapshot + WAL ExportBundle over HMAC.
func (c *Client) ExportBackupState(ctx context.Context, baseEndpoint, opID, clusterID, orgID, shardID string) (backup.ExportBundle, error) {
	limit := c.maxBytes
	if limit < 64<<20 {
		limit = 64 << 20
	}
	var out BackupExportResult
	if err := c.doSignedAdminJSON(ctx, baseEndpoint, http.MethodPost, "/api/v1/cluster/backup/export", opID, map[string]any{
		"cluster_id": clusterID,
		"org_id":     orgID,
		"shard_id":   shardID,
	}, limit, &out); err != nil {
		return backup.ExportBundle{}, err
	}
	return out.Bundle, nil
}

// ExportWALAfter fetches committed Raft WAL entries strictly after afterIndex.
func (c *Client) ExportWALAfter(ctx context.Context, baseEndpoint, opID string, afterIndex uint64) (WALExportResult, error) {
	limit := c.maxBytes
	if limit < 64<<20 {
		limit = 64 << 20
	}
	var out WALExportResult
	if err := c.doSignedAdminJSON(ctx, baseEndpoint, http.MethodPost, "/api/v1/cluster/wal/export", opID, map[string]any{
		"after_index": afterIndex,
	}, limit, &out); err != nil {
		return WALExportResult{}, err
	}
	return out, nil
}

// ExportCoordinatorWAL fetches the 2PC coordinator WAL from a kvgateway HTTP endpoint.
func (c *Client) ExportCoordinatorWAL(ctx context.Context, baseEndpoint string) ([]byte, error) {
	limit := c.maxBytes
	if limit < 16<<20 {
		limit = 16 << 20
	}
	var out CoordinatorWALResult
	if err := c.doSignedAdminJSON(ctx, baseEndpoint, http.MethodGet, "/api/v1/cluster/coordinator-wal", "", nil, limit, &out); err != nil {
		return nil, err
	}
	return out.CoordinatorWAL, nil
}

// ExportShardPartition captures a linearizable MVCC + intent snapshot matching spec.
func (c *Client) ExportShardPartition(ctx context.Context, baseEndpoint, opID string, spec shard.PartitionSpec) (PartitionExportResult, error) {
	limit := c.maxBytes
	if limit < 64<<20 {
		limit = 64 << 20
	}
	var out PartitionExportResult
	if err := c.doSignedAdminJSON(ctx, baseEndpoint, http.MethodPost, "/api/v1/cluster/shard/export", opID, map[string]any{"spec": spec}, limit, &out); err != nil {
		return PartitionExportResult{}, err
	}
	return out, nil
}

// ImportShardPartition commits migrated key versions and intents onto destination Raft.
func (c *Client) ImportShardPartition(ctx context.Context, baseEndpoint, opID string, keys []mvcc.PartitionKeyData, intents []mvcc.Intent, applied map[uint64]hlc.Timestamp) (PartitionImportResult, error) {
	var out PartitionImportResult
	if err := c.doSignedAdminJSON(ctx, baseEndpoint, http.MethodPost, "/api/v1/cluster/shard/import", opID, map[string]any{
		"keys":         keys,
		"intents":      intents,
		"applied_txns": applied,
	}, c.maxBytes, &out); err != nil {
		return PartitionImportResult{}, err
	}
	return out, nil
}

// ReplayShardWALDelta replays committed WAL entries matching spec onto destination Raft.
func (c *Client) ReplayShardWALDelta(ctx context.Context, baseEndpoint, opID string, spec shard.PartitionSpec, entries []raft.LogEntry) (PartitionReplayResult, error) {
	var out PartitionReplayResult
	if err := c.doSignedAdminJSON(ctx, baseEndpoint, http.MethodPost, "/api/v1/cluster/shard/replay", opID, map[string]any{
		"spec":    spec,
		"entries": entries,
	}, c.maxBytes, &out); err != nil {
		return PartitionReplayResult{}, err
	}
	return out, nil
}

// FenceShardPartition commits a durable partition write-fence on source Raft.
func (c *Client) FenceShardPartition(ctx context.Context, baseEndpoint, opID, migrationID string, spec shard.PartitionSpec) (PartitionFenceResult, error) {
	var out PartitionFenceResult
	if err := c.doSignedAdminJSON(ctx, baseEndpoint, http.MethodPost, "/api/v1/cluster/shard/fence", opID, map[string]any{
		"migration_id": migrationID,
		"spec":         spec,
	}, c.maxBytes, &out); err != nil {
		return PartitionFenceResult{}, err
	}
	return out, nil
}

// VerifyShardPartition reads linearizable live key count, pending intents, and SHA-256 digest.
func (c *Client) VerifyShardPartition(ctx context.Context, baseEndpoint, opID string, spec shard.PartitionSpec) (PartitionVerifyResult, error) {
	var out PartitionVerifyResult
	if err := c.doSignedAdminJSON(ctx, baseEndpoint, http.MethodPost, "/api/v1/cluster/shard/verify", opID, map[string]any{
		"spec": spec,
	}, c.maxBytes, &out); err != nil {
		return PartitionVerifyResult{}, err
	}
	return out, nil
}

// PurgeShardPartition removes obsolete keys after cutover verification while keeping fences intact.
func (c *Client) PurgeShardPartition(ctx context.Context, baseEndpoint, opID string, spec shard.PartitionSpec) (PartitionPurgeResult, error) {
	var out PartitionPurgeResult
	if err := c.doSignedAdminJSON(ctx, baseEndpoint, http.MethodPost, "/api/v1/cluster/shard/purge", opID, map[string]any{
		"spec": spec,
	}, c.maxBytes, &out); err != nil {
		return PartitionPurgeResult{}, err
	}
	return out, nil
}

// ReloadGatewayTopology pushes a versioned shard topology snapshot to kvgateway over HMAC.
func (c *Client) ReloadGatewayTopology(ctx context.Context, baseEndpoint, opID string, topo shard.TopologySnapshot) (GatewayTopologyReloadResult, error) {
	var out GatewayTopologyReloadResult
	if err := c.doSignedAdminJSON(ctx, baseEndpoint, http.MethodPost, "/api/v1/cluster/topology/reload", opID, topo, c.maxBytes, &out); err != nil {
		return GatewayTopologyReloadResult{}, err
	}
	return out, nil
}

// GetGatewayPendingTxns inspects unresolved cross-shard 2PC coordinator entries.
func (c *Client) GetGatewayPendingTxns(ctx context.Context, baseEndpoint string) (GatewayPendingTxnsResult, error) {
	var out GatewayPendingTxnsResult
	if err := c.doSignedAdminJSON(ctx, baseEndpoint, http.MethodGet, "/api/v1/cluster/xtxn/pending", "", nil, c.maxBytes, &out); err != nil {
		return GatewayPendingTxnsResult{}, err
	}
	return out, nil
}

// RawResponse captures a bounded Data Plane JSON response alongside its HTTP status
// and key response headers so Control Plane handlers preserve structured Data Plane errors.
type RawResponse struct {
	StatusCode      int
	TopologyVersion string
	ContentType     string
	Body            []byte
}

func (c *Client) attachExplorerScopeToken(req *http.Request, orgID, clusterID, scope string) {
	if c.staticDPBearer != "" {
		req.Header.Set("Authorization", "Bearer "+c.staticDPBearer)
		return
	}
	if c.clientAuth != nil && scope != "" {
		if tok, _, _, err := c.clientAuth.Issue(dpauth.IssueInput{
			Subject:   "kvcontrol-explorer",
			OrgID:     orgID,
			ClusterID: clusterID,
			Scopes:    []string{scope},
			TTL:       1 * time.Minute,
		}); err == nil {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	}
}

// FetchExplorerRaw executes an SSRF-validated, redirect-disabled, bounded GET
// request to a Data Plane /api/v1/data/* endpoint with a tenant/cluster-scoped credential.
func (c *Client) FetchExplorerRaw(ctx context.Context, baseEndpoint, apiPath, rawQuery, orgID, clusterID, dpScope, clientTopoVer string, maxBytes int64) (RawResponse, error) {
	u, err := ValidateEndpointURL(baseEndpoint)
	if err != nil {
		return RawResponse{}, err
	}
	if maxBytes <= 0 {
		maxBytes = c.maxBytes
	}
	target := &url.URL{
		Scheme:   u.Scheme,
		Host:     u.Host,
		Path:     strings.TrimRight(u.Path, "/") + apiPath,
		RawQuery: rawQuery,
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return RawResponse{}, fmt.Errorf("%w: build request: %v", ErrEndpointRejected, err)
	}
	req.Header.Set("Accept", "application/json, application/x-ndjson")
	if strings.TrimSpace(clientTopoVer) != "" {
		req.Header.Set("X-KV-Topology-Version", strings.TrimSpace(clientTopoVer))
	}
	c.attachExplorerScopeToken(req, orgID, clusterID, dpScope)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if errors.Is(err, ErrEndpointRejected) {
			return RawResponse{}, err
		}
		return RawResponse{}, fmt.Errorf("%w: %v", ErrUnreachable, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return RawResponse{}, fmt.Errorf("%w: HTTP redirects are not permitted (status %d)", ErrEndpointRejected, resp.StatusCode)
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if readErr != nil {
		return RawResponse{}, fmt.Errorf("%w: read body: %v", ErrUnreachable, readErr)
	}
	if int64(len(body)) > maxBytes {
		return RawResponse{}, fmt.Errorf("%w: response exceeded %d bytes", ErrInvalidResponse, maxBytes)
	}
	return RawResponse{
		StatusCode:      resp.StatusCode,
		TopologyVersion: resp.Header.Get("X-KV-Topology-Version"),
		ContentType:     resp.Header.Get("Content-Type"),
		Body:            body,
	}, nil
}
