package sharding

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
	"kvstore/internal/hlc"
	"kvstore/internal/mvcc"
	"kvstore/internal/raft"
	"kvstore/internal/shard"
)

// DataPlaneShardingClient captures every Data Plane and Gateway operation used
// by the live rebalancing engine. *dataplane.Client satisfies this directly.
type DataPlaneShardingClient interface {
	FetchNodeStatus(ctx context.Context, baseEndpoint string) (dataplane.NodeStatus, error)
	ExportShardPartition(ctx context.Context, baseEndpoint, opID string, spec shard.PartitionSpec) (dataplane.PartitionExportResult, error)
	ImportShardPartition(ctx context.Context, baseEndpoint, opID string, keys []mvcc.PartitionKeyData, intents []mvcc.Intent, applied map[uint64]hlc.Timestamp) (dataplane.PartitionImportResult, error)
	ExportWALAfter(ctx context.Context, baseEndpoint, opID string, afterIndex uint64) (dataplane.WALExportResult, error)
	ReplayShardWALDelta(ctx context.Context, baseEndpoint, opID string, spec shard.PartitionSpec, entries []raft.LogEntry) (dataplane.PartitionReplayResult, error)
	FenceShardPartition(ctx context.Context, baseEndpoint, opID, migrationID string, spec shard.PartitionSpec) (dataplane.PartitionFenceResult, error)
	VerifyShardPartition(ctx context.Context, baseEndpoint, opID string, spec shard.PartitionSpec) (dataplane.PartitionVerifyResult, error)
	PurgeShardPartition(ctx context.Context, baseEndpoint, opID string, spec shard.PartitionSpec) (dataplane.PartitionPurgeResult, error)
	ReloadGatewayTopology(ctx context.Context, baseEndpoint, opID string, topo shard.TopologySnapshot) (dataplane.GatewayTopologyReloadResult, error)
	GetGatewayPendingTxns(ctx context.Context, baseEndpoint string) (dataplane.GatewayPendingTxnsResult, error)
}

type RebalanceRequest struct {
	SourceShardID     string `json:"source_shard_id"`
	TargetShardID     string `json:"target_shard_id"`
	Strategy          string `json:"strategy,omitempty"` // "range" | "hrw"
	KeyRangeStart     string `json:"key_range_start,omitempty"`
	KeyRangeEnd       string `json:"key_range_end,omitempty"`
	CleanupSource     bool   `json:"cleanup_source,omitempty"`
	OperatorConfirmed bool   `json:"operator_confirmed"`
	IdempotencyKey    string `json:"idempotency_key,omitempty"`
}

type DryRunResult struct {
	ClusterID         string              `json:"cluster_id"`
	Feasible          bool                `json:"feasible"`
	SourceShard       string              `json:"source_shard"`
	TargetShard       string              `json:"target_shard"`
	Strategy          string              `json:"strategy"`
	Spec              shard.PartitionSpec `json:"spec"`
	TopologyVersion   uint64              `json:"topology_version"`
	SourceLiveKeys    int                 `json:"source_live_keys"`
	SourcePending2PC  int                 `json:"source_pending_2pc"`
	GatewayPending2PC int                 `json:"gateway_pending_2pc"`
	BlockedReason     string              `json:"blocked_reason,omitempty"`
	Warnings          []string            `json:"warnings,omitempty"`
	PlannedSteps      []string            `json:"planned_steps"`
}

type ObservabilitySummary struct {
	ClusterID           string          `json:"cluster_id"`
	TopologyVersion     uint64          `json:"topology_version"`
	Strategy            string          `json:"strategy"`
	TotalShards         int             `json:"total_shards"`
	ActiveShards        int             `json:"active_shards"`
	MigratingShards     int             `json:"migrating_shards"`
	DegradedShards      int             `json:"degraded_shards"`
	ActiveMigrations    int             `json:"active_migrations"`
	BlockedMigrations   int             `json:"blocked_migrations"`
	CompletedMigrations int             `json:"completed_migrations"`
	FailedMigrations    int             `json:"failed_migrations"`
	ActiveReservations  int             `json:"active_reservations"`
	BytesTransferred    int64           `json:"bytes_transferred"`
	RecordsTransferred  int64           `json:"records_transferred"`
	Imbalance           ImbalanceReport `json:"imbalance"`
	Alerts              []string        `json:"alerts,omitempty"`
}

type ServiceOptions struct {
	WorkerID       string
	LeaseTTL       time.Duration
	TxnWaitTimeout time.Duration
	VerifyTimeout  time.Duration
	DisableAsync   bool
	Logger         *slog.Logger
}

type Service struct {
	clusters repository.ClusterRepository
	sharding repository.ShardingRepository
	audit    repository.SecurityRepository
	dp       DataPlaneShardingClient
	planner  *Planner

	workerID       string
	leaseTTL       time.Duration
	txnWaitTimeout time.Duration
	verifyTimeout  time.Duration
	disableAsync   bool
	logger         *slog.Logger

	mu         sync.Mutex
	stopped    bool
	activeCanc map[string]context.CancelFunc
	wg         sync.WaitGroup
}

func NewService(
	clusters repository.ClusterRepository,
	sharding repository.ShardingRepository,
	audit repository.SecurityRepository,
	dp DataPlaneShardingClient,
	opts ServiceOptions,
) *Service {
	workerID := strings.TrimSpace(opts.WorkerID)
	if workerID == "" {
		workerID = fmt.Sprintf("cp-shard-%d", time.Now().UTC().UnixNano())
	}
	leaseTTL := opts.LeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = 30 * time.Second
	}
	txnWait := opts.TxnWaitTimeout
	if txnWait <= 0 {
		txnWait = 5 * time.Second
	}
	verTimeout := opts.VerifyTimeout
	if verTimeout <= 0 {
		verTimeout = 10 * time.Second
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Service{
		clusters:       clusters,
		sharding:       sharding,
		audit:          audit,
		dp:             dp,
		planner:        NewPlanner(clusters, sharding, dp),
		workerID:       workerID,
		leaseTTL:       leaseTTL,
		txnWaitTimeout: txnWait,
		verifyTimeout:  verTimeout,
		disableAsync:   opts.DisableAsync,
		logger:         logger,
		activeCanc:     make(map[string]context.CancelFunc),
	}
}

func (s *Service) Planner() *Planner { return s.planner }

func newMigID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "mig_" + hex.EncodeToString(b[:])
}

func canonicalMigHash(v any) string {
	raw, _ := json.Marshal(v)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (s *Service) emitAudit(ctx context.Context, orgID, evType, resType, resID, outcome string, meta any) {
	if s.audit == nil {
		return
	}
	var userID, keyID string
	if sc, ok := tenancy.FromContext(ctx); ok {
		userID = sc.ActorUserID
		keyID = sc.ActorAPIKeyID
	}
	raw, _ := json.Marshal(meta)
	_ = s.audit.AppendAuditEvent(context.Background(), repository.AuditEvent{
		OrgID:         orgID,
		ActorUserID:   userID,
		ActorAPIKeyID: keyID,
		EventType:     evType,
		ResourceType:  resType,
		ResourceID:    resID,
		Outcome:       outcome,
		MetadataJSON:  string(raw),
	})
}

func (s *Service) Stop() {
	s.mu.Lock()
	s.stopped = true
	for _, cancel := range s.activeCanc {
		cancel()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

// UpsertShard creates or updates shard metadata, enforces valid lifecycle state
// transitions, and records an immutable ownership event.
func (s *Service) UpsertShard(ctx context.Context, orgID, clusterID string, in repository.UpsertShardInput) (repository.ShardRecord, error) {
	in.OrgID = orgID
	in.ClusterID = clusterID
	rec, err := s.sharding.UpsertShard(ctx, in)
	if err != nil {
		return repository.ShardRecord{}, err
	}
	_ = s.sharding.RecordOwnershipEvent(ctx, repository.ShardOwnershipEvent{
		OrgID:           orgID,
		ClusterID:       clusterID,
		ShardID:         rec.ShardID,
		KeyRangeStart:   rec.KeyRangeStart,
		KeyRangeEnd:     rec.KeyRangeEnd,
		OwnerEpoch:      rec.OwnerEpoch,
		TopologyVersion: rec.TopologyVersion,
		EventKind:       "shard_upserted",
		DetailsJSON:     fmt.Sprintf(`{"state":%q}`, rec.State),
	})
	s.emitAudit(ctx, orgID, "shard.upsert", "shard", rec.ShardID, "success", map[string]any{"cluster_id": clusterID, "state": rec.State})
	return rec, nil
}

// PublishTopology atomically increments/stores a validated versioned topology
// snapshot and pushes it to kvgateway when gateway_url is configured.
func (s *Service) PublishTopology(ctx context.Context, orgID, clusterID string, snap shard.TopologySnapshot) (shard.TopologySnapshot, error) {
	snap.ClusterID = clusterID
	var actor string
	if sc, ok := tenancy.FromContext(ctx); ok {
		actor = sc.ActorUserID
		if actor == "" {
			actor = sc.ActorAPIKeyID
		}
	}
	pub, err := s.sharding.PublishTopology(ctx, orgID, clusterID, snap, actor)
	if err != nil {
		return shard.TopologySnapshot{}, err
	}
	for _, sd := range pub.Shards {
		_, _ = s.sharding.UpsertShard(ctx, repository.UpsertShardInput{
			OrgID:           orgID,
			ClusterID:       clusterID,
			ShardID:         string(sd.ID),
			RaftGroup:       sd.RaftGroup,
			KeyRangeStart:   sd.KeyRange.StartKey,
			KeyRangeEnd:     sd.KeyRange.EndKey,
			State:           sd.State,
			OwnerEpoch:      sd.OwnerEpoch,
			TopologyVersion: pub.Version,
			TCPAddrs:        sd.TCPAddrs,
			HTTPAddrs:       sd.HTTPAddrs,
		})
	}
	cl, err := s.clusters.GetCluster(ctx, orgID, clusterID)
	if err == nil && strings.TrimSpace(cl.GatewayURL) != "" && s.dp != nil {
		if _, rErr := s.dp.ReloadGatewayTopology(ctx, cl.GatewayURL, fmt.Sprintf("topo-v%d", pub.Version), pub); rErr != nil {
			s.emitAudit(ctx, orgID, "topology.gateway_reload", "cluster", clusterID, "failure", map[string]any{"version": pub.Version, "error": rErr.Error()})
			return pub, fmt.Errorf("topology v%d saved in Control Plane, but gateway reload failed: %w", pub.Version, rErr)
		}
	}
	s.emitAudit(ctx, orgID, "topology.published", "cluster", clusterID, "success", map[string]any{"version": pub.Version, "strategy": pub.Strategy, "shards": len(pub.Shards)})
	return pub, nil
}

func (s *Service) buildPartitionSpec(ctx context.Context, orgID, clusterID string, req RebalanceRequest) (shard.PartitionSpec, shard.TopologySnapshot, error) {
	topo, err := s.sharding.GetCurrentTopology(ctx, orgID, clusterID)
	if err != nil && !errors.Is(err, repository.ErrNotFound) {
		return shard.PartitionSpec{}, shard.TopologySnapshot{}, err
	}
	strategy := shard.RoutingStrategy(strings.TrimSpace(req.Strategy))
	if strategy == "" {
		strategy = topo.Strategy
		if strategy == "" {
			strategy = shard.StrategyHRW
		}
	}
	var spec shard.PartitionSpec
	switch strategy {
	case shard.StrategyRange:
		spec = shard.PartitionSpec{
			Strategy: shard.StrategyRange,
			Range:    shard.KeyRange{StartKey: req.KeyRangeStart, EndKey: req.KeyRangeEnd},
		}
	case shard.StrategyHRW:
		var ids []shard.ID
		seenTarget := false
		for _, sd := range topo.Shards {
			ids = append(ids, sd.ID)
			if string(sd.ID) == req.TargetShardID {
				seenTarget = true
			}
		}
		if !seenTarget {
			ids = append(ids, shard.ID(req.TargetShardID))
		}
		if len(ids) == 0 {
			ids = []shard.ID{shard.ID(req.SourceShardID), shard.ID(req.TargetShardID)}
		}
		spec = shard.PartitionSpec{
			Strategy:      shard.StrategyHRW,
			TargetShardID: shard.ID(req.TargetShardID),
			RingShards:    ids,
		}
	default:
		return shard.PartitionSpec{}, topo, fmt.Errorf("%w: unsupported strategy %q", repository.ErrValidation, strategy)
	}
	if err := spec.Validate(); err != nil {
		return shard.PartitionSpec{}, topo, fmt.Errorf("%w: %v", repository.ErrValidation, err)
	}
	return spec, topo, nil
}

func (s *Service) pickShardHTTPLeader(ctx context.Context, httpAddrs []string) (string, dataplane.NodeStatus, error) {
	if s.dp == nil {
		return "", dataplane.NodeStatus{}, fmt.Errorf("%w: data plane client unavailable", repository.ErrPreconditionFailed)
	}
	var fallback string
	var fallbackSt dataplane.NodeStatus
	var lastErr error
	for _, ep := range httpAddrs {
		if strings.TrimSpace(ep) == "" {
			continue
		}
		st, err := s.dp.FetchNodeStatus(ctx, ep)
		if err != nil {
			lastErr = err
			continue
		}
		if fallback == "" {
			fallback = ep
			fallbackSt = st
		}
		if strings.EqualFold(st.Role, "leader") {
			return ep, st, nil
		}
	}
	if fallback != "" {
		return fallback, fallbackSt, fmt.Errorf("%w: shard has no observed Raft leader (fallback node %d is %s)", repository.ErrPreconditionFailed, fallbackSt.NodeID, fallbackSt.Role)
	}
	if lastErr == nil {
		lastErr = errors.New("no shard HTTP endpoints configured")
	}
	return "", dataplane.NodeStatus{}, fmt.Errorf("%w: %v", dataplane.ErrUnreachable, lastErr)
}

func (s *Service) DryRunRebalance(ctx context.Context, orgID, clusterID string, req RebalanceRequest) (DryRunResult, error) {
	if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
		return DryRunResult{}, err
	}
	src, err := s.sharding.GetShard(ctx, orgID, clusterID, req.SourceShardID)
	if err != nil {
		return DryRunResult{}, err
	}
	dst, err := s.sharding.GetShard(ctx, orgID, clusterID, req.TargetShardID)
	if err != nil {
		return DryRunResult{}, err
	}
	spec, topo, err := s.buildPartitionSpec(ctx, orgID, clusterID, req)
	if err != nil {
		return DryRunResult{}, err
	}
	res := DryRunResult{
		ClusterID:       clusterID,
		Feasible:        true,
		SourceShard:     src.ShardID,
		TargetShard:     dst.ShardID,
		Strategy:        string(spec.Strategy),
		Spec:            spec,
		TopologyVersion: topo.Version,
		PlannedSteps: []string{
			"analyze_plan", "reserve_capacity", "prepare_destination",
			"export_snapshot", "import_snapshot", "replay_wal",
			"wait_transactions", "fence_source", "verify_digest",
			"cutover_topology", "verify_gateway", "cleanup_source",
		},
	}

	if len(src.HTTPAddrs) > 0 && s.dp != nil {
		ep, st, lErr := s.pickShardHTTPLeader(ctx, src.HTTPAddrs)
		if lErr != nil {
			res.Feasible = false
			res.BlockedReason = "source shard unhealthy: " + lErr.Error()
		} else {
			if st.Membership != nil && st.Membership.Joint {
				res.Feasible = false
				res.BlockedReason = "source shard is in joint Raft consensus"
			}
			if v, vErr := s.dp.VerifyShardPartition(ctx, ep, "dry-run", spec); vErr == nil {
				res.SourceLiveKeys = v.LiveKeyCount
				res.SourcePending2PC = v.PendingIntents
				if v.PendingIntents > 0 {
					res.Warnings = append(res.Warnings, fmt.Sprintf("%d pending 2PC intents must resolve before cutover", v.PendingIntents))
				}
			}
		}
	}
	if len(dst.HTTPAddrs) > 0 && s.dp != nil {
		if _, dSt, dErr := s.pickShardHTTPLeader(ctx, dst.HTTPAddrs); dErr != nil {
			res.Feasible = false
			res.BlockedReason = "destination shard unhealthy: " + dErr.Error()
		} else if dSt.Membership != nil && dSt.Membership.Joint {
			res.Feasible = false
			res.BlockedReason = "destination shard is in joint Raft consensus"
		}
	}
	if cl, clErr := s.clusters.GetCluster(ctx, orgID, clusterID); clErr == nil && strings.TrimSpace(cl.GatewayURL) != "" && s.dp != nil {
		if gwPending, gErr := s.dp.GetGatewayPendingTxns(ctx, cl.GatewayURL); gErr == nil {
			res.GatewayPending2PC = gwPending.PendingCnt
			if gwPending.PendingCnt > 0 {
				res.Warnings = append(res.Warnings, fmt.Sprintf("%d unresolved 2PC transactions in gateway coordinator WAL", gwPending.PendingCnt))
			}
		}
	}
	return res, nil
}

func (s *Service) StartMigration(ctx context.Context, orgID, clusterID string, req RebalanceRequest) (repository.ShardMigration, bool, error) {
	if !req.OperatorConfirmed {
		return repository.ShardMigration{}, false, fmt.Errorf("%w: operator_confirmed=true is required to start live shard migration", repository.ErrPreconditionFailed)
	}
	src, err := s.sharding.GetShard(ctx, orgID, clusterID, req.SourceShardID)
	if err != nil {
		return repository.ShardMigration{}, false, err
	}
	dst, err := s.sharding.GetShard(ctx, orgID, clusterID, req.TargetShardID)
	if err != nil {
		return repository.ShardMigration{}, false, err
	}
	spec, topo, err := s.buildPartitionSpec(ctx, orgID, clusterID, req)
	if err != nil {
		return repository.ShardMigration{}, false, err
	}

	var userID, keyID string
	if sc, ok := tenancy.FromContext(ctx); ok {
		userID = sc.ActorUserID
		keyID = sc.ActorAPIKeyID
	}
	reqHash := canonicalMigHash(struct {
		Cluster, Src, Dst, Strat, Start, End string
		Clean                                bool
	}{clusterID, src.ShardID, dst.ShardID, string(spec.Strategy), spec.Range.StartKey, spec.Range.EndKey, req.CleanupSource})

	mig, created, err := s.sharding.CreateMigrationIdempotent(ctx, repository.CreateMigrationInput{
		ID:                  newMigID(),
		OrgID:               orgID,
		ClusterID:           clusterID,
		SourceShardID:       src.ShardID,
		TargetShardID:       dst.ShardID,
		Strategy:            string(spec.Strategy),
		KeyRangeStart:       spec.Range.StartKey,
		KeyRangeEnd:         spec.Range.EndKey,
		TopologyVersionFrom: topo.Version,
		IdempotencyKey:      strings.TrimSpace(req.IdempotencyKey),
		RequestHash:         reqHash,
		InitiatedByUserID:   userID,
		InitiatedByKeyID:    keyID,
	})
	if err != nil {
		return repository.ShardMigration{}, false, err
	}
	if !created {
		return mig, false, nil
	}

	s.emitAudit(ctx, orgID, "shard.migration.started", "shard_migration", mig.ID, "success", map[string]any{
		"cluster_id": clusterID, "source": src.ShardID, "target": dst.ShardID, "strategy": spec.Strategy,
	})

	if s.disableAsync {
		s.executeMigration(context.Background(), mig, req.CleanupSource)
		latest, gErr := s.sharding.GetMigration(ctx, orgID, clusterID, mig.ID)
		if gErr == nil {
			mig = latest
		}
		return mig, true, nil
	}

	s.mu.Lock()
	if !s.stopped {
		runCtx, cancel := context.WithCancel(context.Background())
		s.activeCanc[mig.ID] = cancel
		s.wg.Add(1)
		s.mu.Unlock()
		go func() {
			defer s.wg.Done()
			defer func() {
				cancel()
				s.mu.Lock()
				delete(s.activeCanc, mig.ID)
				s.mu.Unlock()
			}()
			s.executeMigration(runCtx, mig, req.CleanupSource)
		}()
	} else {
		s.mu.Unlock()
	}
	return mig, true, nil
}

func (s *Service) PauseMigration(ctx context.Context, orgID, clusterID, migrationID string) (repository.ShardMigration, error) {
	mig, err := s.sharding.GetMigration(ctx, orgID, clusterID, migrationID)
	if err != nil {
		return repository.ShardMigration{}, err
	}
	if mig.CutoverStarted {
		return repository.ShardMigration{}, fmt.Errorf("%w: cannot pause migration after cutover has started", repository.ErrConflict)
	}
	paused := true
	state := repository.MigrationStatePaused
	updated, err := s.sharding.UpdateMigration(ctx, orgID, clusterID, migrationID, repository.MigrationUpdate{
		State:  &state,
		Paused: &paused,
	})
	if err == nil {
		s.emitAudit(ctx, orgID, "shard.migration.paused", "shard_migration", migrationID, "success", map[string]any{"cluster_id": clusterID})
	}
	return updated, err
}

func (s *Service) ResumeMigration(ctx context.Context, orgID, clusterID, migrationID string, cleanupSource bool) (repository.ShardMigration, error) {
	mig, err := s.sharding.GetMigration(ctx, orgID, clusterID, migrationID)
	if err != nil {
		return repository.ShardMigration{}, err
	}
	if mig.State != repository.MigrationStatePaused && mig.State != repository.MigrationStateBlocked {
		return repository.ShardMigration{}, fmt.Errorf("%w: only paused or blocked migrations can resume (state=%s)", repository.ErrConflict, mig.State)
	}
	paused := false
	state := repository.MigrationStateRunning
	empty := ""
	updated, err := s.sharding.UpdateMigration(ctx, orgID, clusterID, migrationID, repository.MigrationUpdate{
		State:         &state,
		Paused:        &paused,
		BlockedReason: &empty,
	})
	if err != nil {
		return repository.ShardMigration{}, err
	}
	s.emitAudit(ctx, orgID, "shard.migration.resumed", "shard_migration", migrationID, "success", map[string]any{"cluster_id": clusterID})

	if s.disableAsync {
		s.executeMigration(context.Background(), updated, cleanupSource)
		return s.sharding.GetMigration(ctx, orgID, clusterID, migrationID)
	}
	s.mu.Lock()
	if !s.stopped {
		runCtx, cancel := context.WithCancel(context.Background())
		s.activeCanc[updated.ID] = cancel
		s.wg.Add(1)
		s.mu.Unlock()
		go func() {
			defer s.wg.Done()
			defer func() {
				cancel()
				s.mu.Lock()
				delete(s.activeCanc, updated.ID)
				s.mu.Unlock()
			}()
			s.executeMigration(runCtx, updated, cleanupSource)
		}()
	} else {
		s.mu.Unlock()
	}
	return updated, nil
}

func (s *Service) CancelMigration(ctx context.Context, orgID, clusterID, migrationID string) (repository.ShardMigration, error) {
	mig, err := s.sharding.GetMigration(ctx, orgID, clusterID, migrationID)
	if err != nil {
		return repository.ShardMigration{}, err
	}
	if mig.CutoverStarted {
		return repository.ShardMigration{}, fmt.Errorf("%w: cannot cancel migration after irreversible ownership cutover has started", repository.ErrConflict)
	}
	cancelReq := true
	state := repository.MigrationStateCancelled
	updated, err := s.sharding.UpdateMigration(ctx, orgID, clusterID, migrationID, repository.MigrationUpdate{
		State:           &state,
		CancelRequested: &cancelReq,
		SetCompletedAt:  true,
	})
	if err == nil {
		_ = s.sharding.ReleaseCapacityReservation(ctx, migrationID)
		s.mu.Lock()
		if cFn, ok := s.activeCanc[migrationID]; ok {
			cFn()
		}
		s.mu.Unlock()
		s.emitAudit(ctx, orgID, "shard.migration.cancelled", "shard_migration", migrationID, "success", map[string]any{"cluster_id": clusterID})
	}
	return updated, err
}

func (s *Service) executeMigration(ctx context.Context, mig repository.ShardMigration, cleanupSource bool) {
	lockKey := "shard_mig:" + mig.ClusterID
	lock, err := s.sharding.AcquireShardLock(ctx, lockKey, s.workerID, s.leaseTTL)
	if err != nil {
		msg := "could not acquire cluster migration lock: " + err.Error()
		st := repository.MigrationStateBlocked
		_, _ = s.sharding.UpdateMigration(context.Background(), mig.OrgID, mig.ClusterID, mig.ID, repository.MigrationUpdate{
			State:         &st,
			BlockedReason: &msg,
		})
		return
	}
	_ = s.sharding.AssignMigrationFence(context.Background(), mig.OrgID, mig.ClusterID, mig.ID, s.workerID, lock.FenceToken, lock.LeaseExpiresAt)
	fence := lock.FenceToken
	defer func() {
		_ = s.sharding.ReleaseCapacityReservation(context.Background(), mig.ID)
		_ = s.sharding.ReleaseShardLock(context.Background(), lockKey, s.workerID, fence)
	}()

	execCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	renewDone := make(chan struct{})
	go func() {
		defer close(renewDone)
		interval := s.leaseTTL / 3
		if interval < 250*time.Millisecond {
			interval = 250 * time.Millisecond
		}
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-execCtx.Done():
				return
			case <-t.C:
				if _, rErr := s.sharding.RenewShardLock(execCtx, lockKey, s.workerID, fence, s.leaseTTL); rErr != nil {
					cancel()
					return
				}
			}
		}
	}()
	defer func() {
		cancel()
		<-renewDone
	}()

	failMig := func(code string, mErr error) {
		st := repository.MigrationStateFailed
		msg := mErr.Error()
		_, _ = s.sharding.UpdateMigration(context.Background(), mig.OrgID, mig.ClusterID, mig.ID, repository.MigrationUpdate{
			ExpectedFenceToken: fence,
			RequireFenceMatch:  true,
			State:              &st,
			FailureCode:        &code,
			FailureMessage:     &msg,
			SetCompletedAt:     true,
		})
		_ = s.sharding.RecordMigrationStep(context.Background(), mig.ID, mig.CurrentStep, "failed", msg)
	}

	stepStart := func(step string, pct int) bool {
		cur, err := s.sharding.GetMigration(execCtx, mig.OrgID, mig.ClusterID, mig.ID)
		if err != nil {
			return false
		}
		if cur.CancelRequested || cur.Paused || cur.State == repository.MigrationStateCancelled || cur.State == repository.MigrationStatePaused {
			return false
		}
		mig = cur
		running := repository.MigrationStateRunning
		_, uErr := s.sharding.UpdateMigration(execCtx, mig.OrgID, mig.ClusterID, mig.ID, repository.MigrationUpdate{
			ExpectedFenceToken: fence,
			RequireFenceMatch:  true,
			State:              &running,
			CurrentStep:        &step,
			ProgressPct:        &pct,
		})
		if uErr != nil {
			return false
		}
		_ = s.sharding.RecordMigrationStep(execCtx, mig.ID, step, "running", "")
		return true
	}

	// Step 1 & 2: Capacity reservation + validation.
	if !stepStart("reserve_capacity", 10) {
		return
	}
	src, err := s.sharding.GetShard(execCtx, mig.OrgID, mig.ClusterID, mig.SourceShardID)
	if err != nil {
		failMig("source_missing", err)
		return
	}
	dst, err := s.sharding.GetShard(execCtx, mig.OrgID, mig.ClusterID, mig.TargetShardID)
	if err != nil {
		failMig("target_missing", err)
		return
	}
	spec, _, err := s.buildPartitionSpec(execCtx, mig.OrgID, mig.ClusterID, RebalanceRequest{
		SourceShardID: mig.SourceShardID,
		TargetShardID: mig.TargetShardID,
		Strategy:      mig.Strategy,
		KeyRangeStart: mig.KeyRangeStart,
		KeyRangeEnd:   mig.KeyRangeEnd,
	})
	if err != nil {
		failMig("invalid_spec", err)
		return
	}
	_, _ = s.sharding.CreateCapacityReservation(execCtx, repository.CapacityReservation{
		OrgID:          mig.OrgID,
		ClusterID:      mig.ClusterID,
		MigrationID:    mig.ID,
		TargetNodeID:   mig.TargetShardID,
		ReservedShards: 1,
		ExpiresAt:      time.Now().UTC().Add(30 * time.Minute),
	})
	_ = s.sharding.RecordMigrationStep(execCtx, mig.ID, "reserve_capacity", "completed", "reserved capacity on target shard")

	// Step 3: Probe source & destination Data Plane Raft leaders and health.
	if !stepStart("prepare_destination", 20) {
		return
	}
	srcEP, _, err := s.pickShardHTTPLeader(execCtx, src.HTTPAddrs)
	if err != nil {
		failMig("source_unreachable", err)
		return
	}
	dstEP, dstSt, err := s.pickShardHTTPLeader(execCtx, dst.HTTPAddrs)
	if err != nil {
		failMig("destination_unreachable", err)
		return
	}
	if dstSt.Membership != nil && dstSt.Membership.Joint {
		failMig("destination_joint_consensus", errors.New("destination Raft group is currently in joint consensus"))
		return
	}
	_, _ = s.sharding.UpsertShard(execCtx, repository.UpsertShardInput{
		OrgID: mig.OrgID, ClusterID: mig.ClusterID, ShardID: src.ShardID,
		RaftGroup: src.RaftGroup, KeyRangeStart: src.KeyRangeStart, KeyRangeEnd: src.KeyRangeEnd,
		State: shard.StateMigrating, OwnerEpoch: src.OwnerEpoch, TopologyVersion: src.TopologyVersion,
		TCPAddrs: src.TCPAddrs, HTTPAddrs: src.HTTPAddrs,
	})
	_ = s.sharding.RecordMigrationStep(execCtx, mig.ID, "prepare_destination", "completed", "source & destination leaders verified")

	// Step 4: Export partition snapshot boundary.
	if !stepStart("export_snapshot", 35) {
		return
	}
	exp, err := s.dp.ExportShardPartition(execCtx, srcEP, mig.ID, spec)
	if err != nil {
		failMig("export_failed", err)
		return
	}
	recCnt := int64(len(exp.Keys))
	snapIdx := exp.CommitIndex
	_, _ = s.sharding.UpdateMigration(execCtx, mig.OrgID, mig.ClusterID, mig.ID, repository.MigrationUpdate{
		ExpectedFenceToken: fence,
		RequireFenceMatch:  true,
		SnapshotIndex:      &snapIdx,
		RecordsTransferred: &recCnt,
		VerifyDigest:       &exp.Digest,
	})
	_ = s.sharding.RecordMigrationStep(execCtx, mig.ID, "export_snapshot", "completed", fmt.Sprintf("exported %d keys at commit=%d", exp.LiveKeyCount, exp.CommitIndex))

	// Step 5: Import onto destination Raft group.
	if !stepStart("import_snapshot", 50) {
		return
	}
	if _, err := s.dp.ImportShardPartition(execCtx, dstEP, mig.ID, exp.Keys, exp.Intents, exp.AppliedTxns); err != nil {
		failMig("import_failed", err)
		return
	}
	_ = s.sharding.RecordMigrationStep(execCtx, mig.ID, "import_snapshot", "completed", "snapshot keys committed on destination Raft")

	// Step 6: Incremental WAL delta catch-up.
	if !stepStart("replay_wal", 65) {
		return
	}
	walRes, err := s.dp.ExportWALAfter(execCtx, srcEP, mig.ID, snapIdx)
	if err != nil {
		failMig("wal_export_failed", err)
		return
	}
	if len(walRes.Entries) > 0 {
		if _, err := s.dp.ReplayShardWALDelta(execCtx, dstEP, mig.ID, spec, walRes.Entries); err != nil {
			failMig("wal_replay_failed", err)
			return
		}
		wIdx := walRes.CommitIndex
		_, _ = s.sharding.UpdateMigration(execCtx, mig.OrgID, mig.ClusterID, mig.ID, repository.MigrationUpdate{
			ExpectedFenceToken: fence,
			RequireFenceMatch:  true,
			WALIndex:           &wIdx,
		})
	}
	_ = s.sharding.RecordMigrationStep(execCtx, mig.ID, "replay_wal", "completed", fmt.Sprintf("replayed %d committed delta entries", len(walRes.Entries)))

	// Step 7: 2PC transaction safety barrier (wait or block if intents/coordinator txns unresolved!).
	if !stepStart("wait_transactions", 75) {
		return
	}
	clMeta, err := s.clusters.GetCluster(execCtx, mig.OrgID, mig.ClusterID)
	if err != nil {
		failMig("cluster_lookup_failed", err)
		return
	}
	txnDeadline := time.Now().Add(s.txnWaitTimeout)
	for {
		srcCheck, cErr := s.dp.VerifyShardPartition(execCtx, srcEP, mig.ID, spec)
		pendingGW := 0
		if strings.TrimSpace(clMeta.GatewayURL) != "" {
			if gwP, gErr := s.dp.GetGatewayPendingTxns(execCtx, clMeta.GatewayURL); gErr == nil {
				pendingGW = gwP.PendingCnt
			}
		}
		if cErr == nil && srcCheck.PendingIntents == 0 && pendingGW == 0 {
			break
		}
		if time.Now().After(txnDeadline) {
			reason := fmt.Sprintf("unresolved 2PC transactions blocking cutover (shard_intents=%d, coordinator_pending=%d)", srcCheck.PendingIntents, pendingGW)
			st := repository.MigrationStateBlocked
			_, _ = s.sharding.UpdateMigration(context.Background(), mig.OrgID, mig.ClusterID, mig.ID, repository.MigrationUpdate{
				ExpectedFenceToken: fence,
				RequireFenceMatch:  true,
				State:              &st,
				BlockedReason:      &reason,
			})
			_ = s.sharding.RecordMigrationStep(context.Background(), mig.ID, "wait_transactions", "blocked", reason)
			return
		}
		select {
		case <-execCtx.Done():
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
	_ = s.sharding.RecordMigrationStep(execCtx, mig.ID, "wait_transactions", "completed", "no unresolved 2PC intents or in-doubt coordinator transactions")

	// Pre-cutover cancellation/pause gate!
	if cur, gErr := s.sharding.GetMigration(execCtx, mig.OrgID, mig.ClusterID, mig.ID); gErr == nil && (cur.CancelRequested || cur.Paused) {
		return
	}

	// Step 8: Irreversible cutover begins — mark CutoverStarted=true BEFORE fencing source!
	cutTrue := true
	cuttingState := repository.MigrationStateCuttingOver
	cutStep := "fence_source"
	pctCut := 82
	if _, err := s.sharding.UpdateMigration(execCtx, mig.OrgID, mig.ClusterID, mig.ID, repository.MigrationUpdate{
		ExpectedFenceToken: fence,
		RequireFenceMatch:  true,
		State:              &cuttingState,
		CurrentStep:        &cutStep,
		CutoverStarted:     &cutTrue,
		ProgressPct:        &pctCut,
		SetCutoverAt:       true,
	}); err != nil {
		return
	}
	_ = s.sharding.RecordMigrationStep(execCtx, mig.ID, "fence_source", "running", "")

	// Fence source in Raft so NO post-cutover writes can mutate migrated range on old shard!
	if _, err := s.dp.FenceShardPartition(execCtx, srcEP, mig.ID, mig.ID, spec); err != nil {
		failMig("fence_failed", err)
		return
	}
	// Final WAL tail drain after fence is committed!
	finalAfter := snapIdx
	if walRes.CommitIndex > finalAfter {
		finalAfter = walRes.CommitIndex
	}
	if tailRes, tErr := s.dp.ExportWALAfter(execCtx, srcEP, mig.ID, finalAfter); tErr == nil && len(tailRes.Entries) > 0 {
		if _, rErr := s.dp.ReplayShardWALDelta(execCtx, dstEP, mig.ID, spec, tailRes.Entries); rErr != nil {
			failMig("post_fence_wal_replay_failed", rErr)
			return
		}
	}
	_ = s.sharding.RecordMigrationStep(execCtx, mig.ID, "fence_source", "completed", "source partition fenced via Raft and final tail synced")

	// Step 9: Cryptographic SHA-256 Digest & Key-Count Verification!
	curStepVerify := "verify_digest"
	pctVer := 90
	_, _ = s.sharding.UpdateMigration(execCtx, mig.OrgID, mig.ClusterID, mig.ID, repository.MigrationUpdate{
		ExpectedFenceToken: fence,
		RequireFenceMatch:  true,
		CurrentStep:        &curStepVerify,
		ProgressPct:        &pctVer,
	})
	srcVerify, err := s.dp.VerifyShardPartition(execCtx, srcEP, mig.ID, spec)
	if err != nil {
		failMig("source_verify_failed", err)
		return
	}
	dstVerify, err := s.dp.VerifyShardPartition(execCtx, dstEP, mig.ID, spec)
	if err != nil {
		failMig("dest_verify_failed", err)
		return
	}
	if srcVerify.Digest != dstVerify.Digest || srcVerify.LiveKeyCount != dstVerify.LiveKeyCount {
		failMig("digest_mismatch", fmt.Errorf("partition digest mismatch: source=(%d keys %s) != dest=(%d keys %s)",
			srcVerify.LiveKeyCount, srcVerify.Digest, dstVerify.LiveKeyCount, dstVerify.Digest))
		return
	}
	_ = s.sharding.RecordMigrationStep(execCtx, mig.ID, "verify_digest", "completed", fmt.Sprintf("matched %d keys (sha256=%s)", dstVerify.LiveKeyCount, dstVerify.Digest))

	// Step 10: Ownership cutover + publish new TopologySnapshot + push to gateway!
	curStepTopo := "cutover_topology"
	pctTopo := 95
	_, _ = s.sharding.UpdateMigration(execCtx, mig.OrgID, mig.ClusterID, mig.ID, repository.MigrationUpdate{
		ExpectedFenceToken: fence,
		RequireFenceMatch:  true,
		CurrentStep:        &curStepTopo,
		ProgressPct:        &pctTopo,
		VerifyDigest:       &dstVerify.Digest,
	})
	curTopo, _ := s.sharding.GetCurrentTopology(execCtx, mig.OrgID, mig.ClusterID)
	var updatedShards []shard.ShardDescriptor
	seenTarget := false
	for _, sd := range curTopo.Shards {
		if string(sd.ID) == dst.ShardID {
			seenTarget = true
			sd.State = shard.StateActive
			sd.OwnerEpoch++
			if spec.Strategy == shard.StrategyRange {
				sd.KeyRange = spec.Range
			}
			updatedShards = append(updatedShards, sd)
			continue
		}
		if string(sd.ID) == src.ShardID {
			sd.State = shard.StateActive
			sd.OwnerEpoch++
			// Shrink source range if migrating its prefix/suffix in range mode.
			if spec.Strategy == shard.StrategyRange && sd.KeyRange.StartKey == spec.Range.StartKey && spec.Range.EndKey != "" {
				sd.KeyRange.StartKey = spec.Range.EndKey
			} else if spec.Strategy == shard.StrategyRange && sd.KeyRange.EndKey == spec.Range.EndKey && spec.Range.StartKey != "" {
				sd.KeyRange.EndKey = spec.Range.StartKey
			}
		}
		updatedShards = append(updatedShards, sd)
	}
	if !seenTarget {
		updatedShards = append(updatedShards, shard.ShardDescriptor{
			ID:         shard.ID(dst.ShardID),
			ClusterID:  mig.ClusterID,
			RaftGroup:  dst.RaftGroup,
			State:      shard.StateActive,
			OwnerEpoch: dst.OwnerEpoch + 1,
			KeyRange:   spec.Range,
			TCPAddrs:   dst.TCPAddrs,
			HTTPAddrs:  dst.HTTPAddrs,
		})
	}
	newTopo := shard.TopologySnapshot{
		ClusterID: mig.ClusterID,
		Version:   curTopo.Version + 1,
		Strategy:  spec.Strategy,
		Shards:    updatedShards,
	}
	pubTopo, pErr := s.PublishTopology(execCtx, mig.OrgID, mig.ClusterID, newTopo)
	if pErr != nil {
		failMig("topology_cutover_failed", pErr)
		return
	}
	_ = s.sharding.RecordOwnershipEvent(execCtx, repository.ShardOwnershipEvent{
		OrgID: mig.OrgID, ClusterID: mig.ClusterID, ShardID: dst.ShardID,
		KeyRangeStart: spec.Range.StartKey, KeyRangeEnd: spec.Range.EndKey,
		OwnerEpoch: dst.OwnerEpoch + 1, TopologyVersion: pubTopo.Version,
		MigrationID: mig.ID, EventKind: "ownership_cutover",
		DetailsJSON: fmt.Sprintf(`{"source":%q,"digest":%q,"keys":%d}`, src.ShardID, dstVerify.Digest, dstVerify.LiveKeyCount),
	})
	_ = s.sharding.RecordMigrationStep(execCtx, mig.ID, "cutover_topology", "completed", fmt.Sprintf("published topology v%d", pubTopo.Version))

	// Step 11: Cleanup source obsolete keys ONLY after verified completion (if requested).
	if cleanupSource {
		if _, cErr := s.dp.PurgeShardPartition(execCtx, srcEP, mig.ID, spec); cErr != nil {
			s.logger.Warn("post-cutover source purge failed (fence remains safely enforced)", slog.String("error", cErr.Error()))
		} else {
			_ = s.sharding.RecordMigrationStep(execCtx, mig.ID, "cleanup_source", "completed", "purged obsolete migrated keys from source while preserving fence")
		}
	}

	doneState := repository.MigrationStateCompleted
	doneStep := "completed"
	pct100 := 100
	vTo := pubTopo.Version
	recTotal := int64(dstVerify.LiveKeyCount)
	_, _ = s.sharding.UpdateMigration(context.Background(), mig.OrgID, mig.ClusterID, mig.ID, repository.MigrationUpdate{
		ExpectedFenceToken: fence,
		RequireFenceMatch:  true,
		State:              &doneState,
		CurrentStep:        &doneStep,
		ProgressPct:        &pct100,
		TopologyVersionTo:  &vTo,
		RecordsTransferred: &recTotal,
		SetCompletedAt:     true,
	})
	s.emitAudit(context.Background(), mig.OrgID, "shard.migration.completed", "shard_migration", mig.ID, "success", map[string]any{
		"cluster_id": mig.ClusterID, "topology_version": pubTopo.Version, "keys": dstVerify.LiveKeyCount,
	})
}

// RecoverMigrations inspects incomplete migrations after a Control Plane restart
// without blindly re-issuing irreversible cutovers.
func (s *Service) RecoverMigrations(ctx context.Context) (int, error) {
	items, err := s.sharding.ListIncompleteMigrations(ctx)
	if err != nil {
		return 0, err
	}
	now := time.Now().UTC()
	processed := 0
	for _, mig := range items {
		if mig.State == repository.MigrationStatePaused || mig.State == repository.MigrationStateCancelled {
			continue
		}
		if mig.LeaseExpiresAt != nil && mig.LeaseExpiresAt.After(now) {
			continue
		}
		if mig.CutoverStarted {
			// Check whether the published topology already moved ahead -> reconcile to completed or fail loudly!
			curTopo, tErr := s.sharding.GetCurrentTopology(ctx, mig.OrgID, mig.ClusterID)
			if tErr == nil && curTopo.Version > mig.TopologyVersionFrom {
				done := repository.MigrationStateCompleted
				vTo := curTopo.Version
				_, _ = s.sharding.UpdateMigration(ctx, mig.OrgID, mig.ClusterID, mig.ID, repository.MigrationUpdate{
					State:             &done,
					TopologyVersionTo: &vTo,
					SetCompletedAt:    true,
				})
				processed++
				continue
			}
			// Cutover interrupted before topology publish: fail explicitly so operator inspects fence state rather than silently double-cutting over!
			failed := repository.MigrationStateFailed
			msg := "worker crashed during cutover prior to topology publish; verify Raft partition fences before retrying"
			code := "cutover_interrupted"
			_, _ = s.sharding.UpdateMigration(ctx, mig.OrgID, mig.ClusterID, mig.ID, repository.MigrationUpdate{
				State:          &failed,
				FailureCode:    &code,
				FailureMessage: &msg,
				SetCompletedAt: true,
			})
			processed++
			continue
		}
		// Pre-cutover crash can safely resume from paused/blocked -> running or resume cleanly.
		if mig.State == repository.MigrationStateBlocked {
			continue
		}
		if _, rErr := s.ResumeMigration(ctx, mig.OrgID, mig.ClusterID, mig.ID, false); rErr == nil {
			processed++
		}
	}
	return processed, nil
}

func (s *Service) GetObservability(ctx context.Context, orgID, clusterID string) (ObservabilitySummary, error) {
	if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
		return ObservabilitySummary{}, err
	}
	shards, err := s.sharding.ListShards(ctx, orgID, clusterID)
	if err != nil {
		return ObservabilitySummary{}, err
	}
	topo, _ := s.sharding.GetCurrentTopology(ctx, orgID, clusterID)
	migs, _ := s.sharding.ListMigrations(ctx, orgID, clusterID, 200)
	resv, _ := s.sharding.ListActiveReservations(ctx, orgID, clusterID)
	imb, _ := s.planner.AnalyzeImbalance(ctx, orgID, clusterID)

	sum := ObservabilitySummary{
		ClusterID:          clusterID,
		TopologyVersion:    topo.Version,
		Strategy:           string(topo.Strategy),
		TotalShards:        len(shards),
		ActiveReservations: len(resv),
		Imbalance:          imb,
	}
	for _, sh := range shards {
		switch sh.State {
		case shard.StateActive:
			sum.ActiveShards++
		case shard.StateMigrating, shard.StateCuttingOver:
			sum.MigratingShards++
		case shard.StateDegraded, shard.StateFailed, shard.StateOffline:
			sum.DegradedShards++
		}
	}
	for _, m := range migs {
		sum.BytesTransferred += m.BytesTransferred
		sum.RecordsTransferred += m.RecordsTransferred
		switch m.State {
		case repository.MigrationStateRunning, repository.MigrationStateCuttingOver, repository.MigrationStatePlanned:
			sum.ActiveMigrations++
		case repository.MigrationStateBlocked:
			sum.BlockedMigrations++
			if m.BlockedReason != "" {
				sum.Alerts = append(sum.Alerts, m.ID+": "+m.BlockedReason)
			}
		case repository.MigrationStateCompleted:
			sum.CompletedMigrations++
		case repository.MigrationStateFailed:
			sum.FailedMigrations++
		}
	}
	if sum.DegradedShards > 0 {
		sum.Alerts = append(sum.Alerts, fmt.Sprintf("%d shard(s) degraded or offline", sum.DegradedShards))
	}
	return sum, nil
}

func (s *Service) ListShards(ctx context.Context, orgID, clusterID string) ([]repository.ShardRecord, error) {
	if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
		return nil, err
	}
	return s.sharding.ListShards(ctx, orgID, clusterID)
}

func (s *Service) GetShard(ctx context.Context, orgID, clusterID, shardID string) (repository.ShardRecord, error) {
	if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
		return repository.ShardRecord{}, err
	}
	return s.sharding.GetShard(ctx, orgID, clusterID, shardID)
}

func (s *Service) GetTopology(ctx context.Context, orgID, clusterID string) (shard.TopologySnapshot, error) {
	if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
		return shard.TopologySnapshot{}, err
	}
	return s.sharding.GetCurrentTopology(ctx, orgID, clusterID)
}

func (s *Service) ListTopologyHistory(ctx context.Context, orgID, clusterID string, limit int) ([]repository.TopologyVersionRecord, error) {
	if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
		return nil, err
	}
	return s.sharding.ListTopologyHistory(ctx, orgID, clusterID, limit)
}

func (s *Service) UpsertPlacement(ctx context.Context, orgID, clusterID string, in repository.UpsertShardPlacementInput) (repository.ShardPlacement, error) {
	if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
		return repository.ShardPlacement{}, err
	}
	in.OrgID = orgID
	in.ClusterID = clusterID
	pl, err := s.sharding.UpsertShardPlacement(ctx, in)
	if err == nil {
		s.emitAudit(ctx, orgID, "shard.placement.upsert", "shard_placement", pl.ID, "success", map[string]any{"cluster_id": clusterID, "shard_id": pl.ShardID, "raft_node_id": pl.RaftNodeID})
	}
	return pl, err
}

func (s *Service) ListPlacements(ctx context.Context, orgID, clusterID, shardID string) ([]repository.ShardPlacement, error) {
	if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
		return nil, err
	}
	return s.sharding.ListShardPlacements(ctx, orgID, clusterID, shardID)
}

func (s *Service) ListOwnershipHistory(ctx context.Context, orgID, clusterID string, limit int) ([]repository.ShardOwnershipEvent, error) {
	if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
		return nil, err
	}
	return s.sharding.ListOwnershipHistory(ctx, orgID, clusterID, limit)
}

func (s *Service) ListMigrations(ctx context.Context, orgID, clusterID string, limit int) ([]repository.ShardMigration, error) {
	if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
		return nil, err
	}
	return s.sharding.ListMigrations(ctx, orgID, clusterID, limit)
}

func (s *Service) GetMigrationDetail(ctx context.Context, orgID, clusterID, migrationID string) (repository.ShardMigration, []repository.ShardMigrationStep, error) {
	m, err := s.sharding.GetMigration(ctx, orgID, clusterID, migrationID)
	if err != nil {
		return repository.ShardMigration{}, nil, err
	}
	steps, err := s.sharding.ListMigrationSteps(ctx, migrationID)
	return m, steps, err
}
