// Package backupservice orchestrates tenant-scoped cluster backups, incremental
// chains, verification, dependency-safe retention, policy scheduling, isolated
// restore workflows, and real RPO/RTO observability in the Control Plane.
package backupservice

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	kvbackup "kvstore/internal/backup"
	"kvstore/internal/controlplane/dataplane"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
	"kvstore/internal/hlc"
)

// DataPlaneClient defines the Data Plane administrative capabilities needed for backups.
type DataPlaneClient interface {
	FetchNodeStatus(ctx context.Context, baseEndpoint string) (dataplane.NodeStatus, error)
	FetchGatewayStatus(ctx context.Context, baseEndpoint string) (dataplane.GatewayStatus, error)
	ExportBackupState(ctx context.Context, baseEndpoint, opID, clusterID, orgID, shardID string) (kvbackup.ExportBundle, error)
	ExportWALAfter(ctx context.Context, baseEndpoint, opID string, afterIndex uint64) (dataplane.WALExportResult, error)
	ExportCoordinatorWAL(ctx context.Context, baseEndpoint string) ([]byte, error)
}

type CreateBackupRequest struct {
	BackupType     string `json:"backup_type"` // full | incremental | sharded_cluster
	ShardID        string `json:"shard_id,omitempty"`
	BaseBackupID   string `json:"base_backup_id,omitempty"`
	ParentBackupID string `json:"parent_backup_id,omitempty"`
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	NodeID         string `json:"node_id,omitempty"` // optional preferred registered node ID
}

type RestoreRequest struct {
	BackupID          string `json:"backup_id"`
	Mode              string `json:"mode"` // single_node | node_replacement | full_cluster | shard | validation_only
	TargetDir         string `json:"target_dir,omitempty"`
	TargetNodeID      uint64 `json:"target_node_id,omitempty"`
	TargetNodeAddr    string `json:"target_node_addr,omitempty"`
	TargetIndex       uint64 `json:"target_index,omitempty"`
	TargetHLCPhysical int64  `json:"target_hlc_physical,omitempty"`
	TargetHLCLogical  uint32 `json:"target_hlc_logical,omitempty"`
	TargetHLCNodeID   uint64 `json:"target_hlc_node_id,omitempty"`
	OperatorConfirmed bool   `json:"operator_confirmed"`
	ValidateOnly      bool   `json:"validate_only,omitempty"`
	IdempotencyKey    string `json:"idempotency_key,omitempty"`
}

type Options struct {
	WorkerID          string
	LeaseTTL          time.Duration
	SchedulerInterval time.Duration
	Logger            *slog.Logger
}

type Service struct {
	backups  repository.BackupRepository
	clusters repository.ClusterRepository
	audit    repository.SecurityRepository
	dp       DataPlaneClient
	store    kvbackup.ObjectStore
	engine   *kvbackup.Engine

	workerID string
	leaseTTL time.Duration
	schedInt time.Duration
	logger   *slog.Logger

	mu      sync.Mutex
	started bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

func NewService(
	backups repository.BackupRepository,
	clusters repository.ClusterRepository,
	audit repository.SecurityRepository,
	dp DataPlaneClient,
	store kvbackup.ObjectStore,
	keys kvbackup.KeyProvider,
	opts Options,
) (*Service, error) {
	if backups == nil || clusters == nil {
		return nil, errors.New("backupservice: repositories are required")
	}
	if store == nil || keys == nil {
		return nil, errors.New("backupservice: object store and key provider are required")
	}
	eng, err := kvbackup.NewEngine(store, keys)
	if err != nil {
		return nil, err
	}
	workerID := strings.TrimSpace(opts.WorkerID)
	if workerID == "" {
		workerID = fmt.Sprintf("cp-backup-%d", time.Now().UTC().UnixNano())
	}
	leaseTTL := opts.LeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = 45 * time.Second
	}
	schedInt := opts.SchedulerInterval
	if schedInt <= 0 {
		schedInt = time.Minute
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Service{
		backups:  backups,
		clusters: clusters,
		audit:    audit,
		dp:       dp,
		store:    store,
		engine:   eng,
		workerID: workerID,
		leaseTTL: leaseTTL,
		schedInt: schedInt,
		logger:   logger,
	}, nil
}

func newOperationID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s_%s", prefix, hex.EncodeToString(b[:]))
}

func canonicalHash(v any) string {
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

func (s *Service) StartScheduler(ctx context.Context) {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	s.started = true
	s.wg.Add(1)
	s.mu.Unlock()

	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(s.schedInt)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				_ = s.RunSchedulerPass(runCtx)
			}
		}
	}()
}

func (s *Service) StopScheduler() {
	s.mu.Lock()
	cancel := s.cancel
	s.started = false
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	s.wg.Wait()
}

// RunSchedulerPass checks enabled cluster policies once, using distributed worker
// locks so multiple kvcontrol instances never trigger duplicate scheduled jobs.
func (s *Service) RunSchedulerPass(ctx context.Context) error {
	policies, err := s.backups.ListEnabledBackupPolicies(ctx)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	for _, pol := range policies {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		lockKey := "sched:" + pol.ClusterID
		lock, err := s.backups.AcquireBackupLock(ctx, lockKey, s.workerID, s.leaseTTL)
		if err != nil {
			continue
		}
		var runErrMsg string
		var fullAt, incAt, verAt, nextFull, nextInc *time.Time

		fullDue := pol.NextFullDueAt == nil || !now.Before(*pol.NextFullDueAt)
		incDue := !fullDue && (pol.NextIncrementalDueAt == nil || !now.Before(*pol.NextIncrementalDueAt))

		sysCtx := tenancy.WithScope(ctx, tenancy.Scope{OrgID: pol.OrgID, AuthType: "system"})
		if fullDue {
			rec, bErr := s.CreateBackup(sysCtx, pol.OrgID, pol.ClusterID, CreateBackupRequest{
				BackupType:     string(kvbackup.TypeFull),
				IdempotencyKey: fmt.Sprintf("sched-full-%s-%d", pol.ClusterID, now.Unix()/60),
			})
			if bErr != nil {
				runErrMsg = bErr.Error()
			} else if rec.CompletedAt != nil {
				t := *rec.CompletedAt
				fullAt = &t
				nf := now.Add(time.Duration(pol.FullIntervalMinutes) * time.Minute)
				ni := now.Add(time.Duration(pol.IncrementalIntervalMinutes) * time.Minute)
				nextFull = &nf
				nextInc = &ni
			}
		} else if incDue {
			rec, bErr := s.CreateBackup(sysCtx, pol.OrgID, pol.ClusterID, CreateBackupRequest{
				BackupType:     string(kvbackup.TypeIncremental),
				IdempotencyKey: fmt.Sprintf("sched-inc-%s-%d", pol.ClusterID, now.Unix()/60),
			})
			if bErr != nil {
				runErrMsg = bErr.Error()
			} else if rec.CompletedAt != nil {
				t := *rec.CompletedAt
				incAt = &t
				ni := now.Add(time.Duration(pol.IncrementalIntervalMinutes) * time.Minute)
				nextInc = &ni
			}
		}

		if runErrMsg == "" && (pol.LastVerifiedAt == nil || now.Sub(*pol.LastVerifiedAt) >= time.Duration(pol.VerifyIntervalMinutes)*time.Minute) {
			if list, lErr := s.backups.ListBackups(sysCtx, pol.OrgID, pol.ClusterID, 5); lErr == nil {
				for _, b := range list {
					if b.Status == repository.BackupStatusVerified {
						if _, vErr := s.VerifyBackup(sysCtx, pol.OrgID, pol.ClusterID, b.ID); vErr != nil {
							runErrMsg = vErr.Error()
						} else {
							t := time.Now().UTC()
							verAt = &t
						}
						break
					}
				}
			}
		}

		_ = s.backups.UpdatePolicyRunTimes(ctx, pol.ClusterID, fullAt, incAt, verAt, nextFull, nextInc, runErrMsg)
		_ = s.backups.ReleaseBackupLock(context.Background(), lockKey, s.workerID, lock.FenceToken)
	}
	return nil
}

func (s *Service) pickNodeEndpoint(ctx context.Context, orgID, clusterID, preferredNodeID, shardFilter string) (string, uint64, string, error) {
	if s.dp == nil {
		return "", 0, "", fmt.Errorf("%w: data plane client not configured", repository.ErrPreconditionFailed)
	}
	page, err := s.clusters.ListClusterNodes(ctx, orgID, clusterID, repository.ListOptions{Limit: 200})
	if err != nil {
		return "", 0, "", err
	}
	if len(page.Items) == 0 {
		return "", 0, "", fmt.Errorf("%w: cluster %s has no registered nodes", repository.ErrPreconditionFailed, clusterID)
	}
	type candidate struct {
		node   repository.ClusterNode
		leader bool
		rank   int
	}
	var cands []candidate
	for _, n := range page.Items {
		if strings.TrimSpace(n.HTTPAddr) == "" {
			continue
		}
		if preferredNodeID != "" && n.ID == preferredNodeID {
			cands = append(cands, candidate{node: n, rank: 0})
			continue
		}
		rank := 2
		if n.Role == "leader" || n.Role == "voter" {
			rank = 1
		}
		cands = append(cands, candidate{node: n, rank: rank})
	}
	if len(cands) == 0 {
		return "", 0, "", fmt.Errorf("%w: cluster %s has no nodes with HTTP admin endpoints", repository.ErrPreconditionFailed, clusterID)
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].rank < cands[j].rank })

	// Probe live status to prefer the actual Raft leader without blindly trusting Control Plane role metadata.
	var fallbackEndpoint string
	var fallbackID uint64
	for _, c := range cands {
		if preferredNodeID != "" && c.node.ID == preferredNodeID {
			return c.node.HTTPAddr, uint64(c.node.RaftNodeID), shardFilter, nil
		}
		st, err := s.dp.FetchNodeStatus(ctx, c.node.HTTPAddr)
		if err != nil {
			continue
		}
		if fallbackEndpoint == "" {
			fallbackEndpoint = c.node.HTTPAddr
			fallbackID = st.NodeID
		}
		if strings.EqualFold(st.Role, "leader") {
			return c.node.HTTPAddr, st.NodeID, shardFilter, nil
		}
	}
	if fallbackEndpoint != "" {
		return fallbackEndpoint, fallbackID, shardFilter, nil
	}
	return "", 0, "", fmt.Errorf("%w: no cluster nodes reachable for backup", dataplane.ErrUnreachable)
}

func (s *Service) withLeasedExecution(ctx context.Context, lockKey string, fn func(execCtx context.Context, fence int64) error) error {
	lock, err := s.backups.AcquireBackupLock(ctx, lockKey, s.workerID, s.leaseTTL)
	if err != nil {
		return err
	}
	defer func() {
		_ = s.backups.ReleaseBackupLock(context.Background(), lockKey, s.workerID, lock.FenceToken)
	}()

	execCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	renewDone := make(chan struct{})
	go func() {
		defer close(renewDone)
		interval := s.leaseTTL / 3
		if interval < 500*time.Millisecond {
			interval = 500 * time.Millisecond
		}
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-execCtx.Done():
				return
			case <-t.C:
				if _, err := s.backups.RenewBackupLock(execCtx, lockKey, s.workerID, lock.FenceToken, s.leaseTTL); err != nil {
					cancel()
					return
				}
			}
		}
	}()

	err = fn(execCtx, lock.FenceToken)
	cancel()
	<-renewDone
	return err
}

func (s *Service) CreateBackup(ctx context.Context, orgID, clusterID string, req CreateBackupRequest) (repository.BackupRecord, error) {
	bType := strings.TrimSpace(req.BackupType)
	switch bType {
	case string(kvbackup.TypeFull), string(kvbackup.TypeIncremental), string(kvbackup.TypeShardedCluster):
	default:
		return repository.BackupRecord{}, fmt.Errorf("%w: unsupported backup_type %q", repository.ErrValidation, req.BackupType)
	}

	var userID, keyID string
	if sc, ok := tenancy.FromContext(ctx); ok {
		userID = sc.ActorUserID
		keyID = sc.ActorAPIKeyID
	}

	reqHash := canonicalHash(struct {
		ClusterID string
		Type      string
		ShardID   string
		Base      string
		Parent    string
	}{clusterID, bType, req.ShardID, req.BaseBackupID, req.ParentBackupID})

	var retainedUntil *time.Time
	if pol, err := s.backups.GetBackupPolicy(ctx, orgID, clusterID); err == nil && pol.RetentionDays > 0 {
		t := time.Now().UTC().Add(time.Duration(pol.RetentionDays) * 24 * time.Hour)
		retainedUntil = &t
	}

	rec, created, err := s.backups.CreateBackupIdempotent(ctx, repository.CreateBackupInput{
		ID:              newOperationID("bkp"),
		OrgID:           orgID,
		ClusterID:       clusterID,
		ShardID:         strings.TrimSpace(req.ShardID),
		BackupType:      bType,
		BaseBackupID:    strings.TrimSpace(req.BaseBackupID),
		ParentBackupID:  strings.TrimSpace(req.ParentBackupID),
		StorageBackend:  s.store.Kind(),
		IdempotencyKey:  strings.TrimSpace(req.IdempotencyKey),
		RequestHash:     reqHash,
		CreatedByUserID: userID,
		CreatedByKeyID:  keyID,
		RetainedUntil:   retainedUntil,
	})
	if err != nil {
		return repository.BackupRecord{}, err
	}
	if !created && (rec.Status == repository.BackupStatusVerified || rec.Status == repository.BackupStatusFailed) {
		return rec, nil
	}

	lockKey := "cluster:" + clusterID + ":backup"
	execErr := s.withLeasedExecution(ctx, lockKey, func(execCtx context.Context, _ int64) error {
		if _, err := s.backups.UpdateBackupStatus(execCtx, orgID, clusterID, rec.ID, repository.BackupStatusRunning, ""); err != nil {
			return err
		}

		clusterMeta, err := s.clusters.GetCluster(execCtx, orgID, clusterID)
		if err != nil {
			return err
		}

		var manifest kvbackup.Manifest
		switch bType {
		case string(kvbackup.TypeFull):
			ep, _, _, err := s.pickNodeEndpoint(execCtx, orgID, clusterID, req.NodeID, req.ShardID)
			if err != nil {
				return err
			}
			bundle, err := s.dp.ExportBackupState(execCtx, ep, rec.ID, clusterID, orgID, req.ShardID)
			if err != nil {
				return err
			}
			if strings.TrimSpace(clusterMeta.GatewayURL) != "" {
				if coordWAL, cErr := s.dp.ExportCoordinatorWAL(execCtx, clusterMeta.GatewayURL); cErr == nil && len(coordWAL) > 0 {
					bundle.CoordinatorWAL = coordWAL
				}
			}
			manifest, err = s.engine.CreateFullBackup(execCtx, rec.ID, bundle)
			if err != nil {
				return err
			}

		case string(kvbackup.TypeIncremental):
			parent, base, err := s.resolveIncrementalChain(execCtx, orgID, clusterID, req.ShardID, req.BaseBackupID, req.ParentBackupID)
			if err != nil {
				return err
			}
			ep, _, _, err := s.pickNodeEndpoint(execCtx, orgID, clusterID, req.NodeID, req.ShardID)
			if err != nil {
				return err
			}
			afterIdx := parent.WALEndIndex
			if parent.SnapshotIndex > afterIdx {
				afterIdx = parent.SnapshotIndex
			}
			walRes, err := s.dp.ExportWALAfter(execCtx, ep, rec.ID, afterIdx)
			if err != nil {
				return err
			}
			if len(walRes.Entries) == 0 {
				return fmt.Errorf("%w: no committed WAL entries beyond index %d", kvbackup.ErrChainBroken, afterIdx)
			}
			var coordWAL []byte
			if strings.TrimSpace(clusterMeta.GatewayURL) != "" {
				if cwal, cErr := s.dp.ExportCoordinatorWAL(execCtx, clusterMeta.GatewayURL); cErr == nil && len(cwal) > 0 {
					coordWAL = cwal
				}
			}
			manifest, err = s.engine.CreateIncrementalBackup(
				execCtx, rec.ID, base.ID, parent.ID, walRes.Entries,
				kvbackup.TransactionMetadata{
					PendingIntentsCount: walRes.PendingIntentsCount,
					AppliedTxnsCount:    walRes.AppliedTxnsCount,
				},
				walRes.MaxCommittedTs, coordWAL,
			)
			if err != nil {
				return err
			}

		case string(kvbackup.TypeShardedCluster):
			if strings.TrimSpace(clusterMeta.GatewayURL) == "" {
				return fmt.Errorf("%w: sharded_cluster backup requires cluster gateway_url", repository.ErrPreconditionFailed)
			}
			gs, err := s.dp.FetchGatewayStatus(execCtx, clusterMeta.GatewayURL)
			if err != nil {
				return err
			}
			if len(gs.Shards) == 0 {
				return fmt.Errorf("%w: gateway returned no shards", repository.ErrPreconditionFailed)
			}
			// Find verified shard backups for all gateway shards (or create one from each shard leader endpoint when registered).
			shardIDs := make([]string, 0, len(gs.Shards))
			shardMap := make(map[string]string, len(gs.Shards))
			existingBackups, _ := s.backups.ListBackups(execCtx, orgID, clusterID, 200)
			for _, sh := range gs.Shards {
				shardIDs = append(shardIDs, sh.ID)
				for _, b := range existingBackups {
					if b.Status == repository.BackupStatusVerified && b.ShardID == sh.ID {
						shardMap[sh.ID] = b.ID
						break
					}
				}
			}
			coordWAL, _ := s.dp.ExportCoordinatorWAL(execCtx, clusterMeta.GatewayURL)
			manifest, err = s.engine.CreateShardedClusterBackup(execCtx, rec.ID, clusterID, orgID, shardIDs, shardMap, coordWAL)
			if err != nil {
				return err
			}
		}

		_, _ = s.backups.UpdateBackupStatus(execCtx, orgID, clusterID, rec.ID, repository.BackupStatusVerifying, "")
		if _, err := s.engine.VerifyBackup(execCtx, manifest.BackupID); err != nil {
			return err
		}
		var totalSize int64
		var sha string
		for _, a := range manifest.Artifacts {
			totalSize += a.StoredSize
			if sha == "" {
				sha = a.PlainSHA256
			}
		}
		manifestRaw, _ := json.Marshal(manifest)
		verifiedRec, err := s.backups.MarkBackupVerified(execCtx, orgID, clusterID, rec.ID, repository.UpdateBackupVerifiedInput{
			BaseBackupID:     manifest.BaseBackupID,
			ParentBackupID:   manifest.ParentBackupID,
			SequenceNum:      int64(manifest.Sequence),
			FormatVersion:    manifest.FormatVersion,
			EngineVersion:    manifest.EngineVersion,
			SnapshotIndex:    manifest.SnapshotIndex,
			SnapshotTerm:     manifest.SnapshotTerm,
			WALStartIndex:    manifest.WALStartIndex,
			WALEndIndex:      manifest.WALEndIndex,
			MaxCommittedHLC:  fmt.Sprintf("%d:%d:%d", manifest.HLC.MaxCommittedTs.Physical, manifest.HLC.MaxCommittedTs.Logical, manifest.HLC.MaxCommittedTs.NodeID),
			ManifestKey:      fmt.Sprintf("backups/%s/manifest.json", manifest.BackupID),
			SizeBytes:        totalSize,
			PlainSHA256:      sha,
			EncryptionKeyID:  manifest.EncryptionKeyID,
			CompressionAlgo:  string(manifest.CompressionAlgo),
			ConsistencyModel: manifest.ConsistencyModel,
			PITRMinIndex:     manifest.PITR.MinRecoverableIndex,
			PITRMaxIndex:     manifest.PITR.MaxRecoverableIndex,
			ManifestJSON:     string(manifestRaw),
			VerifiedAt:       time.Now().UTC(),
			CompletedAt:      manifest.CompletedAt,
		})
		if err != nil {
			return err
		}
		rec = verifiedRec
		return nil
	})
	if execErr != nil {
		failedRec, _ := s.backups.UpdateBackupStatus(context.Background(), orgID, clusterID, rec.ID, repository.BackupStatusFailed, execErr.Error())
		s.emitAudit(ctx, orgID, "backup.create", "backup", rec.ID, "failure", map[string]any{"cluster_id": clusterID, "error": execErr.Error()})
		if failedRec.ID != "" {
			return failedRec, execErr
		}
		return rec, execErr
	}

	s.emitAudit(ctx, orgID, "backup.create", "backup", rec.ID, "success", map[string]any{
		"cluster_id": clusterID, "backup_type": rec.BackupType, "snapshot_index": rec.SnapshotIndex, "wal_end_index": rec.WALEndIndex,
	})
	return rec, nil
}

func (s *Service) resolveIncrementalChain(ctx context.Context, orgID, clusterID, shardID, baseID, parentID string) (parent repository.BackupRecord, base repository.BackupRecord, err error) {
	list, err := s.backups.ListBackups(ctx, orgID, clusterID, 200)
	if err != nil {
		return parent, base, err
	}
	if parentID != "" {
		parent, err = s.backups.GetBackup(ctx, orgID, clusterID, parentID)
		if err != nil {
			return parent, base, err
		}
	} else {
		for _, b := range list {
			if b.Status == repository.BackupStatusVerified && b.ShardID == shardID && (b.BackupType == string(kvbackup.TypeIncremental) || b.BackupType == string(kvbackup.TypeFull)) {
				parent = b
				break
			}
		}
	}
	if parent.ID == "" || parent.Status != repository.BackupStatusVerified {
		return parent, base, fmt.Errorf("%w: no verified parent backup available for incremental chain", repository.ErrPreconditionFailed)
	}
	resolvedBaseID := baseID
	if resolvedBaseID == "" {
		if parent.BackupType == string(kvbackup.TypeFull) {
			resolvedBaseID = parent.ID
		} else {
			resolvedBaseID = parent.BaseBackupID
		}
	}
	base, err = s.backups.GetBackup(ctx, orgID, clusterID, resolvedBaseID)
	if err != nil || base.BackupType != string(kvbackup.TypeFull) || base.Status != repository.BackupStatusVerified {
		return parent, base, fmt.Errorf("%w: invalid base backup %q", repository.ErrPreconditionFailed, resolvedBaseID)
	}
	return parent, base, nil
}

func (s *Service) VerifyBackup(ctx context.Context, orgID, clusterID, backupID string) (repository.BackupRecord, error) {
	rec, err := s.backups.GetBackup(ctx, orgID, clusterID, backupID)
	if err != nil {
		return repository.BackupRecord{}, err
	}
	if _, err := s.backups.UpdateBackupStatus(ctx, orgID, clusterID, backupID, repository.BackupStatusVerifying, ""); err != nil {
		return repository.BackupRecord{}, err
	}
	var verErr error
	var leaf kvbackup.Manifest
	if rec.BackupType == string(kvbackup.TypeIncremental) {
		chain, err := s.engine.VerifyBackupChain(ctx, backupID)
		if err != nil {
			verErr = err
		} else if len(chain) > 0 {
			leaf = chain[len(chain)-1]
		}
	} else {
		leaf, verErr = s.engine.VerifyBackup(ctx, backupID)
	}
	if verErr != nil {
		failed, _ := s.backups.UpdateBackupStatus(ctx, orgID, clusterID, backupID, repository.BackupStatusFailed, verErr.Error())
		s.emitAudit(ctx, orgID, "backup.verify", "backup", backupID, "failure", map[string]any{"cluster_id": clusterID, "error": verErr.Error()})
		if failed.ID != "" {
			return failed, verErr
		}
		return rec, verErr
	}
	var totalSize int64
	var sha string
	for _, a := range leaf.Artifacts {
		totalSize += a.StoredSize
		if sha == "" {
			sha = a.PlainSHA256
		}
	}
	manifestRaw, _ := json.Marshal(leaf)
	updated, err := s.backups.MarkBackupVerified(ctx, orgID, clusterID, backupID, repository.UpdateBackupVerifiedInput{
		BaseBackupID:     leaf.BaseBackupID,
		ParentBackupID:   leaf.ParentBackupID,
		SequenceNum:      int64(leaf.Sequence),
		FormatVersion:    leaf.FormatVersion,
		EngineVersion:    leaf.EngineVersion,
		SnapshotIndex:    leaf.SnapshotIndex,
		SnapshotTerm:     leaf.SnapshotTerm,
		WALStartIndex:    leaf.WALStartIndex,
		WALEndIndex:      leaf.WALEndIndex,
		MaxCommittedHLC:  fmt.Sprintf("%d:%d:%d", leaf.HLC.MaxCommittedTs.Physical, leaf.HLC.MaxCommittedTs.Logical, leaf.HLC.MaxCommittedTs.NodeID),
		ManifestKey:      fmt.Sprintf("backups/%s/manifest.json", leaf.BackupID),
		SizeBytes:        totalSize,
		PlainSHA256:      sha,
		EncryptionKeyID:  leaf.EncryptionKeyID,
		CompressionAlgo:  string(leaf.CompressionAlgo),
		ConsistencyModel: leaf.ConsistencyModel,
		PITRMinIndex:     leaf.PITR.MinRecoverableIndex,
		PITRMaxIndex:     leaf.PITR.MaxRecoverableIndex,
		ManifestJSON:     string(manifestRaw),
		VerifiedAt:       time.Now().UTC(),
		CompletedAt:      leaf.CompletedAt,
	})
	if err != nil {
		return repository.BackupRecord{}, err
	}
	s.emitAudit(ctx, orgID, "backup.verify", "backup", backupID, "success", map[string]any{"cluster_id": clusterID})
	return updated, nil
}

func (s *Service) GetBackup(ctx context.Context, orgID, clusterID, backupID string) (repository.BackupRecord, error) {
	return s.backups.GetBackup(ctx, orgID, clusterID, backupID)
}

func (s *Service) ListBackups(ctx context.Context, orgID, clusterID string, limit int) ([]repository.BackupRecord, error) {
	if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
		return nil, err
	}
	return s.backups.ListBackups(ctx, orgID, clusterID, limit)
}

func (s *Service) UpsertPolicy(ctx context.Context, orgID, clusterID string, in repository.UpsertBackupPolicyInput) (repository.BackupPolicy, error) {
	pol, err := s.backups.UpsertBackupPolicy(ctx, orgID, clusterID, in)
	if err == nil {
		s.emitAudit(ctx, orgID, "backup.policy.upsert", "backup_policy", pol.ID, "success", in)
	}
	return pol, err
}

func (s *Service) GetPolicy(ctx context.Context, orgID, clusterID string) (repository.BackupPolicy, error) {
	if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
		return repository.BackupPolicy{}, err
	}
	return s.backups.GetBackupPolicy(ctx, orgID, clusterID)
}

// EnforceRetention evaluates or executes dependency-safe backup pruning: never
// deleting a full/parent backup while an active incremental or sharded manifest depends on it.
func (s *Service) EnforceRetention(ctx context.Context, orgID, clusterID string, dryRun bool) (repository.RetentionResult, error) {
	pol, err := s.backups.GetBackupPolicy(ctx, orgID, clusterID)
	if err != nil && !errors.Is(err, repository.ErrNotFound) {
		return repository.RetentionResult{}, err
	}
	if errors.Is(err, repository.ErrNotFound) {
		pol = repository.BackupPolicy{RetentionDays: 30, KeepLastFull: 3}
	}
	backups, err := s.backups.ListBackups(ctx, orgID, clusterID, 200)
	if err != nil {
		return repository.RetentionResult{}, err
	}
	restores, _ := s.backups.ListRestoreOperations(ctx, orgID, clusterID, 50)

	now := time.Now().UTC()
	cutoff := now.Add(-time.Duration(pol.RetentionDays) * 24 * time.Hour)
	byID := make(map[string]repository.BackupRecord, len(backups))
	for _, b := range backups {
		byID[b.ID] = b
	}

	keep := make(map[string]string)
	fullKept := 0
	for _, b := range backups {
		if b.Status == repository.BackupStatusPending || b.Status == repository.BackupStatusRunning || b.Status == repository.BackupStatusVerifying {
			keep[b.ID] = "active backup in progress"
			continue
		}
		if b.BackupType == string(kvbackup.TypeFull) && b.Status == repository.BackupStatusVerified {
			if fullKept < pol.KeepLastFull {
				keep[b.ID] = fmt.Sprintf("within keep_last_full (%d)", pol.KeepLastFull)
				fullKept++
				continue
			}
		}
		ts := b.CreatedAt
		if b.CompletedAt != nil {
			ts = *b.CompletedAt
		}
		if ts.After(cutoff) {
			keep[b.ID] = "within retention_days window"
		}
	}
	for _, r := range restores {
		if r.Status != repository.RestoreStatusCompleted && r.Status != repository.RestoreStatusFailed && r.Status != repository.RestoreStatusCancelled {
			keep[r.BackupID] = "referenced by active restore operation"
		}
	}

	// Dependency closure: protect bases, parents, and sharded children required by kept backups.
	protected := make(map[string]string)
	var markDeps func(id, childReason string)
	markDeps = func(id, childReason string) {
		if id == "" {
			return
		}
		b, ok := byID[id]
		if !ok {
			return
		}
		if _, alreadyKeep := keep[id]; !alreadyKeep {
			if _, alreadyProt := protected[id]; !alreadyProt {
				protected[id] = "dependency of retained backup (" + childReason + ")"
			}
		}
		if b.ParentBackupID != "" && b.ParentBackupID != id {
			markDeps(b.ParentBackupID, b.ID)
		}
		if b.BaseBackupID != "" && b.BaseBackupID != id {
			markDeps(b.BaseBackupID, b.ID)
		}
		if b.BackupType == string(kvbackup.TypeShardedCluster) && b.ManifestJSON != "" {
			var man kvbackup.Manifest
			if json.Unmarshal([]byte(b.ManifestJSON), &man) == nil {
				for _, sr := range man.ShardManifests {
					markDeps(sr.BackupID, b.ID)
				}
			}
		}
	}
	for id := range keep {
		b := byID[id]
		if b.ParentBackupID != "" {
			markDeps(b.ParentBackupID, b.ID)
		}
		if b.BaseBackupID != "" {
			markDeps(b.BaseBackupID, b.ID)
		}
		if b.BackupType == string(kvbackup.TypeShardedCluster) && b.ManifestJSON != "" {
			var man kvbackup.Manifest
			if json.Unmarshal([]byte(b.ManifestJSON), &man) == nil {
				for _, sr := range man.ShardManifests {
					markDeps(sr.BackupID, b.ID)
				}
			}
		}
	}

	res := repository.RetentionResult{
		ClusterID:   clusterID,
		DryRun:      dryRun,
		PrunedIDs:   make([]string, 0),
		EvaluatedAt: now,
	}
	var toPrune []repository.BackupRecord
	for _, b := range backups {
		if r, ok := keep[b.ID]; ok {
			res.KeptCount++
			res.Candidates = append(res.Candidates, repository.RetentionCandidate{BackupID: b.ID, BackupType: b.BackupType, Action: "keep", Reason: r})
			continue
		}
		if r, ok := protected[b.ID]; ok {
			res.KeptCount++
			res.Candidates = append(res.Candidates, repository.RetentionCandidate{BackupID: b.ID, BackupType: b.BackupType, Action: "protected", Reason: r})
			continue
		}
		res.Candidates = append(res.Candidates, repository.RetentionCandidate{BackupID: b.ID, BackupType: b.BackupType, Action: "prune", Reason: "expired beyond retention policy with no active dependents"})
		toPrune = append(toPrune, b)
	}

	if !dryRun && len(toPrune) > 0 {
		err = s.withLeasedExecution(ctx, "cluster:"+clusterID+":backup", func(execCtx context.Context, _ int64) error {
			for _, b := range toPrune {
				// Delete from DB first ONLY after HasDependentBackups passes, OR load manifest to clean objects.
				var man kvbackup.Manifest
				_ = json.Unmarshal([]byte(b.ManifestJSON), &man)
				if _, err := s.backups.MarkBackupDeleted(execCtx, orgID, clusterID, b.ID, now); err != nil {
					if errors.Is(err, repository.ErrConflict) {
						continue
					}
					return err
				}
				for _, a := range man.Artifacts {
					_ = s.store.Delete(execCtx, a.ObjectKey)
				}
				if b.ManifestKey != "" {
					_ = s.store.Delete(execCtx, b.ManifestKey)
				}
				res.PrunedIDs = append(res.PrunedIDs, b.ID)
			}
			return nil
		})
		if err != nil {
			return res, err
		}
	} else {
		for _, b := range toPrune {
			res.PrunedIDs = append(res.PrunedIDs, b.ID)
		}
	}

	s.emitAudit(ctx, orgID, "backup.retention.enforce", "cluster", clusterID, "success", map[string]any{
		"dry_run": dryRun, "pruned": res.PrunedIDs, "kept_count": res.KeptCount,
	})
	return res, nil
}

func validateTargetDirSafe(dir string) error {
	cleaned := strings.TrimSpace(dir)
	if cleaned == "" {
		return fmt.Errorf("%w: target_dir is required", repository.ErrValidation)
	}
	if strings.ContainsRune(cleaned, 0) {
		return fmt.Errorf("%w: invalid NUL byte in target_dir", repository.ErrValidation)
	}
	// Reject URL-like targets.
	if u, err := url.Parse(cleaned); err == nil && u.Scheme != "" && len(u.Scheme) > 1 {
		return fmt.Errorf("%w: target_dir must be a local filesystem directory path", repository.ErrValidation)
	}
	return nil
}

func (s *Service) ExecuteRestore(ctx context.Context, orgID, clusterID string, req RestoreRequest) (repository.RestoreOperation, error) {
	mode := kvbackup.RestoreMode(strings.TrimSpace(req.Mode))
	if req.ValidateOnly || mode == "" {
		if req.ValidateOnly {
			mode = kvbackup.ModeValidationOnly
		} else {
			mode = kvbackup.ModeSingleNode
		}
	}
	switch mode {
	case kvbackup.ModeSingleNode, kvbackup.ModeNodeReplacement, kvbackup.ModeFullCluster, kvbackup.ModeShard, kvbackup.ModeValidationOnly:
	default:
		return repository.RestoreOperation{}, fmt.Errorf("%w: unsupported restore mode %q", repository.ErrValidation, mode)
	}
	if mode != kvbackup.ModeValidationOnly {
		if !req.OperatorConfirmed {
			return repository.RestoreOperation{}, fmt.Errorf("%w: operator_confirmed=true is required to materialize restore files", repository.ErrPreconditionFailed)
		}
		if err := validateTargetDirSafe(req.TargetDir); err != nil {
			return repository.RestoreOperation{}, err
		}
	}

	var targetHLC hlc.Timestamp
	var targetHLCStr string
	if req.TargetHLCPhysical > 0 || req.TargetHLCLogical > 0 || req.TargetHLCNodeID > 0 {
		targetHLC = hlc.Timestamp{Physical: req.TargetHLCPhysical, Logical: req.TargetHLCLogical, NodeID: req.TargetHLCNodeID}
		targetHLCStr = fmt.Sprintf("%d:%d:%d", targetHLC.Physical, targetHLC.Logical, targetHLC.NodeID)
	}

	var userID, keyID string
	if sc, ok := tenancy.FromContext(ctx); ok {
		userID = sc.ActorUserID
		keyID = sc.ActorAPIKeyID
	}

	reqHash := canonicalHash(struct {
		BackupID string
		Mode     kvbackup.RestoreMode
		Dir      string
		Idx      uint64
		HLC      string
	}{req.BackupID, mode, req.TargetDir, req.TargetIndex, targetHLCStr})

	op, created, err := s.backups.CreateRestoreIdempotent(ctx, repository.CreateRestoreInput{
		ID:                newOperationID("rst"),
		OrgID:             orgID,
		ClusterID:         clusterID,
		BackupID:          req.BackupID,
		Mode:              string(mode),
		TargetDir:         req.TargetDir,
		TargetNodeID:      req.TargetNodeID,
		TargetIndex:       req.TargetIndex,
		TargetHLC:         targetHLCStr,
		IdempotencyKey:    strings.TrimSpace(req.IdempotencyKey),
		RequestHash:       reqHash,
		InitiatedByUserID: userID,
		InitiatedByKeyID:  keyID,
	})
	if err != nil {
		return repository.RestoreOperation{}, err
	}
	if !created && (op.Status == repository.RestoreStatusCompleted || op.Status == repository.RestoreStatusFailed || op.Status == repository.RestoreStatusCancelled) {
		return op, nil
	}

	lockKey := "cluster:" + clusterID + ":backup"
	execErr := s.withLeasedExecution(ctx, lockKey, func(execCtx context.Context, fence int64) error {
		op, err = s.backups.TransitionRestoreState(execCtx, orgID, clusterID, op.ID, repository.RestoreStatusRequested, repository.RestoreStatusValidating, "", "", "", fence)
		if err != nil {
			return err
		}
		plan, err := s.engine.PlanRestore(execCtx, kvbackup.RestoreOptions{
			BackupID:    req.BackupID,
			Mode:        mode,
			TargetIndex: req.TargetIndex,
			TargetHLC:   targetHLC,
		})
		if err != nil {
			return err
		}
		planBytes, _ := json.Marshal(plan)
		op, err = s.backups.TransitionRestoreState(execCtx, orgID, clusterID, op.ID, repository.RestoreStatusValidating, repository.RestoreStatusValidated, string(planBytes), "", "", fence)
		if err != nil {
			return err
		}

		op, err = s.backups.TransitionRestoreState(execCtx, orgID, clusterID, op.ID, repository.RestoreStatusValidated, repository.RestoreStatusRestoring, "", "", "", fence)
		if err != nil {
			return err
		}
		report, err := s.engine.RestoreToDir(execCtx, kvbackup.RestoreOptions{
			BackupID:           req.BackupID,
			Mode:               mode,
			TargetDir:          req.TargetDir,
			OperatorConfirmed:  req.OperatorConfirmed,
			NewNodeID:          req.TargetNodeID,
			NewNodeAddr:        req.TargetNodeAddr,
			RewireToSingleNode: mode == kvbackup.ModeSingleNode || mode == kvbackup.ModeNodeReplacement,
			TargetIndex:        req.TargetIndex,
			TargetHLC:          targetHLC,
		})
		if err != nil {
			return err
		}
		repBytes, _ := json.Marshal(report)
		op, err = s.backups.TransitionRestoreState(execCtx, orgID, clusterID, op.ID, repository.RestoreStatusRestoring, repository.RestoreStatusCompleted, "", string(repBytes), "", fence)
		return err
	})
	if execErr != nil {
		_, _ = s.backups.TransitionRestoreState(context.Background(), orgID, clusterID, op.ID, "", repository.RestoreStatusFailed, "", "", execErr.Error(), op.FenceToken)
		s.emitAudit(ctx, orgID, "backup.restore", "restore", op.ID, "failure", map[string]any{"backup_id": req.BackupID, "mode": mode, "error": execErr.Error()})
		latest, gErr := s.backups.GetRestoreOperation(context.Background(), orgID, clusterID, op.ID)
		if gErr == nil {
			return latest, execErr
		}
		return op, execErr
	}
	s.emitAudit(ctx, orgID, "backup.restore", "restore", op.ID, "success", map[string]any{"backup_id": req.BackupID, "mode": mode, "cutoff_index": op.TargetIndex})
	return op, nil
}

func (s *Service) CancelRestore(ctx context.Context, orgID, clusterID, restoreID string) (repository.RestoreOperation, error) {
	op, err := s.backups.TransitionRestoreState(ctx, orgID, clusterID, restoreID, "", repository.RestoreStatusCancelled, "", "", "cancelled by operator", 0)
	if err == nil {
		s.emitAudit(ctx, orgID, "backup.restore.cancel", "restore", restoreID, "success", map[string]any{"cluster_id": clusterID})
	}
	return op, err
}

func (s *Service) GetRestoreOperation(ctx context.Context, orgID, clusterID, restoreID string) (repository.RestoreOperation, error) {
	return s.backups.GetRestoreOperation(ctx, orgID, clusterID, restoreID)
}

func (s *Service) ListRestoreOperations(ctx context.Context, orgID, clusterID string, limit int) ([]repository.RestoreOperation, error) {
	if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
		return nil, err
	}
	return s.backups.ListRestoreOperations(ctx, orgID, clusterID, limit)
}

func (s *Service) GetObservability(ctx context.Context, orgID, clusterID string) (repository.BackupObservabilitySummary, error) {
	if _, err := s.clusters.GetCluster(ctx, orgID, clusterID); err != nil {
		return repository.BackupObservabilitySummary{}, err
	}
	sum, err := s.backups.GetBackupObservability(ctx, orgID, clusterID)
	if err != nil {
		return sum, err
	}
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, lErr := s.store.List(probeCtx, "backups"); lErr != nil {
		sum.StorageHealthy = false
		sum.StorageStatus = "unreachable: " + lErr.Error()
		sum.Alerts = append(sum.Alerts, "Backup object storage unreachable")
	} else {
		sum.StorageHealthy = true
		sum.StorageStatus = "healthy (" + s.store.Kind() + ")"
	}
	return sum, nil
}
