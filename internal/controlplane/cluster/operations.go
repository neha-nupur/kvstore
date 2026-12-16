package cluster

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

// MemberInfo mirrors a Data Plane Raft configuration member.
type MemberInfo struct {
	NodeID uint64 `json:"node_id"`
	Addr   string `json:"addr"`
	Role   string `json:"role"`
}

// MembershipInfo mirrors the Data Plane's authoritative Raft membership state.
type MembershipInfo struct {
	Voters    []MemberInfo `json:"voters"`
	OldVoters []MemberInfo `json:"old_voters,omitempty"`
	Learners  []MemberInfo `json:"learners"`
	Joint     bool         `json:"joint"`
}

// ReplicationProgress mirrors leader-side replication tracking for one member.
type ReplicationProgress struct {
	NodeID     uint64 `json:"node_id"`
	Addr       string `json:"addr"`
	Role       string `json:"role"`
	MatchIndex uint64 `json:"match_index"`
	NextIndex  uint64 `json:"next_index"`
	Lag        uint64 `json:"lag"`
}

// LiveNodeStatus captures a live Data Plane /api/v1/status observation.
type LiveNodeStatus struct {
	NodeID              uint64
	Role                string
	Term                uint64
	Leader              uint64
	HasLeader           bool
	CommitIndex         uint64
	LastApplied         uint64
	LastLogIdx          uint64
	Config              string
	Membership          *MembershipInfo
	ReplicationProgress []ReplicationProgress
}

// AdminOutcome captures the response from an authenticated Data Plane admin call.
type AdminOutcome struct {
	OK                     bool            `json:"ok"`
	OperationID            string          `json:"operation_id,omitempty"`
	NodeID                 uint64          `json:"node_id,omitempty"`
	NewLeader              uint64          `json:"new_leader,omitempty"`
	Term                   uint64          `json:"term,omitempty"`
	LeadershipTransferred  bool            `json:"leadership_transferred,omitempty"`
	Removed                bool            `json:"removed,omitempty"`
	RequiresReconciliation bool            `json:"requires_reconciliation,omitempty"`
	Status                 string          `json:"status,omitempty"`
	NextStep               string          `json:"next_step,omitempty"`
	PeerRemovalError       string          `json:"peer_removal_error,omitempty"`
	Membership             *MembershipInfo `json:"membership,omitempty"`
	Ambiguous              bool            `json:"-"` // true for network/timeout/5xx where Raft commit state is unknown
}

// DataPlaneAdmin abstracts authenticated Data Plane cluster administration and status queries.
type DataPlaneAdmin interface {
	FetchNodeStatus(ctx context.Context, httpEndpoint string) (LiveNodeStatus, error)
	AddLearner(ctx context.Context, leaderHTTP, opID string, nodeID uint64, addr string) (AdminOutcome, error)
	PromoteLearner(ctx context.Context, leaderHTTP, opID string, nodeID uint64) (AdminOutcome, error)
	RemoveMember(ctx context.Context, leaderHTTP, opID string, nodeID uint64) (AdminOutcome, error)
	TransferLeadership(ctx context.Context, leaderHTTP, opID string, target uint64) (AdminOutcome, error)
	DrainMember(ctx context.Context, leaderHTTP, opID string, nodeID, transferTo uint64) (AdminOutcome, error)
}

// SubmitOperationInput represents a validated membership operation request.
type SubmitOperationInput struct {
	OpType           repository.ClusterOpType `json:"op_type"`
	TargetNodeID     string                   `json:"target_node_id,omitempty"`
	TargetRaftNodeID int64                    `json:"target_raft_node_id,omitempty"`
	TargetAddr       string                   `json:"target_addr,omitempty"`
	TransferTo       int64                    `json:"transfer_to,omitempty"`
	IdempotencyKey   string                   `json:"idempotency_key"`
	TimeoutSeconds   int                      `json:"timeout_seconds,omitempty"`
}

type operationRequestRecord struct {
	OpType           repository.ClusterOpType `json:"op_type"`
	TargetNodeID     string                   `json:"target_node_id,omitempty"`
	TargetRaftNodeID int64                    `json:"target_raft_node_id"`
	TargetAddr       string                   `json:"target_addr,omitempty"`
	TransferTo       int64                    `json:"transfer_to,omitempty"`
	BaselineLeaderID uint64                   `json:"baseline_leader_id,omitempty"`
	BaselineTerm     uint64                   `json:"baseline_term,omitempty"`
}

// OperationCoordinatorOptions configures durable leasing, timeouts, and logging.
type OperationCoordinatorOptions struct {
	WorkerID             string
	LeaseTTL             time.Duration
	DefaultTimeout       time.Duration
	CatchupTimeout       time.Duration
	VerifyTimeout        time.Duration
	IdempotencyTTL       time.Duration
	ReconcileConcurrency int
	Logger               *slog.Logger
	DisableAsyncStart    bool // useful in unit tests that drive execution/recovery explicitly
}

type reconcileBackoffState struct {
	failures    int
	nextRetryAt time.Time
}

// OperationCoordinator orchestrates durable, lease-locked, reconcilable cluster
// membership operations on top of Task 5.3 Data Plane admin APIs.
type OperationCoordinator struct {
	clusters repository.ClusterRepository
	ops      repository.OperationRepository
	audit    repository.SecurityRepository
	dp       DataPlaneAdmin

	workerID       string
	leaseTTL       time.Duration
	defaultTimeout time.Duration
	catchupTimeout time.Duration
	verifyTimeout  time.Duration
	idemTTL        time.Duration
	recConc        int
	logger         *slog.Logger
	disableAsync   bool

	mu                sync.Mutex
	activeCanc        map[string]context.CancelFunc
	recCancel         context.CancelFunc
	recRunning        bool
	reconcileInFlight map[string]struct{}
	reconcileBackoff  map[string]reconcileBackoffState
	wg                sync.WaitGroup
	stopped           bool
}

// NewOperationCoordinator constructs a Cluster Operation Coordinator.
func NewOperationCoordinator(
	clusters repository.ClusterRepository,
	ops repository.OperationRepository,
	audit repository.SecurityRepository,
	dp DataPlaneAdmin,
	opts OperationCoordinatorOptions,
) *OperationCoordinator {
	workerID := strings.TrimSpace(opts.WorkerID)
	if workerID == "" {
		workerID = fmt.Sprintf("kvcontrol-%d", time.Now().UTC().UnixNano())
	}
	leaseTTL := opts.LeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = 30 * time.Second
	}
	defTimeout := opts.DefaultTimeout
	if defTimeout <= 0 {
		defTimeout = 60 * time.Second
	}
	catchup := opts.CatchupTimeout
	if catchup <= 0 {
		catchup = 15 * time.Second
	}
	verify := opts.VerifyTimeout
	if verify <= 0 {
		verify = 10 * time.Second
	}
	idemTTL := opts.IdempotencyTTL
	if idemTTL <= 0 {
		idemTTL = 24 * time.Hour
	}
	recConc := opts.ReconcileConcurrency
	if recConc <= 0 {
		recConc = 4
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &OperationCoordinator{
		clusters:          clusters,
		ops:               ops,
		audit:             audit,
		dp:                dp,
		workerID:          workerID,
		leaseTTL:          leaseTTL,
		defaultTimeout:    defTimeout,
		catchupTimeout:    catchup,
		verifyTimeout:     verify,
		idemTTL:           idemTTL,
		recConc:           recConc,
		logger:            logger,
		disableAsync:      opts.DisableAsyncStart,
		activeCanc:        make(map[string]context.CancelFunc),
		reconcileInFlight: make(map[string]struct{}),
		reconcileBackoff:  make(map[string]reconcileBackoffState),
	}
}

// Stop cancels in-flight local worker contexts and background reconciler loops
// (leaving unresolved work safely recoverable via lease expiry/reconciliation)
// and waits for all active goroutines to exit cleanly.
func (c *OperationCoordinator) Stop() {
	c.mu.Lock()
	c.stopped = true
	if c.recCancel != nil {
		c.recCancel()
		c.recCancel = nil
	}
	for _, cancel := range c.activeCanc {
		cancel()
	}
	c.mu.Unlock()
	c.wg.Wait()
}

func (c *OperationCoordinator) emitAudit(ctx context.Context, orgID, eventType, opID, outcome, meta string) {
	if c.audit == nil {
		return
	}
	var actorUserID, actorKeyID string
	if scope, ok := tenancy.FromContext(ctx); ok {
		actorUserID = scope.ActorUserID
		actorKeyID = scope.ActorAPIKeyID
	}
	_ = c.audit.AppendAuditEvent(ctx, repository.AuditEvent{
		OrgID:         orgID,
		ActorUserID:   actorUserID,
		ActorAPIKeyID: actorKeyID,
		EventType:     eventType,
		ResourceType:  "cluster_operation",
		ResourceID:    opID,
		Outcome:       outcome,
		MetadataJSON:  meta,
	})
}

func validateIdempotencyKey(raw string) (string, error) {
	k := strings.TrimSpace(raw)
	if k == "" || len(k) > 128 {
		return "", fmt.Errorf("%w: idempotency_key must be 1-128 characters", repository.ErrValidation)
	}
	for i := 0; i < len(k); i++ {
		ch := k[i]
		if ch < 0x21 || ch > 0x7e {
			return "", fmt.Errorf("%w: idempotency_key must contain printable non-whitespace ASCII characters", repository.ErrValidation)
		}
	}
	return k, nil
}

func canonicalOperationRequest(in SubmitOperationInput, resolvedRaftID int64, targetAddr string) (string, string, error) {
	rec := operationRequestRecord{
		OpType:           in.OpType,
		TargetNodeID:     strings.TrimSpace(in.TargetNodeID),
		TargetRaftNodeID: resolvedRaftID,
		TargetAddr:       strings.TrimSpace(targetAddr),
		TransferTo:       in.TransferTo,
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return "", "", err
	}
	sum := sha256.Sum256(raw)
	return string(raw), hex.EncodeToString(sum[:]), nil
}

// SubmitOperation validates inputs, resolves target node identity, enforces
// database-backed idempotency and single-active-operation locking, persists
// the durable operation record, and dispatches execution asynchronously
// (unless DisableAsyncStart is set).
func (c *OperationCoordinator) SubmitOperation(ctx context.Context, orgID, clusterID string, in SubmitOperationInput) (repository.ClusterOperation, bool, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.ClusterOperation{}, false, err
	}
	if !repository.IsValidClusterOpType(in.OpType) {
		return repository.ClusterOperation{}, false, fmt.Errorf("%w: unsupported operation type %q", repository.ErrValidation, in.OpType)
	}
	idemKey, err := validateIdempotencyKey(in.IdempotencyKey)
	if err != nil {
		return repository.ClusterOperation{}, false, err
	}

	targetRaftID := in.TargetRaftNodeID
	targetAddr := strings.TrimSpace(in.TargetAddr)
	if strings.TrimSpace(in.TargetNodeID) != "" {
		rn, err := c.clusters.GetClusterNode(ctx, orgID, clusterID, strings.TrimSpace(in.TargetNodeID))
		if err != nil {
			return repository.ClusterOperation{}, false, err
		}
		if targetRaftID == 0 {
			targetRaftID = rn.RaftNodeID
		} else if targetRaftID != rn.RaftNodeID {
			return repository.ClusterOperation{}, false, fmt.Errorf("%w: target_raft_node_id %d does not match registered node %s (%d)", repository.ErrValidation, targetRaftID, rn.ID, rn.RaftNodeID)
		}
		if targetAddr == "" {
			targetAddr = rn.TCPAddr
		}
	}

	if targetRaftID <= 0 {
		return repository.ClusterOperation{}, false, fmt.Errorf("%w: target_raft_node_id must be a positive integer", repository.ErrValidation)
	}
	if in.OpType == repository.OpAddLearner {
		host, port, splitErr := net.SplitHostPort(targetAddr)
		if splitErr != nil || strings.TrimSpace(host) == "" || strings.TrimSpace(port) == "" {
			return repository.ClusterOperation{}, false, fmt.Errorf("%w: target_addr must be a valid host:port for add_learner", repository.ErrValidation)
		}
	}
	if in.TransferTo < 0 {
		return repository.ClusterOperation{}, false, fmt.Errorf("%w: transfer_to must be non-negative", repository.ErrValidation)
	}
	if in.OpType == repository.OpDrainMember && in.TransferTo == targetRaftID {
		return repository.ClusterOperation{}, false, fmt.Errorf("%w: transfer_to must differ from target_raft_node_id", repository.ErrValidation)
	}

	timeout := c.defaultTimeout
	if in.TimeoutSeconds > 0 {
		if in.TimeoutSeconds < 5 || in.TimeoutSeconds > 300 {
			return repository.ClusterOperation{}, false, fmt.Errorf("%w: timeout_seconds must be between 5 and 300", repository.ErrValidation)
		}
		timeout = time.Duration(in.TimeoutSeconds) * time.Second
	}

	reqJSON, reqHash, err := canonicalOperationRequest(in, targetRaftID, targetAddr)
	if err != nil {
		return repository.ClusterOperation{}, false, err
	}

	var actorUserID, actorKeyID string
	if scope, ok := tenancy.FromContext(ctx); ok {
		actorUserID = scope.ActorUserID
		actorKeyID = scope.ActorAPIKeyID
	}

	op, created, err := c.ops.CreateOrGetClusterOperation(ctx, orgID, clusterID, repository.CreateClusterOperationInput{
		TargetNodeID:      strings.TrimSpace(in.TargetNodeID),
		TargetRaftNodeID:  targetRaftID,
		OpType:            in.OpType,
		RequestedJSON:     reqJSON,
		RequestHash:       reqHash,
		IdempotencyKey:    idemKey,
		IdempotencyTTL:    c.idemTTL,
		DeadlineAt:        time.Now().UTC().Add(timeout),
		InitiatedByUserID: actorUserID,
		InitiatedByKeyID:  actorKeyID,
	})
	if err != nil {
		return repository.ClusterOperation{}, false, err
	}
	if !created {
		return op, false, nil
	}

	c.logger.Info("cluster operation accepted",
		slog.String("operation_id", op.ID),
		slog.String("org_id", op.OrgID),
		slog.String("cluster_id", op.ClusterID),
		slog.String("op_type", string(op.OpType)),
		slog.Int64("target_raft_node_id", op.TargetRaftNodeID),
	)
	c.emitAudit(ctx, orgID, "cluster_operation.accepted", op.ID, "success", fmt.Sprintf(`{"cluster_id":%q,"op_type":%q,"target_raft_node_id":%d}`, clusterID, op.OpType, op.TargetRaftNodeID))

	if !c.disableAsync {
		c.dispatchAsync(op, ctx)
	}
	return op, true, nil
}

func (c *OperationCoordinator) dispatchAsync(op repository.ClusterOperation, parentCtx context.Context) {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	bgCtx := tenancy.WithScope(context.Background(), tenancy.Scope{
		OrgID:         op.OrgID,
		ActorUserID:   op.InitiatedByUserID,
		ActorAPIKeyID: op.InitiatedByKeyID,
		AuthType:      "system",
	})
	if scope, ok := tenancy.FromContext(parentCtx); ok && scope.OrgID == op.OrgID {
		bgCtx = tenancy.WithScope(context.Background(), scope)
	}
	runCtx, cancel := context.WithCancel(bgCtx)
	c.activeCanc[op.ID] = cancel
	c.wg.Add(1)
	c.mu.Unlock()

	go func() {
		defer c.wg.Done()
		defer func() {
			cancel()
			c.mu.Lock()
			delete(c.activeCanc, op.ID)
			c.mu.Unlock()
		}()
		_, _ = c.ExecuteOperation(runCtx, op.OrgID, op.ClusterID, op.ID)
	}()
}

// GetOperation retrieves a tenant-scoped cluster operation.
func (c *OperationCoordinator) GetOperation(ctx context.Context, orgID, clusterID, opID string) (repository.ClusterOperation, error) {
	return c.ops.GetClusterOperation(ctx, orgID, clusterID, opID)
}

// ListOperations lists paginated operations for a tenant-scoped cluster.
func (c *OperationCoordinator) ListOperations(ctx context.Context, orgID, clusterID string, filter repository.OperationFilter, opts repository.ListOptions) (repository.Page[repository.ClusterOperation], error) {
	return c.ops.ListClusterOperations(ctx, orgID, clusterID, filter, opts)
}

// CancelOperation cancels an operation only before an irreversible Raft
// transition has begun.
func (c *OperationCoordinator) CancelOperation(ctx context.Context, orgID, clusterID, opID string) (repository.ClusterOperation, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.ClusterOperation{}, err
	}
	op, err := c.ops.GetClusterOperation(ctx, orgID, clusterID, opID)
	if err != nil {
		return repository.ClusterOperation{}, err
	}
	if op.State.IsTerminal() {
		return repository.ClusterOperation{}, fmt.Errorf("%w: operation %s is already terminal (%s)", repository.ErrConflict, op.ID, op.State)
	}
	if !op.State.IsCancellable() {
		return repository.ClusterOperation{}, fmt.Errorf("%w: cannot cancel operation %s in state %s after Raft transition has started", repository.ErrConflict, op.ID, op.State)
	}

	c.mu.Lock()
	cancelFn := c.activeCanc[op.ID]
	c.mu.Unlock()
	if cancelFn != nil {
		cancelFn()
	}

	lease, err := c.ops.AcquireOperationLease(ctx, clusterID, op.ID, c.workerID+"-cancel", c.leaseTTL)
	if err != nil {
		return repository.ClusterOperation{}, err
	}
	defer func() { _ = c.ops.ReleaseOperationLease(context.Background(), clusterID, op.ID, lease.FenceToken) }()

	// Re-check state under lease in case the worker crossed into an irreversible step.
	fresh, err := c.ops.GetClusterOperation(ctx, orgID, clusterID, opID)
	if err != nil {
		return repository.ClusterOperation{}, err
	}
	if !fresh.State.IsCancellable() {
		return repository.ClusterOperation{}, fmt.Errorf("%w: operation %s moved to non-cancellable state %s", repository.ErrConflict, fresh.ID, fresh.State)
	}

	code := "cancelled_by_operator"
	msg := "operation cancelled before Raft membership mutation"
	updated, err := c.ops.TransitionClusterOperation(ctx, orgID, clusterID, op.ID, repository.OperationTransition{
		ExpectedFenceToken: lease.FenceToken,
		RequireFenceMatch:  true,
		NextState:          repository.OpStateCancelled,
		FailureCode:        &code,
		FailureMessage:     &msg,
		SetCompletedAt:     true,
	})
	if err != nil {
		return repository.ClusterOperation{}, err
	}
	c.logger.Info("cluster operation cancelled", slog.String("operation_id", op.ID), slog.String("cluster_id", clusterID))
	c.emitAudit(ctx, orgID, "cluster_operation.cancelled", op.ID, "success", fmt.Sprintf(`{"cluster_id":%q}`, clusterID))
	return updated, nil
}

// ExecuteOperation runs the state machine for a newly accepted operation under
// a renewable durable cluster lease with fencing-token protection.
func (c *OperationCoordinator) ExecuteOperation(ctx context.Context, orgID, clusterID, opID string) (repository.ClusterOperation, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.ClusterOperation{}, err
	}

	lease, err := c.ops.AcquireOperationLease(ctx, clusterID, opID, c.workerID, c.leaseTTL)
	if err != nil {
		return repository.ClusterOperation{}, err
	}
	defer func() { _ = c.ops.ReleaseOperationLease(context.Background(), clusterID, opID, lease.FenceToken) }()

	op, err := c.ops.GetClusterOperation(ctx, orgID, clusterID, opID)
	if err != nil {
		return repository.ClusterOperation{}, err
	}
	if op.State.IsTerminal() {
		return op, nil
	}
	if op.State != repository.OpStateAccepted {
		// Already progressed beyond accepted (e.g. crash recovery) — reconcile instead of replaying!
		return c.reconcileUnderLease(ctx, op, lease.FenceToken)
	}

	execCtx, execCancel := context.WithDeadline(ctx, op.DeadlineAt)
	defer execCancel()

	// Renew lease periodically; abort local execution immediately if fenced out.
	renewDone := make(chan struct{})
	go func() {
		defer close(renewDone)
		interval := c.leaseTTL / 3
		if interval < 50*time.Millisecond {
			interval = 50 * time.Millisecond
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-execCtx.Done():
				return
			case <-ticker.C:
				if _, err := c.ops.RenewOperationLease(execCtx, clusterID, opID, c.workerID, lease.FenceToken, c.leaseTTL); err != nil {
					c.logger.Warn("cluster operation lease renewal failed; aborting worker",
						slog.String("operation_id", opID), slog.Int64("fence_token", lease.FenceToken), slog.String("error", err.Error()))
					execCancel()
					return
				}
			}
		}
	}()
	defer func() {
		execCancel()
		<-renewDone
	}()

	var req operationRequestRecord
	_ = json.Unmarshal([]byte(op.RequestedJSON), &req)

	op, err = c.ops.TransitionClusterOperation(execCtx, orgID, clusterID, opID, repository.OperationTransition{
		ExpectedFenceToken: lease.FenceToken,
		RequireFenceMatch:  true,
		NextState:          repository.OpStateRunning,
		IncrementAttempt:   true,
		SetStartedAt:       true,
	})
	if err != nil {
		return op, err
	}

	// Pre-check live cluster status and quorum preconditions before any Raft call.
	cfg, nodes, obs, err := c.observeCluster(execCtx, orgID, clusterID)
	if err != nil {
		if errors.Is(execCtx.Err(), context.Canceled) {
			return op, execCtx.Err()
		}
		return c.failBeforeRaft(execCtx, op, lease.FenceToken, "observation_failed", err.Error())
	}
	leaderObs, obsErr := selectAuthoritativeLeader(obs)
	if obsErr != nil {
		return c.failBeforeRaft(execCtx, op, lease.FenceToken, "no_healthy_leader", obsErr.Error())
	}
	if leaderObs.Status.Membership == nil {
		return c.failBeforeRaft(execCtx, op, lease.FenceToken, "unsupported_status", "leader /api/v1/status did not include structured membership")
	}
	if leaderObs.Status.Membership.Joint {
		return c.failBeforeRaft(execCtx, op, lease.FenceToken, "joint_in_progress", "cluster has an active joint consensus transition")
	}

	if err := c.validatePreconditions(cfg, nodes, obs, leaderObs, op, req); err != nil {
		return c.failBeforeRaft(execCtx, op, lease.FenceToken, "precondition_failed", err.Error())
	}

	// For promote_learner, wait for replication catch-up before proposing joint promotion.
	if op.OpType == repository.OpPromoteLearner {
		op, err = c.ops.TransitionClusterOperation(execCtx, orgID, clusterID, opID, repository.OperationTransition{
			ExpectedFenceToken: lease.FenceToken,
			RequireFenceMatch:  true,
			NextState:          repository.OpStateWaitingForCatchup,
		})
		if err != nil {
			return op, err
		}
		if err := c.waitForLearnerCatchup(execCtx, leaderObs.HTTPAddr, uint64(op.TargetRaftNodeID)); err != nil {
			if errors.Is(err, context.Canceled) {
				return op, err
			}
			return c.failBeforeRaft(execCtx, op, lease.FenceToken, "learner_not_caught_up", err.Error())
		}
	}

	// Record authoritative baseline term/leader before issuing irreversible Raft mutation.
	req.BaselineLeaderID = leaderObs.Status.NodeID
	req.BaselineTerm = leaderObs.Status.Term
	reqBytes, _ := json.Marshal(req)
	reqStr := string(reqBytes)
	cfgBytes, _ := json.Marshal(leaderObs.Status.Membership)
	cfgStr := string(cfgBytes)
	raftTerm := leaderObs.Status.Term

	nextExecState := repository.OpStateApplyingMembershipChange
	if op.OpType == repository.OpTransferLeadership || (op.OpType == repository.OpDrainMember && uint64(op.TargetRaftNodeID) == leaderObs.Status.NodeID) {
		nextExecState = repository.OpStateTransferringLeadership
	}
	op, err = c.ops.TransitionClusterOperation(execCtx, orgID, clusterID, opID, repository.OperationTransition{
		ExpectedFenceToken: lease.FenceToken,
		RequireFenceMatch:  true,
		NextState:          nextExecState,
		RequestedJSON:      &reqStr,
		RaftTerm:           &raftTerm,
		ObservedConfigJSON: &cfgStr,
	})
	if err != nil {
		return op, err
	}

	// Execute Data Plane administrative RPC using HMAC-signed dataplane.Client.
	outcome, dpErr := c.invokeDataPlaneOp(execCtx, leaderObs.HTTPAddr, op, req)
	if dpErr != nil {
		if errors.Is(execCtx.Err(), context.Canceled) {
			return op, execCtx.Err()
		}
		if outcome.Ambiguous || errors.Is(dpErr, context.DeadlineExceeded) {
			return c.moveToPendingReconciliation(op, lease.FenceToken, "dataplane dispatch outcome uncertain: "+dpErr.Error(), leaderObs.Status.Term, leaderObs.Status.Membership)
		}
		// Even on non-200 HTTP errors, verify against live Raft before failing in case an entry committed concurrently.
		return c.verifyOrReconcile(execCtx, op, req, lease.FenceToken, dpErr)
	}

	// If drain transferred leadership from an active leader without removing it yet
	// (e.g. Data Plane peer HTTP was not configured on kvnode), complete removal
	// through the verified new leader using Control Plane's registered node endpoints.
	if op.OpType == repository.OpDrainMember && outcome.LeadershipTransferred && !outcome.Removed {
		newLeaderID := outcome.NewLeader
		newLeaderHTTP := findNodeHTTPAddr(nodes, newLeaderID)
		if newLeaderID != 0 && newLeaderID != uint64(op.TargetRaftNodeID) && newLeaderHTTP != "" {
			op, err = c.ops.TransitionClusterOperation(execCtx, orgID, clusterID, opID, repository.OperationTransition{
				ExpectedFenceToken: lease.FenceToken,
				RequireFenceMatch:  true,
				NextState:          repository.OpStateApplyingMembershipChange,
			})
			if err != nil {
				return op, err
			}
			_, remErr := c.dp.RemoveMember(execCtx, newLeaderHTTP, op.ID, uint64(op.TargetRaftNodeID))
			if remErr != nil {
				if errors.Is(execCtx.Err(), context.Canceled) {
					return op, execCtx.Err()
				}
				return c.verifyOrReconcile(execCtx, op, req, lease.FenceToken, remErr)
			}
		} else {
			return c.moveToPendingReconciliation(op, lease.FenceToken, "drain transferred leadership to new leader, but target member removal has not been verified/completed", leaderObs.Status.Term, leaderObs.Status.Membership)
		}
	}

	op, err = c.ops.TransitionClusterOperation(execCtx, orgID, clusterID, opID, repository.OperationTransition{
		ExpectedFenceToken: lease.FenceToken,
		RequireFenceMatch:  true,
		NextState:          repository.OpStateVerifying,
	})
	if err != nil {
		return op, err
	}

	return c.verifyAndFinalize(execCtx, op, req, lease.FenceToken)
}

type nodeLiveObs struct {
	Node     repository.ClusterNode
	HTTPAddr string
	Status   LiveNodeStatus
	Err      error
}

func (c *OperationCoordinator) observeCluster(ctx context.Context, orgID, clusterID string) (repository.Cluster, []repository.ClusterNode, []nodeLiveObs, error) {
	cfg, err := c.clusters.GetCluster(ctx, orgID, clusterID)
	if err != nil {
		return repository.Cluster{}, nil, nil, err
	}
	page, err := c.clusters.ListClusterNodes(ctx, orgID, clusterID, repository.ListOptions{Limit: 100})
	if err != nil {
		return repository.Cluster{}, nil, nil, err
	}
	active := make([]repository.ClusterNode, 0, len(page.Items))
	for _, n := range page.Items {
		if n.Status != "removed" {
			active = append(active, n)
		}
	}
	obs := make([]nodeLiveObs, len(active))
	var wg sync.WaitGroup
	for i, rn := range active {
		wg.Add(1)
		go func(idx int, node repository.ClusterNode) {
			defer wg.Done()
			item := nodeLiveObs{Node: node, HTTPAddr: strings.TrimSpace(node.HTTPAddr)}
			if item.HTTPAddr == "" {
				item.Err = errors.New("node http_addr is not configured")
				obs[idx] = item
				return
			}
			probeCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			st, err := c.dp.FetchNodeStatus(probeCtx, item.HTTPAddr)
			cancel()
			if err != nil {
				item.Err = err
			} else if st.NodeID != uint64(node.RaftNodeID) {
				item.Err = fmt.Errorf("unexpected node_id %d (expected %d)", st.NodeID, node.RaftNodeID)
			} else {
				item.Status = st
			}
			obs[idx] = item
		}(i, rn)
	}
	wg.Wait()
	return cfg, active, obs, nil
}

func selectAuthoritativeLeader(obs []nodeLiveObs) (nodeLiveObs, error) {
	var leaders []nodeLiveObs
	for _, o := range obs {
		if o.Err != nil {
			continue
		}
		if strings.EqualFold(o.Status.Role, "leader") {
			if o.Status.Membership == nil || !membershipHasVoter(o.Status.Membership, o.Status.NodeID) {
				continue
			}
			leaders = append(leaders, o)
		}
	}
	if len(leaders) == 0 {
		return nodeLiveObs{}, errors.New("no authoritative Raft voter leader observed")
	}
	if len(leaders) > 1 {
		// If multiple nodes claim leader at different terms, reject unless strictly higher term is clearly unanimous; fail closed on split-brain.
		return nodeLiveObs{}, fmt.Errorf("conflicting leaders observed (%d)", len(leaders))
	}
	return leaders[0], nil
}

func findNodeHTTPAddr(nodes []repository.ClusterNode, raftID uint64) string {
	for _, n := range nodes {
		if uint64(n.RaftNodeID) == raftID && strings.TrimSpace(n.HTTPAddr) != "" {
			return strings.TrimSpace(n.HTTPAddr)
		}
	}
	return ""
}

func membershipHasVoter(m *MembershipInfo, id uint64) bool {
	if m == nil {
		return false
	}
	for _, v := range m.Voters {
		if v.NodeID == id {
			return true
		}
	}
	if m.Joint {
		for _, v := range m.OldVoters {
			if v.NodeID == id {
				return true
			}
		}
	}
	return false
}

func membershipHasLearner(m *MembershipInfo, id uint64) bool {
	if m == nil {
		return false
	}
	for _, l := range m.Learners {
		if l.NodeID == id {
			return true
		}
	}
	return false
}

func membershipHasMember(m *MembershipInfo, id uint64) bool {
	return membershipHasVoter(m, id) || membershipHasLearner(m, id)
}

func validateLiveRemovalQuorum(obs []nodeLiveObs, leaderObs nodeLiveObs, targetID uint64) error {
	m := leaderObs.Status.Membership
	totalVoters := len(m.Voters)
	if totalVoters <= 1 {
		return errors.New("cannot remove or drain the last voter from the cluster")
	}

	voterSet := make(map[uint64]bool, totalVoters)
	for _, v := range m.Voters {
		voterSet[v.NodeID] = true
	}

	var healthyVoters, healthyRemaining int
	for _, o := range obs {
		id := uint64(o.Node.RaftNodeID)
		if o.Err != nil || !voterSet[id] {
			continue
		}
		role := strings.ToLower(strings.TrimSpace(o.Status.Role))
		if role != "leader" && role != "follower" {
			continue
		}
		healthyVoters++
		if id != targetID {
			healthyRemaining++
		}
	}
	// If registered nodes metadata didn't cover every voter in m.Voters, count leader at minimum.
	if healthyVoters == 0 {
		healthyVoters = 1
		if leaderObs.Status.NodeID != targetID {
			healthyRemaining = 1
		}
	}

	curQuorum := totalVoters/2 + 1
	if healthyVoters < curQuorum {
		return fmt.Errorf("%w: insufficient healthy voters (%d/%d; quorum requires %d)", repository.ErrPreconditionFailed, healthyVoters, totalVoters, curQuorum)
	}
	remVoters := totalVoters - 1
	remQuorum := remVoters/2 + 1
	if healthyRemaining < remQuorum {
		return fmt.Errorf("%w: removing voter %d would leave %d/%d healthy voters (quorum requires %d)", repository.ErrPreconditionFailed, targetID, healthyRemaining, remVoters, remQuorum)
	}
	return nil
}

func (c *OperationCoordinator) validatePreconditions(
	_ repository.Cluster,
	_ []repository.ClusterNode,
	obs []nodeLiveObs,
	leaderObs nodeLiveObs,
	op repository.ClusterOperation,
	req operationRequestRecord,
) error {
	m := leaderObs.Status.Membership
	targetID := uint64(op.TargetRaftNodeID)

	switch op.OpType {
	case repository.OpAddLearner:
		if membershipHasMember(m, targetID) {
			return fmt.Errorf("raft node %d is already a cluster member", targetID)
		}
	case repository.OpPromoteLearner:
		if membershipHasVoter(m, targetID) {
			return fmt.Errorf("raft node %d is already a voter", targetID)
		}
		if !membershipHasLearner(m, targetID) {
			return fmt.Errorf("raft node %d is not a learner in committed configuration", targetID)
		}
	case repository.OpRemoveMember:
		if !membershipHasMember(m, targetID) {
			return fmt.Errorf("raft node %d is not a cluster member", targetID)
		}
		if membershipHasVoter(m, targetID) {
			if targetID == leaderObs.Status.NodeID {
				return errors.New("cannot remove active leader directly; use drain_member")
			}
			if err := validateLiveRemovalQuorum(obs, leaderObs, targetID); err != nil {
				return err
			}
		}
	case repository.OpTransferLeadership:
		if targetID == leaderObs.Status.NodeID {
			return errors.New("target is already the active leader")
		}
		if membershipHasLearner(m, targetID) || !membershipHasVoter(m, targetID) {
			return fmt.Errorf("transfer target %d must be a voting member", targetID)
		}
	case repository.OpDrainMember:
		if !membershipHasMember(m, targetID) {
			return fmt.Errorf("raft node %d is not a cluster member", targetID)
		}
		if membershipHasVoter(m, targetID) {
			if req.TransferTo > 0 && !membershipHasVoter(m, uint64(req.TransferTo)) {
				return fmt.Errorf("transfer_to node %d must be a voting member", req.TransferTo)
			}
			if err := validateLiveRemovalQuorum(obs, leaderObs, targetID); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *OperationCoordinator) waitForLearnerCatchup(ctx context.Context, leaderHTTP string, learnerID uint64) error {
	waitCtx, cancel := context.WithTimeout(ctx, c.catchupTimeout)
	defer cancel()

	backoff := 80 * time.Millisecond
	for {
		st, err := c.dp.FetchNodeStatus(waitCtx, leaderHTTP)
		if err == nil && strings.EqualFold(st.Role, "leader") {
			for _, rp := range st.ReplicationProgress {
				if rp.NodeID == learnerID && rp.MatchIndex >= st.CommitIndex && st.CommitIndex > 0 {
					return nil
				}
			}
		}
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("learner %d did not catch up to commit_index before timeout: %w", learnerID, waitCtx.Err())
		case <-time.After(backoff):
			if backoff < 300*time.Millisecond {
				backoff += 40 * time.Millisecond
			}
		}
	}
}

func (c *OperationCoordinator) invokeDataPlaneOp(ctx context.Context, leaderHTTP string, op repository.ClusterOperation, req operationRequestRecord) (AdminOutcome, error) {
	switch op.OpType {
	case repository.OpAddLearner:
		return c.dp.AddLearner(ctx, leaderHTTP, op.ID, uint64(op.TargetRaftNodeID), req.TargetAddr)
	case repository.OpPromoteLearner:
		return c.dp.PromoteLearner(ctx, leaderHTTP, op.ID, uint64(op.TargetRaftNodeID))
	case repository.OpRemoveMember:
		return c.dp.RemoveMember(ctx, leaderHTTP, op.ID, uint64(op.TargetRaftNodeID))
	case repository.OpTransferLeadership:
		return c.dp.TransferLeadership(ctx, leaderHTTP, op.ID, uint64(op.TargetRaftNodeID))
	case repository.OpDrainMember:
		return c.dp.DrainMember(ctx, leaderHTTP, op.ID, uint64(op.TargetRaftNodeID), uint64(req.TransferTo))
	default:
		return AdminOutcome{}, fmt.Errorf("unsupported operation type %q", op.OpType)
	}
}

func (c *OperationCoordinator) failBeforeRaft(ctx context.Context, op repository.ClusterOperation, fenceToken int64, code, msg string) (repository.ClusterOperation, error) {
	updated, err := c.ops.TransitionClusterOperation(context.Background(), op.OrgID, op.ClusterID, op.ID, repository.OperationTransition{
		ExpectedFenceToken: fenceToken,
		RequireFenceMatch:  true,
		NextState:          repository.OpStateFailed,
		FailureCode:        &code,
		FailureMessage:     &msg,
		SetCompletedAt:     true,
	})
	if err != nil {
		return op, err
	}
	c.logger.Warn("cluster operation failed before Raft mutation",
		slog.String("operation_id", op.ID), slog.String("code", code), slog.String("error", msg))
	c.emitAudit(ctx, op.OrgID, "cluster_operation.failed", op.ID, "failure", fmt.Sprintf(`{"code":%q}`, code))
	return updated, nil
}

func (c *OperationCoordinator) moveToPendingReconciliation(op repository.ClusterOperation, fenceToken int64, reason string, term uint64, m *MembershipInfo) (repository.ClusterOperation, error) {
	now := time.Now().UTC()
	var cfgPtr *string
	if m != nil {
		b, _ := json.Marshal(m)
		s := string(b)
		cfgPtr = &s
	}
	var termPtr *uint64
	if term > 0 {
		termPtr = &term
	}
	resBytes, _ := json.Marshal(map[string]any{
		"requires_reconciliation": true,
		"reason":                  reason,
	})
	resStr := string(resBytes)
	updated, err := c.ops.TransitionClusterOperation(context.Background(), op.OrgID, op.ClusterID, op.ID, repository.OperationTransition{
		ExpectedFenceToken: fenceToken,
		RequireFenceMatch:  true,
		NextState:          repository.OpStatePendingReconciliation,
		ResultJSON:         &resStr,
		ReconcileReason:    &reason,
		ReconciledAt:       &now,
		RaftTerm:           termPtr,
		ObservedConfigJSON: cfgPtr,
	})
	if err != nil {
		return op, err
	}
	c.logger.Warn("cluster operation pending reconciliation",
		slog.String("operation_id", op.ID), slog.String("reason", reason))
	c.emitAudit(context.Background(), op.OrgID, "cluster_operation.pending_reconciliation", op.ID, "pending", fmt.Sprintf(`{"reason":%q}`, reason))
	return updated, nil
}

func (c *OperationCoordinator) verifyOrReconcile(ctx context.Context, op repository.ClusterOperation, req operationRequestRecord, fenceToken int64, cause error) (repository.ClusterOperation, error) {
	// Check live Raft state once before deciding whether to reconcile or fail.
	_, _, obs, err := c.observeCluster(ctx, op.OrgID, op.ClusterID)
	if err == nil {
		if leaderObs, lErr := selectAuthoritativeLeader(obs); lErr == nil && leaderObs.Status.Membership != nil {
			satisfied, reason := evaluateOperationGoal(op, req, leaderObs.Status)
			if satisfied {
				return c.markCompleted(op, fenceToken, leaderObs.Status)
			}
			_ = reason
		}
	}
	return c.moveToPendingReconciliation(op, fenceToken, "Data Plane execution errored after dispatch; reconciliation required: "+cause.Error(), op.RaftTerm, nil)
}

func (c *OperationCoordinator) verifyAndFinalize(ctx context.Context, op repository.ClusterOperation, req operationRequestRecord, fenceToken int64) (repository.ClusterOperation, error) {
	verifyCtx, cancel := context.WithTimeout(ctx, c.verifyTimeout)
	defer cancel()

	backoff := 50 * time.Millisecond
	var lastReason string
	var lastTerm uint64
	var lastMembership *MembershipInfo
	for {
		_, _, obs, err := c.observeCluster(verifyCtx, op.OrgID, op.ClusterID)
		if err != nil {
			lastReason = "cluster observation failed: " + err.Error()
		} else if leaderObs, lErr := selectAuthoritativeLeader(obs); lErr != nil {
			lastReason = lErr.Error()
		} else {
			lastTerm = leaderObs.Status.Term
			lastMembership = leaderObs.Status.Membership
			satisfied, reason := evaluateOperationGoal(op, req, leaderObs.Status)
			if satisfied {
				return c.markCompleted(op, fenceToken, leaderObs.Status)
			}
			lastReason = reason
		}

		select {
		case <-verifyCtx.Done():
			if lastReason == "" {
				lastReason = verifyCtx.Err().Error()
			}
			return c.moveToPendingReconciliation(op, fenceToken, lastReason, lastTerm, lastMembership)
		case <-time.After(backoff):
			if backoff < 250*time.Millisecond {
				backoff += 50 * time.Millisecond
			}
		}
	}
}

func (c *OperationCoordinator) markCompleted(op repository.ClusterOperation, fenceToken int64, leaderSt LiveNodeStatus) (repository.ClusterOperation, error) {
	now := time.Now().UTC()
	cfgBytes, _ := json.Marshal(leaderSt.Membership)
	cfgStr := string(cfgBytes)
	resBytes, _ := json.Marshal(map[string]any{
		"completed":               true,
		"requires_reconciliation": false,
		"leader_raft_node_id":     leaderSt.NodeID,
		"raft_term":               leaderSt.Term,
		"removed":                 op.OpType == repository.OpRemoveMember || op.OpType == repository.OpDrainMember,
	})
	resStr := string(resBytes)
	empty := ""
	term := leaderSt.Term

	updated, err := c.ops.TransitionClusterOperation(context.Background(), op.OrgID, op.ClusterID, op.ID, repository.OperationTransition{
		ExpectedFenceToken: fenceToken,
		RequireFenceMatch:  true,
		NextState:          repository.OpStateCompleted,
		ResultJSON:         &resStr,
		ReconcileReason:    &empty,
		ReconciledAt:       &now,
		RaftTerm:           &term,
		ObservedConfigJSON: &cfgStr,
		SetCompletedAt:     true,
	})
	if err != nil {
		return op, err
	}
	c.logger.Info("cluster operation completed",
		slog.String("operation_id", op.ID), slog.Uint64("raft_term", leaderSt.Term), slog.Uint64("leader_id", leaderSt.NodeID))
	c.emitAudit(context.Background(), op.OrgID, "cluster_operation.completed", op.ID, "success", fmt.Sprintf(`{"cluster_id":%q,"raft_term":%d}`, op.ClusterID, leaderSt.Term))
	return updated, nil
}

// evaluateOperationGoal compares observed committed leader state against the operation's target outcome.
func evaluateOperationGoal(op repository.ClusterOperation, req operationRequestRecord, leaderSt LiveNodeStatus) (bool, string) {
	m := leaderSt.Membership
	if m == nil {
		return false, "leader status missing structured membership"
	}
	targetID := uint64(op.TargetRaftNodeID)

	switch op.OpType {
	case repository.OpAddLearner:
		if membershipHasLearner(m, targetID) || (!m.Joint && membershipHasVoter(m, targetID)) {
			return true, ""
		}
		return false, fmt.Sprintf("target learner %d is not yet present in committed configuration", targetID)

	case repository.OpPromoteLearner:
		if m.Joint {
			return false, "joint consensus transition is still active; waiting for C_new finalization"
		}
		if membershipHasVoter(m, targetID) && !membershipHasLearner(m, targetID) {
			return true, ""
		}
		if membershipHasLearner(m, targetID) {
			return false, fmt.Sprintf("target node %d is still a learner, not yet a committed voter", targetID)
		}
		return false, fmt.Sprintf("target node %d is absent from committed voter configuration", targetID)

	case repository.OpRemoveMember:
		if m.Joint {
			return false, "joint consensus removal transition is still active"
		}
		if !membershipHasMember(m, targetID) {
			return true, ""
		}
		return false, fmt.Sprintf("target node %d is still present in committed configuration", targetID)

	case repository.OpTransferLeadership:
		if !membershipHasVoter(m, leaderSt.NodeID) {
			return false, fmt.Sprintf("observed leader %d is not a voter in committed configuration", leaderSt.NodeID)
		}
		if req.BaselineLeaderID != 0 && leaderSt.NodeID == req.BaselineLeaderID {
			return false, fmt.Sprintf("leadership remains on previous leader %d", req.BaselineLeaderID)
		}
		if leaderSt.Term <= req.BaselineTerm {
			return false, fmt.Sprintf("observed leader term %d has not advanced beyond baseline term %d", leaderSt.Term, req.BaselineTerm)
		}
		if targetID != 0 && leaderSt.NodeID != targetID {
			return false, fmt.Sprintf("observed leader %d differs from requested target %d", leaderSt.NodeID, targetID)
		}
		return true, ""

	case repository.OpDrainMember:
		if m.Joint {
			return false, "drain joint consensus transition is still active"
		}
		if !membershipHasMember(m, targetID) && leaderSt.NodeID != targetID && membershipHasVoter(m, leaderSt.NodeID) {
			return true, ""
		}
		if req.BaselineLeaderID == targetID && leaderSt.NodeID != targetID {
			return false, fmt.Sprintf("leadership transferred to node %d, but target node %d removal is not yet committed", leaderSt.NodeID, targetID)
		}
		return false, fmt.Sprintf("drained target node %d is still present in committed configuration", targetID)
	}
	return false, "unknown operation type"
}

// ReconcileOperation compares a durable operation against live Data Plane Raft
// state without issuing duplicate mutations. Repeatable and idempotent.
func (c *OperationCoordinator) ReconcileOperation(ctx context.Context, orgID, clusterID, opID string) (repository.ClusterOperation, error) {
	if err := tenancy.AuthorizeOrg(ctx, orgID); err != nil {
		return repository.ClusterOperation{}, err
	}
	op, err := c.ops.GetClusterOperation(ctx, orgID, clusterID, opID)
	if err != nil {
		return repository.ClusterOperation{}, err
	}
	if op.State.IsTerminal() {
		return op, nil
	}

	lease, err := c.ops.AcquireOperationLease(ctx, clusterID, opID, c.workerID+"-reconcile", c.leaseTTL)
	if err != nil {
		return repository.ClusterOperation{}, err
	}
	defer func() { _ = c.ops.ReleaseOperationLease(context.Background(), clusterID, opID, lease.FenceToken) }()

	// Re-read inside lease.
	op, err = c.ops.GetClusterOperation(ctx, orgID, clusterID, opID)
	if err != nil {
		return repository.ClusterOperation{}, err
	}
	if op.State.IsTerminal() {
		return op, nil
	}
	return c.reconcileUnderLease(ctx, op, lease.FenceToken)
}

func (c *OperationCoordinator) reconcileUnderLease(ctx context.Context, op repository.ClusterOperation, fenceToken int64) (repository.ClusterOperation, error) {
	var req operationRequestRecord
	_ = json.Unmarshal([]byte(op.RequestedJSON), &req)

	_, _, obs, err := c.observeCluster(ctx, op.OrgID, op.ClusterID)
	if err != nil {
		return c.moveToPendingReconciliation(op, fenceToken, "reconciliation could not observe cluster: "+err.Error(), op.RaftTerm, nil)
	}
	leaderObs, lErr := selectAuthoritativeLeader(obs)
	if lErr != nil {
		return c.moveToPendingReconciliation(op, fenceToken, "reconciliation blocked: "+lErr.Error(), op.RaftTerm, nil)
	}

	satisfied, reason := evaluateOperationGoal(op, req, leaderObs.Status)
	if satisfied {
		updated, err := c.markCompleted(op, fenceToken, leaderObs.Status)
		if err == nil {
			c.emitAudit(ctx, op.OrgID, "cluster_operation.reconciled", op.ID, "success", fmt.Sprintf(`{"cluster_id":%q,"state":"completed"}`, op.ClusterID))
		}
		return updated, err
	}

	// If the operation never dispatched an irreversible Raft call and its deadline
	// already elapsed, safely mark it failed rather than leaving it unresolved forever.
	if op.State.IsCancellable() && op.Attempt == 0 && time.Now().UTC().After(op.DeadlineAt) {
		code := "expired_before_dispatch"
		msg := "operation expired before Raft membership change was dispatched"
		updated, err := c.ops.TransitionClusterOperation(context.Background(), op.OrgID, op.ClusterID, op.ID, repository.OperationTransition{
			ExpectedFenceToken: fenceToken,
			RequireFenceMatch:  true,
			NextState:          repository.OpStateFailed,
			FailureCode:        &code,
			FailureMessage:     &msg,
			ReconcileReason:    &reason,
			SetCompletedAt:     true,
		})
		if err == nil {
			c.emitAudit(ctx, op.OrgID, "cluster_operation.reconciled", op.ID, "failure", fmt.Sprintf(`{"cluster_id":%q,"state":"failed"}`, op.ClusterID))
		}
		return updated, err
	}

	return c.moveToPendingReconciliation(op, fenceToken, reason, leaderObs.Status.Term, leaderObs.Status.Membership)
}

// RecoverIncompleteOperations reconciles all non-terminal operations on
// Control Plane startup without blindly replaying interrupted mutations.
func (c *OperationCoordinator) RecoverIncompleteOperations(ctx context.Context) (int, error) {
	ops, err := c.ops.ListRecoverableOperations(ctx, 200)
	if err != nil {
		return 0, err
	}
	recovered := 0
	for _, op := range ops {
		if ctx.Err() != nil {
			return recovered, ctx.Err()
		}
		sysCtx := tenancy.WithScope(ctx, tenancy.Scope{
			OrgID:         op.OrgID,
			ActorUserID:   op.InitiatedByUserID,
			ActorAPIKeyID: op.InitiatedByKeyID,
			AuthType:      "system-recovery",
		})
		if _, err := c.ReconcileOperation(sysCtx, op.OrgID, op.ClusterID, op.ID); err != nil {
			if errors.Is(err, repository.ErrClusterLocked) {
				// Another active worker holds a valid lease; skip safely.
				continue
			}
			c.logger.Warn("startup operation recovery encountered error",
				slog.String("operation_id", op.ID), slog.String("cluster_id", op.ClusterID), slog.String("error", err.Error()))
			continue
		}
		recovered++
	}
	return recovered, nil
}

// StartReconciler launches a bounded, single-cluster-serialized background worker
// that periodically inspects incomplete/pending_reconciliation operations without
// stealing active leases or replaying potentially committed Raft mutations.
// Calling StartReconciler more than once while running is a safe no-op; Stop()
// or cancelling parent cleanly stops the worker and drains in-flight probes.
func (c *OperationCoordinator) StartReconciler(parent context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	if parent == nil {
		parent = context.Background()
	}

	c.mu.Lock()
	if c.stopped || c.recRunning {
		c.mu.Unlock()
		return
	}
	recCtx, recCancel := context.WithCancel(parent)
	c.recCancel = recCancel
	c.recRunning = true
	c.wg.Add(1)
	c.mu.Unlock()

	go func() {
		defer c.wg.Done()
		defer func() {
			recCancel()
			c.mu.Lock()
			c.recRunning = false
			c.mu.Unlock()
		}()

		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-recCtx.Done():
				return
			case <-ticker.C:
				_, _ = c.ReconcilePendingPass(recCtx, interval)
			}
		}
	}()
}

// ReconcilePendingPass executes one bounded, per-cluster non-overlapping sweep over
// non-terminal operations using read-only Data Plane observation.
func (c *OperationCoordinator) ReconcilePendingPass(ctx context.Context, baseBackoff time.Duration) (int, error) {
	if baseBackoff <= 0 {
		baseBackoff = time.Second
	}
	ops, err := c.ops.ListRecoverableOperations(ctx, 200)
	if err != nil {
		return 0, err
	}
	if len(ops) == 0 {
		return 0, nil
	}

	now := time.Now().UTC()
	var candidates []repository.ClusterOperation
	c.mu.Lock()
	for _, op := range ops {
		if _, busy := c.reconcileInFlight[op.ClusterID]; busy {
			continue
		}
		if st, hasBackoff := c.reconcileBackoff[op.ID]; hasBackoff && now.Before(st.nextRetryAt) {
			continue
		}
		c.reconcileInFlight[op.ClusterID] = struct{}{}
		candidates = append(candidates, op)
	}
	c.mu.Unlock()

	if len(candidates) == 0 {
		return 0, nil
	}

	sem := make(chan struct{}, c.recConc)
	var sweepWG sync.WaitGroup
	var processed atomicInt
	for _, op := range candidates {
		sweepWG.Add(1)
		go func(op repository.ClusterOperation) {
			defer sweepWG.Done()
			defer func() {
				c.mu.Lock()
				delete(c.reconcileInFlight, op.ClusterID)
				c.mu.Unlock()
			}()

			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}

			sysCtx := tenancy.WithScope(ctx, tenancy.Scope{
				OrgID:         op.OrgID,
				ActorUserID:   op.InitiatedByUserID,
				ActorAPIKeyID: op.InitiatedByKeyID,
				AuthType:      "system-reconciler",
			})
			updated, rErr := c.ReconcileOperation(sysCtx, op.OrgID, op.ClusterID, op.ID)

			c.mu.Lock()
			defer c.mu.Unlock()
			switch {
			case errors.Is(rErr, repository.ErrClusterLocked):
				// Active worker lease is still valid; do not treat as failure.
				return
			case rErr != nil || !updated.State.IsTerminal():
				st := c.reconcileBackoff[op.ID]
				st.failures++
				delay := baseBackoff
				for i := 1; i < st.failures && i < 5; i++ {
					delay *= 2
				}
				if delay > 30*time.Second {
					delay = 30 * time.Second
				}
				st.nextRetryAt = time.Now().UTC().Add(delay)
				c.reconcileBackoff[op.ID] = st
				if rErr != nil {
					c.logger.Warn("background operation reconciler iteration failed",
						slog.String("operation_id", op.ID), slog.String("cluster_id", op.ClusterID), slog.String("error", rErr.Error()))
				} else {
					processed.Inc()
				}
			default:
				delete(c.reconcileBackoff, op.ID)
				processed.Inc()
			}
		}(op)
	}
	sweepWG.Wait()
	return int(processed.Load()), nil
}

type atomicInt struct {
	mu sync.Mutex
	v  int64
}

func (a *atomicInt) Inc() {
	a.mu.Lock()
	a.v++
	a.mu.Unlock()
}

func (a *atomicInt) Load() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.v
}
