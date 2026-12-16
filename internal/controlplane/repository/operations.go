package repository

import (
	"context"
	"errors"
	"fmt"
	"time"
)

var (
	// ErrClusterLocked indicates another active operation or unexpired worker lease holds the cluster lock.
	ErrClusterLocked = errors.New("cluster operation lock held")
	// ErrStaleWorker indicates a worker attempted to update or renew using a superseded fencing token.
	ErrStaleWorker = errors.New("operation worker lease superseded")
	// ErrInvalidTransition indicates an illegal operation lifecycle state transition.
	ErrInvalidTransition = errors.New("invalid operation state transition")
)

// ClusterOpType enumerates durable Raft membership operation types.
type ClusterOpType string

const (
	OpAddLearner         ClusterOpType = "add_learner"
	OpPromoteLearner     ClusterOpType = "promote_learner"
	OpRemoveMember       ClusterOpType = "remove_member"
	OpTransferLeadership ClusterOpType = "transfer_leadership"
	OpDrainMember        ClusterOpType = "drain_member"
)

// IsValidClusterOpType reports whether opType is a supported membership operation.
func IsValidClusterOpType(opType ClusterOpType) bool {
	switch opType {
	case OpAddLearner, OpPromoteLearner, OpRemoveMember, OpTransferLeadership, OpDrainMember:
		return true
	default:
		return false
	}
}

// OperationState enumerates the explicit durable operation lifecycle states.
type OperationState string

const (
	OpStateAccepted                 OperationState = "accepted"
	OpStateRunning                  OperationState = "running"
	OpStateWaitingForCatchup        OperationState = "waiting_for_catchup"
	OpStateTransferringLeadership   OperationState = "transferring_leadership"
	OpStateApplyingMembershipChange OperationState = "applying_membership_change"
	OpStateVerifying                OperationState = "verifying"
	OpStateCompleted                OperationState = "completed"
	OpStateFailed                   OperationState = "failed"
	OpStatePendingReconciliation    OperationState = "pending_reconciliation"
	OpStateCancelled                OperationState = "cancelled"
)

// IsTerminal reports whether s is a terminal operation state that must never
// transition back to any active or reconciliation state.
func (s OperationState) IsTerminal() bool {
	switch s {
	case OpStateCompleted, OpStateFailed, OpStateCancelled:
		return true
	default:
		return false
	}
}

// IsCancellable reports whether an operation in state s has not yet started an
// irreversible Raft transition and may be safely cancelled.
func (s OperationState) IsCancellable() bool {
	switch s {
	case OpStateAccepted, OpStateRunning, OpStateWaitingForCatchup:
		return true
	default:
		return false
	}
}

var allowedOpTransitions = map[OperationState]map[OperationState]bool{
	OpStateAccepted: {
		OpStateRunning:               true,
		OpStatePendingReconciliation: true,
		OpStateFailed:                true,
		OpStateCancelled:             true,
	},
	OpStateRunning: {
		OpStateWaitingForCatchup:        true,
		OpStateTransferringLeadership:   true,
		OpStateApplyingMembershipChange: true,
		OpStateVerifying:                true,
		OpStateCompleted:                true,
		OpStateFailed:                   true,
		OpStatePendingReconciliation:    true,
		OpStateCancelled:                true,
	},
	OpStateWaitingForCatchup: {
		OpStateApplyingMembershipChange: true,
		OpStateVerifying:                true,
		OpStateFailed:                   true,
		OpStatePendingReconciliation:    true,
		OpStateCancelled:                true,
	},
	OpStateTransferringLeadership: {
		OpStateVerifying:                true,
		OpStateApplyingMembershipChange: true,
		OpStateCompleted:                true,
		OpStateFailed:                   true,
		OpStatePendingReconciliation:    true,
	},
	OpStateApplyingMembershipChange: {
		OpStateVerifying:             true,
		OpStateCompleted:             true,
		OpStateFailed:                true,
		OpStatePendingReconciliation: true,
	},
	OpStateVerifying: {
		OpStateCompleted:             true,
		OpStateFailed:                true,
		OpStatePendingReconciliation: true,
	},
	OpStatePendingReconciliation: {
		OpStatePendingReconciliation: true,
		OpStateCompleted:             true,
		OpStateFailed:                true,
	},
}

// ValidateOperationTransition enforces the explicit operation lifecycle transition matrix.
func ValidateOperationTransition(from, to OperationState) error {
	if from.IsTerminal() {
		return fmt.Errorf("%w: terminal state %q cannot transition to %q", ErrInvalidTransition, from, to)
	}
	allowed, ok := allowedOpTransitions[from]
	if !ok || !allowed[to] {
		return fmt.Errorf("%w: transition from %q to %q is not permitted", ErrInvalidTransition, from, to)
	}
	return nil
}

// ClusterOperation is the durable record of a membership operation.
// Actual Raft membership remains authoritative in the Data Plane.
type ClusterOperation struct {
	ID                   string         `json:"id"`
	OrgID                string         `json:"org_id"`
	ProjectID            string         `json:"project_id"`
	EnvironmentID        string         `json:"environment_id"`
	ClusterID            string         `json:"cluster_id"`
	TargetNodeID         string         `json:"target_node_id,omitempty"`
	TargetRaftNodeID     int64          `json:"target_raft_node_id"`
	OpType               ClusterOpType  `json:"op_type"`
	RequestedJSON        string         `json:"requested_json"`
	RequestHash          string         `json:"-"`
	IdempotencyKey       string         `json:"idempotency_key"`
	IdempotencyExpiresAt time.Time      `json:"idempotency_expires_at"`
	State                OperationState `json:"state"`
	Attempt              int            `json:"attempt"`
	FenceToken           int64          `json:"fence_token"`
	WorkerID             string         `json:"worker_id,omitempty"`
	DeadlineAt           time.Time      `json:"deadline_at"`
	ResultJSON           string         `json:"result_json"`
	FailureCode          string         `json:"failure_code,omitempty"`
	FailureMessage       string         `json:"failure_message,omitempty"`
	ReconcileReason      string         `json:"reconcile_reason,omitempty"`
	ReconciledAt         *time.Time     `json:"reconciled_at,omitempty"`
	RaftTerm             uint64         `json:"raft_term"`
	ObservedConfigJSON   string         `json:"observed_config_json"`
	InitiatedByUserID    string         `json:"initiated_by_user_id,omitempty"`
	InitiatedByKeyID     string         `json:"initiated_by_key_id,omitempty"`
	StartedAt            *time.Time     `json:"started_at,omitempty"`
	CompletedAt          *time.Time     `json:"completed_at,omitempty"`
	CreatedAt            time.Time      `json:"created_at"`
	UpdatedAt            time.Time      `json:"updated_at"`
}

// CreateClusterOperationInput holds validated parameters for durable operation creation.
type CreateClusterOperationInput struct {
	TargetNodeID         string
	TargetRaftNodeID     int64
	OpType               ClusterOpType
	RequestedJSON        string
	RequestHash          string
	IdempotencyKey       string
	IdempotencyTTL       time.Duration
	DeadlineAt           time.Time
	InitiatedByUserID    string
	InitiatedByKeyID     string
}

// OperationTransition describes an atomic state update guarded by fencing token and transition rules.
type OperationTransition struct {
	ExpectedFenceToken int64
	RequireFenceMatch  bool
	NextState          OperationState
	IncrementAttempt   bool
	RequestedJSON      *string
	ResultJSON         *string
	FailureCode        *string
	FailureMessage     *string
	ReconcileReason    *string
	ReconciledAt       *time.Time
	RaftTerm           *uint64
	ObservedConfigJSON *string
	SetStartedAt       bool
	SetCompletedAt     bool
}

// OperationFilter filters paginated cluster operation queries.
type OperationFilter struct {
	State OperationState
}

// OperationLease represents an acquired cluster-level worker lease with a fencing token.
type OperationLease struct {
	ClusterID      string
	OperationID    string
	OwnerWorkerID  string
	FenceToken     int64
	LeaseExpiresAt time.Time
}

// OperationRepository manages durable cluster operations and lease locks across SQLite and PostgreSQL.
type OperationRepository interface {
	CreateOrGetClusterOperation(ctx context.Context, orgID, clusterID string, in CreateClusterOperationInput) (op ClusterOperation, created bool, err error)
	GetClusterOperation(ctx context.Context, orgID, clusterID, opID string) (ClusterOperation, error)
	ListClusterOperations(ctx context.Context, orgID, clusterID string, filter OperationFilter, opts ListOptions) (Page[ClusterOperation], error)
	ListRecoverableOperations(ctx context.Context, limit int) ([]ClusterOperation, error)
	TransitionClusterOperation(ctx context.Context, orgID, clusterID, opID string, tr OperationTransition) (ClusterOperation, error)

	AcquireOperationLease(ctx context.Context, clusterID, opID, workerID string, ttl time.Duration) (OperationLease, error)
	RenewOperationLease(ctx context.Context, clusterID, opID, workerID string, fenceToken int64, ttl time.Duration) (OperationLease, error)
	ReleaseOperationLease(ctx context.Context, clusterID, opID string, fenceToken int64) error
}
