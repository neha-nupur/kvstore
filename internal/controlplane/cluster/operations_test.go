package cluster_test

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"kvstore/internal/controlplane/cluster"
	"kvstore/internal/controlplane/config"
	"kvstore/internal/controlplane/db"
	"kvstore/internal/controlplane/migrations"
	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/tenancy"
)

type stubDataPlaneAdmin struct {
	mu       sync.Mutex
	statuses map[string]cluster.LiveNodeStatus
	errByURL map[string]error

	addCalls    atomic.Int32
	promCalls   atomic.Int32
	remCalls    atomic.Int32
	xferCalls   atomic.Int32
	drainCalls  atomic.Int32
	drainResult cluster.AdminOutcome
	drainErr    error
	addHook     func()
}

func newStubDP() *stubDataPlaneAdmin {
	return &stubDataPlaneAdmin{
		statuses: make(map[string]cluster.LiveNodeStatus),
		errByURL: make(map[string]error),
	}
}

func (s *stubDataPlaneAdmin) setStatus(url string, st cluster.LiveNodeStatus) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.statuses[url] = st
	delete(s.errByURL, url)
}

func (s *stubDataPlaneAdmin) setErr(url string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.errByURL[url] = err
}

func (s *stubDataPlaneAdmin) FetchNodeStatus(ctx context.Context, httpEndpoint string) (cluster.LiveNodeStatus, error) {
	s.mu.Lock()
	err := s.errByURL[httpEndpoint]
	st, ok := s.statuses[httpEndpoint]
	s.mu.Unlock()
	if err != nil {
		return cluster.LiveNodeStatus{}, err
	}
	if !ok {
		return cluster.LiveNodeStatus{}, errors.New("unreachable")
	}
	return st, nil
}

func (s *stubDataPlaneAdmin) AddLearner(ctx context.Context, leaderHTTP, opID string, nodeID uint64, addr string) (cluster.AdminOutcome, error) {
	s.addCalls.Add(1)
	if s.addHook != nil {
		s.addHook()
	}
	s.mu.Lock()
	st := s.statuses[leaderHTTP]
	if st.Membership != nil {
		st.Membership.Learners = append(st.Membership.Learners, cluster.MemberInfo{NodeID: nodeID, Addr: addr, Role: "learner"})
		s.statuses[leaderHTTP] = st
	}
	s.mu.Unlock()
	return cluster.AdminOutcome{OK: true, OperationID: opID, NodeID: nodeID}, nil
}

func (s *stubDataPlaneAdmin) PromoteLearner(ctx context.Context, leaderHTTP, opID string, nodeID uint64) (cluster.AdminOutcome, error) {
	s.promCalls.Add(1)
	s.mu.Lock()
	st := s.statuses[leaderHTTP]
	if st.Membership != nil {
		var rem []cluster.MemberInfo
		var addr string
		for _, l := range st.Membership.Learners {
			if l.NodeID == nodeID {
				addr = l.Addr
			} else {
				rem = append(rem, l)
			}
		}
		st.Membership.Learners = rem
		st.Membership.Voters = append(st.Membership.Voters, cluster.MemberInfo{NodeID: nodeID, Addr: addr, Role: "voter"})
		s.statuses[leaderHTTP] = st
	}
	s.mu.Unlock()
	return cluster.AdminOutcome{OK: true, OperationID: opID, NodeID: nodeID}, nil
}

func (s *stubDataPlaneAdmin) RemoveMember(ctx context.Context, leaderHTTP, opID string, nodeID uint64) (cluster.AdminOutcome, error) {
	s.remCalls.Add(1)
	s.mu.Lock()
	st := s.statuses[leaderHTTP]
	if st.Membership != nil {
		var voters []cluster.MemberInfo
		for _, v := range st.Membership.Voters {
			if v.NodeID != nodeID {
				voters = append(voters, v)
			}
		}
		var learners []cluster.MemberInfo
		for _, l := range st.Membership.Learners {
			if l.NodeID != nodeID {
				learners = append(learners, l)
			}
		}
		st.Membership.Voters = voters
		st.Membership.Learners = learners
		s.statuses[leaderHTTP] = st
	}
	s.mu.Unlock()
	return cluster.AdminOutcome{OK: true, OperationID: opID, NodeID: nodeID, Removed: true}, nil
}

func (s *stubDataPlaneAdmin) TransferLeadership(ctx context.Context, leaderHTTP, opID string, target uint64) (cluster.AdminOutcome, error) {
	s.xferCalls.Add(1)
	return cluster.AdminOutcome{OK: true, OperationID: opID, NewLeader: target}, nil
}

func (s *stubDataPlaneAdmin) DrainMember(ctx context.Context, leaderHTTP, opID string, nodeID, transferTo uint64) (cluster.AdminOutcome, error) {
	s.drainCalls.Add(1)
	return s.drainResult, s.drainErr
}

func openClusterOpTestEnv(t *testing.T) (*db.DB, string, string, string) {
	t.Helper()
	ctx := context.Background()
	dsn := filepath.Join(t.TempDir(), "cp-ops.db")
	d, err := db.Open(ctx, config.DriverSQLite, dsn)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := migrations.Run(ctx, d.SQL, config.DriverSQLite); err != nil {
		t.Fatalf("migrations.Run: %v", err)
	}

	org, err := d.CreateOrganization(ctx, repository.CreateOrgInput{Name: "Coord Org", Slug: "coord-org"})
	if err != nil {
		t.Fatalf("CreateOrganization: %v", err)
	}
	orgCtx := tenancy.WithScope(ctx, tenancy.Scope{OrgID: org.ID, Role: "org_owner", AuthType: "jwt"})
	proj, err := d.CreateProject(orgCtx, org.ID, repository.CreateProjectInput{Name: "P", Slug: "proj-main"})
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	env, err := d.CreateEnvironment(orgCtx, org.ID, proj.ID, repository.CreateEnvironmentInput{Name: "dev", Kind: "development"})
	if err != nil {
		t.Fatalf("CreateEnvironment: %v", err)
	}

	createClusterWithNodes := func(slug string, basePort int) string {
		cl, err := d.CreateCluster(orgCtx, org.ID, repository.CreateClusterInput{
			ProjectID: proj.ID, EnvironmentID: env.ID, Name: slug, Slug: slug, ReplicationFactor: 3,
		})
		if err != nil {
			t.Fatalf("CreateCluster %s: %v", slug, err)
		}
		for i := 1; i <= 3; i++ {
			_, err := d.CreateClusterNode(orgCtx, org.ID, cl.ID, repository.CreateNodeInput{
				RaftNodeID: int64(i),
				Name:       slug + "-n",
				TCPAddr:    "127.0.0.1:900" + string(rune('0'+i)),
				HTTPAddr:   "http://" + slug + ":808" + string(rune('0'+i)),
				Role:       "voter",
			})
			if err != nil {
				t.Fatalf("CreateClusterNode: %v", err)
			}
		}
		return cl.ID
	}

	c1 := createClusterWithNodes("clu-one", 8080)
	c2 := createClusterWithNodes("clu-two", 8180)
	return d, org.ID, c1, c2
}

func seed3NodeLiveStatus(dp *stubDataPlaneAdmin, slug string, term uint64, leader int) {
	voters := []cluster.MemberInfo{
		{NodeID: 1, Addr: "127.0.0.1:9001", Role: "voter"},
		{NodeID: 2, Addr: "127.0.0.1:9002", Role: "voter"},
		{NodeID: 3, Addr: "127.0.0.1:9003", Role: "voter"},
	}
	for i := 1; i <= 3; i++ {
		role := "follower"
		if i == leader {
			role = "leader"
		}
		dp.setStatus("http://"+slug+":808"+string(rune('0'+i)), cluster.LiveNodeStatus{
			NodeID:      uint64(i),
			Role:        role,
			Term:        term,
			Leader:      uint64(leader),
			HasLeader:   true,
			CommitIndex: 10,
			LastApplied: 10,
			LastLogIdx:  10,
			Membership:  &cluster.MembershipInfo{Voters: append([]cluster.MemberInfo(nil), voters...)},
		})
	}
}

func TestOperationLifecycleTransitionsAndTerminalProtection(t *testing.T) {
	if err := repository.ValidateOperationTransition(repository.OpStateAccepted, repository.OpStateRunning); err != nil {
		t.Fatalf("expected accepted->running valid: %v", err)
	}
	if err := repository.ValidateOperationTransition(repository.OpStateApplyingMembershipChange, repository.OpStateCancelled); !errors.Is(err, repository.ErrInvalidTransition) {
		t.Fatalf("expected applying->cancelled rejected, got %v", err)
	}
	for _, term := range []repository.OperationState{repository.OpStateCompleted, repository.OpStateFailed, repository.OpStateCancelled} {
		if !term.IsTerminal() {
			t.Fatalf("expected %s to be terminal", term)
		}
		if err := repository.ValidateOperationTransition(term, repository.OpStateRunning); !errors.Is(err, repository.ErrInvalidTransition) {
			t.Fatalf("expected terminal %s->running rejected, got %v", term, err)
		}
	}
}

func TestReconciliationMatrixAndStartupRecovery(t *testing.T) {
	d, orgID, cl1, _ := openClusterOpTestEnv(t)
	ctx := tenancy.WithScope(context.Background(), tenancy.Scope{OrgID: orgID, ActorUserID: "usr_1", Role: "org_owner", AuthType: "jwt"})
	dp := newStubDP()
	seed3NodeLiveStatus(dp, "clu-one", 3, 1)

	coord := cluster.NewOperationCoordinator(d, d, d, dp, cluster.OperationCoordinatorOptions{
		WorkerID:          "coord-test",
		LeaseTTL:          2 * time.Second,
		DefaultTimeout:    30 * time.Second,
		DisableAsyncStart: true,
	})
	defer coord.Stop()

	// 1. Add learner interrupted in applying_membership_change:
	//    - While target absent -> pending_reconciliation (no duplicate AddLearner RPC!).
	//    - Once target appears in committed learners -> repeatable ReconcileOperation completes it.
	op, created, err := coord.SubmitOperation(ctx, orgID, cl1, cluster.SubmitOperationInput{
		OpType:           repository.OpAddLearner,
		TargetRaftNodeID: 4,
		TargetAddr:       "127.0.0.1:9004",
		IdempotencyKey:   "rec-add-4",
	})
	if err != nil || !created {
		t.Fatalf("SubmitOperation add_learner: %v", err)
	}
	lease, err := d.AcquireOperationLease(ctx, cl1, op.ID, "crashed-worker", time.Second)
	if err != nil {
		t.Fatalf("AcquireOperationLease: %v", err)
	}
	_, _ = d.TransitionClusterOperation(ctx, orgID, cl1, op.ID, repository.OperationTransition{
		ExpectedFenceToken: lease.FenceToken, RequireFenceMatch: true,
		NextState: repository.OpStateRunning, IncrementAttempt: true, SetStartedAt: true,
	})
	_, _ = d.TransitionClusterOperation(ctx, orgID, cl1, op.ID, repository.OperationTransition{
		ExpectedFenceToken: lease.FenceToken, RequireFenceMatch: true,
		NextState: repository.OpStateApplyingMembershipChange,
	})
	_ = d.ReleaseOperationLease(ctx, cl1, op.ID, lease.FenceToken)

	// Reconcile while learner 4 is not yet committed -> pending_reconciliation, 0 AddLearner RPCs issued!
	rec1, err := coord.ReconcileOperation(ctx, orgID, cl1, op.ID)
	if err != nil || rec1.State != repository.OpStatePendingReconciliation {
		t.Fatalf("expected pending_reconciliation, got state=%s err=%v", rec1.State, err)
	}
	if dp.addCalls.Load() != 0 {
		t.Fatalf("reconciliation must not replay AddLearner RPC, got %d calls", dp.addCalls.Load())
	}

	// Reconcile while leader is temporarily unreachable -> remains pending_reconciliation.
	dp.setErr("http://clu-one:8081", errors.New("network timeout"))
	recUnreach, err := coord.ReconcileOperation(ctx, orgID, cl1, op.ID)
	if err != nil || recUnreach.State != repository.OpStatePendingReconciliation {
		t.Fatalf("expected pending_reconciliation when leader unreachable, got %s err=%v", recUnreach.State, err)
	}

	// Now leader commits learner 4 -> startup crash recovery resolves it to completed!
	seed3NodeLiveStatus(dp, "clu-one", 3, 1)
	dp.mu.Lock()
	st := dp.statuses["http://clu-one:8081"]
	st.Membership.Learners = append(st.Membership.Learners, cluster.MemberInfo{NodeID: 4, Addr: "127.0.0.1:9004", Role: "learner"})
	dp.statuses["http://clu-one:8081"] = st
	dp.mu.Unlock()

	nRec, err := coord.RecoverIncompleteOperations(context.Background())
	if err != nil || nRec != 1 {
		t.Fatalf("RecoverIncompleteOperations: nRec=%d err=%v", nRec, err)
	}
	gotOp, _ := coord.GetOperation(ctx, orgID, cl1, op.ID)
	if gotOp.State != repository.OpStateCompleted {
		t.Fatalf("expected completed after recovery reconciliation, got %+v", gotOp)
	}
	// Repeatable reconciliation on completed op stays completed.
	recAgain, err := coord.ReconcileOperation(ctx, orgID, cl1, op.ID)
	if err != nil || recAgain.State != repository.OpStateCompleted {
		t.Fatalf("repeatable reconcile failed: state=%s err=%v", recAgain.State, err)
	}

	// 2. Promote learner while Joint=true or still learner -> stays pending_reconciliation until C_new commits.
	promOp, _, err := coord.SubmitOperation(ctx, orgID, cl1, cluster.SubmitOperationInput{
		OpType:           repository.OpPromoteLearner,
		TargetRaftNodeID: 4,
		IdempotencyKey:   "rec-prom-4",
	})
	if err != nil {
		t.Fatalf("SubmitOperation promote: %v", err)
	}
	l2, _ := d.AcquireOperationLease(ctx, cl1, promOp.ID, "w2", time.Second)
	_, _ = d.TransitionClusterOperation(ctx, orgID, cl1, promOp.ID, repository.OperationTransition{
		ExpectedFenceToken: l2.FenceToken, RequireFenceMatch: true,
		NextState: repository.OpStateRunning, IncrementAttempt: true,
	})
	_, _ = d.TransitionClusterOperation(ctx, orgID, cl1, promOp.ID, repository.OperationTransition{
		ExpectedFenceToken: l2.FenceToken, RequireFenceMatch: true,
		NextState: repository.OpStateApplyingMembershipChange,
	})
	_ = d.ReleaseOperationLease(ctx, cl1, promOp.ID, l2.FenceToken)

	// Joint=true with node 4 in Voters -> MUST remain pending_reconciliation!
	dp.mu.Lock()
	st = dp.statuses["http://clu-one:8081"]
	st.Membership.Joint = true
	st.Membership.OldVoters = append([]cluster.MemberInfo(nil), st.Membership.Voters...)
	st.Membership.Voters = append(st.Membership.Voters, cluster.MemberInfo{NodeID: 4, Addr: "127.0.0.1:9004", Role: "voter"})
	st.Membership.Learners = nil
	dp.statuses["http://clu-one:8081"] = st
	dp.mu.Unlock()
	recJoint, _ := coord.ReconcileOperation(ctx, orgID, cl1, promOp.ID)
	if recJoint.State != repository.OpStatePendingReconciliation {
		t.Fatalf("promote must not complete while Joint=true, got %s", recJoint.State)
	}

	// Finalize C_new -> ReconcileOperation completes promote.
	dp.mu.Lock()
	st = dp.statuses["http://clu-one:8081"]
	st.Membership.Joint = false
	st.Membership.OldVoters = nil
	dp.statuses["http://clu-one:8081"] = st
	dp.mu.Unlock()
	recFinal, _ := coord.ReconcileOperation(ctx, orgID, cl1, promOp.ID)
	if recFinal.State != repository.OpStateCompleted {
		t.Fatalf("expected promote completed after Joint=false, got %s (%s)", recFinal.State, recFinal.ReconcileReason)
	}

	// 3. Drain operation must NOT complete merely because leadership transferred.
	drainOp, _, err := coord.SubmitOperation(ctx, orgID, cl1, cluster.SubmitOperationInput{
		OpType:           repository.OpDrainMember,
		TargetRaftNodeID: 1,
		IdempotencyKey:   "rec-drain-1",
	})
	if err != nil {
		t.Fatalf("SubmitOperation drain: %v", err)
	}
	l3, _ := d.AcquireOperationLease(ctx, cl1, drainOp.ID, "w3", time.Second)
	reqWithBase := `{"op_type":"drain_member","target_raft_node_id":1,"baseline_leader_id":1,"baseline_term":3}`
	_, _ = d.TransitionClusterOperation(ctx, orgID, cl1, drainOp.ID, repository.OperationTransition{
		ExpectedFenceToken: l3.FenceToken, RequireFenceMatch: true,
		NextState: repository.OpStateRunning, IncrementAttempt: true, RequestedJSON: &reqWithBase,
	})
	_, _ = d.TransitionClusterOperation(ctx, orgID, cl1, drainOp.ID, repository.OperationTransition{
		ExpectedFenceToken: l3.FenceToken, RequireFenceMatch: true,
		NextState: repository.OpStateTransferringLeadership,
	})
	_ = d.ReleaseOperationLease(ctx, cl1, drainOp.ID, l3.FenceToken)

	// Node 2 becomes leader at term 4, but node 1 is STILL in Voters -> must stay pending_reconciliation!
	seed3NodeLiveStatus(dp, "clu-one", 4, 2)
	recDrainMid, _ := coord.ReconcileOperation(ctx, orgID, cl1, drainOp.ID)
	if recDrainMid.State != repository.OpStatePendingReconciliation {
		t.Fatalf("drain must not complete before node 1 is removed from committed config, got %s", recDrainMid.State)
	}

	// Remove node 1 from committed config -> drain completes!
	dp.mu.Lock()
	st2 := dp.statuses["http://clu-one:8082"]
	st2.Membership.Voters = []cluster.MemberInfo{
		{NodeID: 2, Addr: "127.0.0.1:9002", Role: "voter"},
		{NodeID: 3, Addr: "127.0.0.1:9003", Role: "voter"},
	}
	dp.statuses["http://clu-one:8082"] = st2
	dp.mu.Unlock()
	recDrainDone, _ := coord.ReconcileOperation(ctx, orgID, cl1, drainOp.ID)
	if recDrainDone.State != repository.OpStateCompleted {
		t.Fatalf("expected drain completed after node 1 removed, got %s (%s)", recDrainDone.State, recDrainDone.ReconcileReason)
	}
}

func TestIndependentClustersExecuteConcurrentlyAndCancelSafety(t *testing.T) {
	d, orgID, cl1, cl2 := openClusterOpTestEnv(t)
	ctx := tenancy.WithScope(context.Background(), tenancy.Scope{OrgID: orgID, ActorUserID: "usr_1", Role: "org_owner", AuthType: "jwt"})
	dp := newStubDP()
	seed3NodeLiveStatus(dp, "clu-one", 1, 1)
	seed3NodeLiveStatus(dp, "clu-two", 1, 1)

	coord := cluster.NewOperationCoordinator(d, d, d, dp, cluster.OperationCoordinatorOptions{
		WorkerID:          "conc-worker",
		LeaseTTL:          2 * time.Second,
		DefaultTimeout:    10 * time.Second,
		VerifyTimeout:     2 * time.Second,
		DisableAsyncStart: true,
	})
	defer coord.Stop()

	op1, _, err := coord.SubmitOperation(ctx, orgID, cl1, cluster.SubmitOperationInput{
		OpType: repository.OpAddLearner, TargetRaftNodeID: 4, TargetAddr: "127.0.0.1:9004", IdempotencyKey: "c1-add",
	})
	if err != nil {
		t.Fatalf("submit cl1: %v", err)
	}
	op2, _, err := coord.SubmitOperation(ctx, orgID, cl2, cluster.SubmitOperationInput{
		OpType: repository.OpAddLearner, TargetRaftNodeID: 4, TargetAddr: "127.0.0.1:9104", IdempotencyKey: "c2-add",
	})
	if err != nil {
		t.Fatalf("submit cl2: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if res, err := coord.ExecuteOperation(ctx, orgID, cl1, op1.ID); err != nil || res.State != repository.OpStateCompleted {
			t.Errorf("cl1 execute: state=%s err=%v", res.State, err)
		}
	}()
	go func() {
		defer wg.Done()
		if res, err := coord.ExecuteOperation(ctx, orgID, cl2, op2.ID); err != nil || res.State != repository.OpStateCompleted {
			t.Errorf("cl2 execute: state=%s err=%v", res.State, err)
		}
	}()
	wg.Wait()

	// Cancel before irreversible Raft action succeeds, and cancel after irreversible action is rejected.
	op3, _, err := coord.SubmitOperation(ctx, orgID, cl1, cluster.SubmitOperationInput{
		OpType: repository.OpRemoveMember, TargetRaftNodeID: 4, IdempotencyKey: "c1-rem-cancel",
	})
	if err != nil {
		t.Fatalf("submit op3: %v", err)
	}
	cancelled, err := coord.CancelOperation(ctx, orgID, cl1, op3.ID)
	if err != nil || cancelled.State != repository.OpStateCancelled {
		t.Fatalf("expected op3 cancelled, got %+v err=%v", cancelled, err)
	}

	op4, _, err := coord.SubmitOperation(ctx, orgID, cl1, cluster.SubmitOperationInput{
		OpType: repository.OpRemoveMember, TargetRaftNodeID: 4, IdempotencyKey: "c1-rem-irrev",
	})
	if err != nil {
		t.Fatalf("submit op4: %v", err)
	}
	l4, _ := d.AcquireOperationLease(ctx, cl1, op4.ID, "w4", time.Second)
	_, _ = d.TransitionClusterOperation(ctx, orgID, cl1, op4.ID, repository.OperationTransition{
		ExpectedFenceToken: l4.FenceToken, RequireFenceMatch: true,
		NextState: repository.OpStateRunning, IncrementAttempt: true,
	})
	_, _ = d.TransitionClusterOperation(ctx, orgID, cl1, op4.ID, repository.OperationTransition{
		ExpectedFenceToken: l4.FenceToken, RequireFenceMatch: true,
		NextState: repository.OpStateApplyingMembershipChange,
	})
	_ = d.ReleaseOperationLease(ctx, cl1, op4.ID, l4.FenceToken)
	if _, err := coord.CancelOperation(ctx, orgID, cl1, op4.ID); !errors.Is(err, repository.ErrConflict) {
		t.Fatalf("expected ErrConflict cancelling irreversible operation, got %v", err)
	}
}

func TestStartReconcilerCrashRecoveryScenario(t *testing.T) {
	d, orgID, cl1, _ := openClusterOpTestEnv(t)
	ctx := tenancy.WithScope(context.Background(), tenancy.Scope{OrgID: orgID, ActorUserID: "usr_1", Role: "org_owner", AuthType: "jwt"})

	dp := newStubDP()
	seed3NodeLiveStatus(dp, "clu-one", 1, 1)

	// 1. Worker A creates an operation, acquires a short lease, advances to applying_membership_change,
	//    and simulates a process crash BEFORE releasing its lease or persisting completion.
	coordA := cluster.NewOperationCoordinator(d, d, d, dp, cluster.OperationCoordinatorOptions{
		WorkerID:          "worker-A",
		LeaseTTL:          160 * time.Millisecond,
		DefaultTimeout:    10 * time.Second,
		DisableAsyncStart: true,
	})
	defer coordA.Stop()

	op, _, err := coordA.SubmitOperation(ctx, orgID, cl1, cluster.SubmitOperationInput{
		OpType: repository.OpAddLearner, TargetRaftNodeID: 4, TargetAddr: "127.0.0.1:9004", IdempotencyKey: "reconciler-crash-1",
	})
	if err != nil {
		t.Fatalf("SubmitOperation: %v", err)
	}
	leaseA, err := d.AcquireOperationLease(ctx, cl1, op.ID, "worker-A", 160*time.Millisecond)
	if err != nil {
		t.Fatalf("AcquireOperationLease A: %v", err)
	}
	if _, err := d.TransitionClusterOperation(ctx, orgID, cl1, op.ID, repository.OperationTransition{
		ExpectedFenceToken: leaseA.FenceToken, RequireFenceMatch: true,
		NextState: repository.OpStateRunning, IncrementAttempt: true, SetStartedAt: true,
	}); err != nil {
		t.Fatalf("Transition running: %v", err)
	}
	if _, err := d.TransitionClusterOperation(ctx, orgID, cl1, op.ID, repository.OperationTransition{
		ExpectedFenceToken: leaseA.FenceToken, RequireFenceMatch: true,
		NextState: repository.OpStateApplyingMembershipChange,
	}); err != nil {
		t.Fatalf("Transition applying: %v", err)
	}

	// Simulate that Data Plane Raft actually committed learner 4 while Worker A crashed.
	stLeader, _ := dp.FetchNodeStatus(ctx, "http://clu-one:8081")
	stLeader.Membership.Learners = append(stLeader.Membership.Learners, cluster.MemberInfo{NodeID: 4, Addr: "127.0.0.1:9004", Role: "learner"})
	dp.setStatus("http://clu-one:8081", stLeader)

	// 2. Worker B starts background reconciler BEFORE Worker A's lease expires.
	coordB := cluster.NewOperationCoordinator(d, d, d, dp, cluster.OperationCoordinatorOptions{
		WorkerID:          "worker-B",
		LeaseTTL:          time.Second,
		DefaultTimeout:    10 * time.Second,
		DisableAsyncStart: true,
	})
	recCtx, recCancel := context.WithCancel(context.Background())
	defer recCancel()

	// Immediate pass while leaseA is active must wait safely (ErrClusterLocked, no takeover).
	if _, err := coordB.ReconcilePendingPass(recCtx, 25*time.Millisecond); err != nil {
		t.Fatalf("ReconcilePendingPass: %v", err)
	}
	stillHeld, err := d.GetClusterOperation(ctx, orgID, cl1, op.ID)
	if err != nil {
		t.Fatalf("GetClusterOperation: %v", err)
	}
	if stillHeld.FenceToken != leaseA.FenceToken || stillHeld.State != repository.OpStateApplyingMembershipChange {
		t.Fatalf("expected active leaseA (fence=%d) respected before expiry; got fence=%d state=%s", leaseA.FenceToken, stillHeld.FenceToken, stillHeld.State)
	}

	// Start periodic reconciler: once leaseA expires, Worker B must acquire fence > leaseA.FenceToken,
	// perform read-only reconciliation (ZERO mutating Data Plane RPCs), and mark completed.
	coordB.StartReconciler(recCtx, 30*time.Millisecond)

	deadline := time.Now().Add(3 * time.Second)
	var recovered repository.ClusterOperation
	for time.Now().Before(deadline) {
		recovered, err = d.GetClusterOperation(ctx, orgID, cl1, op.ID)
		if err == nil && recovered.State == repository.OpStateCompleted {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if recovered.State != repository.OpStateCompleted {
		t.Fatalf("expected background reconciler to converge crashed op to completed, got state=%s reason=%s", recovered.State, recovered.ReconcileReason)
	}
	if recovered.FenceToken <= leaseA.FenceToken {
		t.Fatalf("expected higher fence token from Worker B takeover, got %d <= %d", recovered.FenceToken, leaseA.FenceToken)
	}
	if dp.addCalls.Load() != 0 || dp.promCalls.Load() != 0 || dp.remCalls.Load() != 0 || dp.xferCalls.Load() != 0 || dp.drainCalls.Load() != 0 {
		t.Fatalf("reconciler must never issue duplicate mutating Raft calls; got add=%d prom=%d rem=%d xfer=%d drain=%d",
			dp.addCalls.Load(), dp.promCalls.Load(), dp.remCalls.Load(), dp.xferCalls.Load(), dp.drainCalls.Load())
	}

	// Verify clean shutdown with context cancellation (no goroutine leaks / hangs).
	recCancel()
	coordB.Stop()
}

func TestExecuteOperationRenewalFailureCancelsExecution(t *testing.T) {
	d, orgID, cl1, _ := openClusterOpTestEnv(t)
	ctx := tenancy.WithScope(context.Background(), tenancy.Scope{OrgID: orgID, ActorUserID: "usr_1", Role: "org_owner", AuthType: "jwt"})

	dp := newStubDP()
	seed3NodeLiveStatus(dp, "clu-one", 1, 1)
	// Learner exists in config, but CommitIndex=10 while MatchIndex=0 -> ExecuteOperation waits in catchup!
	stLeader, _ := dp.FetchNodeStatus(ctx, "http://clu-one:8081")
	stLeader.CommitIndex = 10
	stLeader.Membership.Learners = append(stLeader.Membership.Learners, cluster.MemberInfo{NodeID: 4, Addr: "127.0.0.1:9004", Role: "learner"})
	dp.setStatus("http://clu-one:8081", stLeader)

	coord := cluster.NewOperationCoordinator(d, d, d, dp, cluster.OperationCoordinatorOptions{
		WorkerID:          "renew-worker",
		LeaseTTL:          150 * time.Millisecond, // renewal ticks every 50ms
		DefaultTimeout:    10 * time.Second,
		CatchupTimeout:    10 * time.Second,
		DisableAsyncStart: true,
	})
	defer coord.Stop()

	op, _, err := coord.SubmitOperation(ctx, orgID, cl1, cluster.SubmitOperationInput{
		OpType: repository.OpPromoteLearner, TargetRaftNodeID: 4, IdempotencyKey: "renew-cancel-prom",
	})
	if err != nil {
		t.Fatalf("SubmitOperation: %v", err)
	}

	// Externally release/revoke the lock while worker is waiting in catchup so its next RenewOperationLease fails!
	go func() {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			cur, gErr := d.GetClusterOperation(ctx, orgID, cl1, op.ID)
			if gErr == nil && cur.State == repository.OpStateWaitingForCatchup && cur.FenceToken > 0 {
				_ = d.ReleaseOperationLease(context.Background(), cl1, op.ID, cur.FenceToken)
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
	}()

	res, execErr := coord.ExecuteOperation(ctx, orgID, cl1, op.ID)
	if !errors.Is(execErr, context.Canceled) {
		t.Fatalf("expected ExecuteOperation to cancel cleanly on renewal failure, got state=%s err=%v", res.State, execErr)
	}
	if dp.promCalls.Load() != 0 {
		t.Fatalf("cancelled worker after lease loss must not invoke PromoteLearner; got %d calls", dp.promCalls.Load())
	}
	cur, _ := d.GetClusterOperation(ctx, orgID, cl1, op.ID)
	if cur.State == repository.OpStateFailed {
		t.Fatalf("expected cancelled worker not to falsely mark op failed; got state=%s", cur.State)
	}
}
