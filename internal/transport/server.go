package transport

import (
	"context"
	"crypto/tls"
	"encoding/gob"
	"errors"
	"fmt"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"kvstore/internal/explorer"
	"kvstore/internal/hlc"
	"kvstore/internal/metrics"
	"kvstore/internal/mvcc"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
)

type Server struct {
	addr            string
	node            *raft.Node
	engine          *storage.Engine
	listener        net.Listener
	wg              sync.WaitGroup
	inflightClients sync.WaitGroup
	stopCh          chan struct{}
	stopOnce        sync.Once
	draining        atomic.Bool
	tlsConfig       *tls.Config       // nil => plaintext TCP, unchanged from before TLS support existed
	metrics         *metrics.Registry // nil => no instrumentation, zero overhead
}

func NewServer(addr string, node *raft.Node, engine *storage.Engine) *Server {
	return &Server{addr: addr, node: node, engine: engine, stopCh: make(chan struct{})}
}

// WithTLS enables TLS on this server's listener. Passing a nil config is a
// no-op (equivalent to never calling WithTLS), so callers can wire an
// optional -tls flag straight through without a branch. Must be called
// before Start.
func (s *Server) WithTLS(cfg *tls.Config) *Server {
	s.tlsConfig = cfg
	return s
}

// WithMetrics attaches a metrics registry that every client-facing
// operation (get/put/delete/txn) will report its latency, outcome, and
// in-flight count to. A nil registry (the default) disables instrumentation
// entirely — no locks taken, no allocations — so a node run without the
// HTTP API / AI layer pays nothing for this.
func (s *Server) WithMetrics(reg *metrics.Registry) *Server {
	s.metrics = reg
	return s
}

func (s *Server) Start() error {
	var ln net.Listener
	var err error
	if s.tlsConfig != nil {
		ln, err = tls.Listen("tcp", s.addr, s.tlsConfig)
	} else {
		ln, err = net.Listen("tcp", s.addr)
	}
	if err != nil {
		return err
	}
	s.listener = ln
	s.wg.Add(1)
	go s.acceptLoop()
	return nil
}

func (s *Server) Addr() string {
	if s.listener == nil {
		return s.addr
	}
	return s.listener.Addr().String()
}

// BeginDrain stops accepting new client requests immediately while allowing
// already-running client requests and consensus RPCs to finish cleanly.
func (s *Server) BeginDrain() {
	s.draining.Store(true)
}

// WaitInflightClients waits until all active client RPC handlers complete or ctx expires.
func (s *Server) WaitInflightClients(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		s.inflightClients.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Server) Stop() error {
	s.draining.Store(true)
	s.stopOnce.Do(func() {
		close(s.stopCh)
		if s.listener != nil {
			_ = s.listener.Close()
		}
	})
	s.wg.Wait()
	return nil
}

// StopWithContext initiates client draining, waits up to ctx for in-flight
// client RPCs, then closes the TCP listener and waits for active handlers.
func (s *Server) StopWithContext(ctx context.Context) error {
	s.BeginDrain()
	waitErr := s.WaitInflightClients(ctx)
	_ = s.Stop()
	return waitErr
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.stopCh:
				return
			default:
				continue
			}
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.handleConn(conn)
		}()
	}
}

func (s *Server) handleConn(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	var env Envelope
	dec := gob.NewDecoder(conn)
	if err := dec.Decode(&env); err != nil {
		return
	}

	reply := s.dispatch(&env)

	enc := gob.NewEncoder(conn)
	_ = enc.Encode(reply)
}

func (s *Server) dispatch(env *Envelope) EnvelopeReply {
	switch env.Kind {
	case KindRequestVote:
		return EnvelopeReply{RequestVoteReply: s.node.HandleRequestVote(env.RequestVote)}
	case KindAppendEntries:
		return EnvelopeReply{AppendEntriesReply: s.node.HandleAppendEntries(env.AppendEntries)}
	case KindInstallSnapshot:
		return EnvelopeReply{InstallSnapshotReply: s.node.HandleInstallSnapshot(env.InstallSnapshot)}
	case KindTimeoutNow:
		return EnvelopeReply{TimeoutNowReply: s.node.HandleTimeoutNow(env.TimeoutNow)}
	case KindClientRequest:
		if s.draining.Load() {
			return EnvelopeReply{ClientReply: &ClientReply{
				NotLeader:  true,
				LeaderHint: s.leaderHint(),
				Err:        "node is shutting down",
			}}
		}
		s.inflightClients.Add(1)
		defer s.inflightClients.Done()
		return EnvelopeReply{ClientReply: s.handleClientRequest(env.ClientRequest)}
	default:
		return EnvelopeReply{Err: "unknown request kind"}
	}
}

func (s *Server) leaderHint() string {
	status := s.node.StatusSnapshot()
	if !status.HasLeader {
		return ""
	}
	if addr, ok := status.Config.Voters[status.Leader]; ok {
		return addr
	}
	if status.Config.Joint {
		if addr, ok := status.Config.OldVoters[status.Leader]; ok {
			return addr
		}
	}
	return ""
}

func (s *Server) handleClientRequest(req *ClientRequest) *ClientReply {
	if s.metrics == nil {
		return s.handleClientRequestInner(req)
	}

	opName := opCounterName(req.Op)
	s.metrics.Gauge("inflight_ops").Add(1)
	stop := s.metrics.Histogram("op_latency_ms").StartTimer()
	defer func() {
		s.metrics.Gauge("inflight_ops").Add(-1)
		stop()
	}()

	s.metrics.Counter("ops_total").Inc()
	s.metrics.Counter(opName).Inc()

	reply := s.handleClientRequestInner(req)
	if reply.Err != "" {
		s.metrics.Counter("ops_errors_total").Inc()
	}
	return reply
}

func opCounterName(op ClientOpKind) string {
	switch op {
	case OpGet:
		return "ops_get_total"
	case OpPut:
		return "ops_put_total"
	case OpDelete:
		return "ops_delete_total"
	case OpTxn:
		return "ops_txn_total"
	case OpStatus:
		return "ops_status_total"
	case OpPrepareTxn:
		return "ops_prepare_total"
	case OpCommitPreparedTxn:
		return "ops_commit_prepared_total"
	case OpAbortPreparedTxn:
		return "ops_abort_prepared_total"
	case OpExplore:
		return "ops_explore_total"
	default:
		return "ops_unknown_total"
	}
}

func (s *Server) stampReplyHLC(reply *ClientReply) *ClientReply {
	if reply == nil {
		return nil
	}
	if reply.HLC.IsZero() && s.engine != nil && s.engine.Clock() != nil {
		reply.HLC = s.engine.Clock().Now()
	}
	return reply
}

func (s *Server) handleClientRequestInner(req *ClientRequest) *ClientReply {
	if req == nil {
		return &ClientReply{Err: "nil request"}
	}
	if !req.HLC.IsZero() && s.engine != nil {
		if _, err := s.engine.ObserveRemoteHLC(req.HLC); err != nil {
			return &ClientReply{Err: err.Error()}
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var rep *ClientReply
	switch req.Op {
	case OpGet:
		txn, err := s.engine.Begin(ctx)
		if err != nil {
			rep = s.notLeaderOrError(err)
			break
		}
		val, found := txn.Get(req.Key)
		txn.Rollback()
		rep = &ClientReply{Value: val, Found: found}

	case OpPut:
		txn, err := s.engine.Begin(ctx)
		if err != nil {
			rep = s.notLeaderOrError(err)
			break
		}
		if req.ExpiresAtNs > 0 {
			txn.PutWithExpiresAt(req.Key, req.Value, req.ExpiresAtNs)
		} else {
			txn.Put(req.Key, req.Value)
		}
		ts, err := txn.Commit(ctx)
		if err != nil {
			rep = s.commitError(err)
			break
		}
		rep = &ClientReply{CommitTs: ts.String(), HLC: ts}

	case OpDelete:
		txn, err := s.engine.Begin(ctx)
		if err != nil {
			rep = s.notLeaderOrError(err)
			break
		}
		txn.Delete(req.Key)
		ts, err := txn.Commit(ctx)
		if err != nil {
			rep = s.commitError(err)
			break
		}
		rep = &ClientReply{CommitTs: ts.String(), HLC: ts}

	case OpTxn:
		txn, err := s.engine.Begin(ctx)
		if err != nil {
			rep = s.notLeaderOrError(err)
			break
		}
		for _, op := range req.Ops {
			switch op.Kind {
			case OpPut:
				if op.ExpiresAtNs > 0 {
					txn.PutWithExpiresAt(op.Key, op.Value, op.ExpiresAtNs)
				} else {
					txn.Put(op.Key, op.Value)
				}
			case OpDelete:
				txn.Delete(op.Key)
			case OpGet:
				txn.Get(op.Key)
			}
		}
		ts, err := txn.Commit(ctx)
		if err != nil {
			rep = s.commitError(err)
			break
		}
		rep = &ClientReply{CommitTs: ts.String(), HLC: ts}

	case OpStatus:
		status := s.node.StatusSnapshot()
		summary := &ShardStatusSummary{
			NodeID:    uint64(status.ID),
			Role:      status.Role.String(),
			Term:      status.Term,
			Leader:    uint64(status.Leader),
			HasLeader: status.HasLeader,
			Joint:     status.Config.Joint,
		}
		for id, addr := range status.Config.Voters {
			summary.Voters = append(summary.Voters, ShardMemberSummary{NodeID: uint64(id), Addr: addr, Role: "voter"})
		}
		for id, addr := range status.Config.OldVoters {
			summary.OldVoters = append(summary.OldVoters, ShardMemberSummary{NodeID: uint64(id), Addr: addr, Role: "old_voter"})
		}
		for id, addr := range status.Config.Learners {
			summary.Learners = append(summary.Learners, ShardMemberSummary{NodeID: uint64(id), Addr: addr, Role: "learner"})
		}
		sort.Slice(summary.Voters, func(i, j int) bool { return summary.Voters[i].NodeID < summary.Voters[j].NodeID })
		sort.Slice(summary.OldVoters, func(i, j int) bool { return summary.OldVoters[i].NodeID < summary.OldVoters[j].NodeID })
		sort.Slice(summary.Learners, func(i, j int) bool { return summary.Learners[i].NodeID < summary.Learners[j].NodeID })
		rep = &ClientReply{
			StatusText: fmt.Sprintf(
				"id=%d role=%s term=%d leader=%d hasLeader=%v commit=%d applied=%d lastLog=%d snapshot=%d config=%s",
				status.ID, status.Role, status.Term, status.Leader, status.HasLeader,
				status.CommitIndex, status.LastApplied, status.LastLogIdx, status.SnapshotIdx, status.Config.String(),
			),
			StatusInfo: summary,
		}

	case OpPrepareTxn:
		writes := make([]mvcc.WriteOp, 0, len(req.Ops))
		for _, op := range req.Ops {
			switch op.Kind {
			case OpPut:
				writes = append(writes, mvcc.WriteOp{Key: op.Key, Value: op.Value, ExpiresAtNs: op.ExpiresAtNs})
			case OpDelete:
				writes = append(writes, mvcc.WriteOp{Key: op.Key, Delete: true})
			}
		}
		prepared, conflicts, err := s.engine.PrepareTxn(ctx, req.TxnID, writes)
		if err != nil {
			rep = s.notLeaderOrError(err)
			break
		}
		rep = &ClientReply{Prepared: prepared, ConflictKeys: conflicts}

	case OpCommitPreparedTxn:
		ts, err := s.engine.CommitPreparedTxn(ctx, req.TxnID)
		if err != nil {
			rep = s.notLeaderOrError(err)
			break
		}
		rep = &ClientReply{CommitTs: ts.String(), HLC: ts}

	case OpAbortPreparedTxn:
		if err := s.engine.AbortPreparedTxn(ctx, req.TxnID); err != nil {
			rep = s.notLeaderOrError(err)
			break
		}
		rep = &ClientReply{}

	case OpExplore:
		rep = s.handleExploreRequest(ctx, req.Explore)

	default:
		rep = &ClientReply{Err: "unknown op"}
	}
	return s.stampReplyHLC(rep)
}

var _ = hlc.Zero

func (s *Server) notLeaderOrError(err error) *ClientReply {
	if errors.Is(err, raft.ErrNotLeader) {
		return &ClientReply{NotLeader: true, LeaderHint: s.leaderHint(), Err: err.Error()}
	}
	return &ClientReply{Err: err.Error()}
}

func (s *Server) commitError(err error) *ClientReply {
	var conflict *storage.ErrConflict
	if errors.As(err, &conflict) {
		return &ClientReply{Err: conflict.Error()}
	}
	if errors.Is(err, raft.ErrNotLeader) {
		return &ClientReply{NotLeader: true, LeaderHint: s.leaderHint(), Err: err.Error()}
	}
	return &ClientReply{Err: err.Error()}
}

func (s *Server) handleExploreRequest(ctx context.Context, er *ExploreRequest) *ClientReply {
	if er == nil {
		return &ClientReply{Err: "nil explore request"}
	}
	switch er.Kind {
	case ExploreInspectKey:
		insp, err := s.engine.ExploreInspectKey(ctx, er.Consistency, er.AsOf, mvcc.InspectKeyOptions{
			Key:             er.Key,
			IncludeHistory:  er.IncludeHistory,
			IncludeValue:    er.IncludeValue,
			IncludeFull:     er.IncludeFull,
			MaxVersions:     er.MaxVersions,
			MaxPreviewBytes: er.MaxPreviewBytes,
			ShardID:         er.ShardID,
			TopologyVersion: er.TopologyVersion,
		})
		if err != nil {
			return s.notLeaderOrError(err)
		}
		return &ClientReply{Explore: &ExploreReply{Inspection: &insp}}

	case ExploreQueryKeys:
		res, err := s.engine.ExploreQueryKeys(ctx, er.Consistency, er.AsOf, mvcc.KeyQueryOptions{
			Prefix:            er.Prefix,
			StartKey:          er.StartKey,
			EndKey:            er.EndKey,
			IncludeStart:      er.IncludeStart,
			IncludeEnd:        er.IncludeEnd,
			AfterKey:          er.AfterKey,
			Limit:             er.Limit,
			MaxScanKeys:       er.MaxScanKeys,
			MaxPreviewBytes:   er.MaxPreviewBytes,
			IncludeTombstones: er.IncludeTombstones,
			IncludeExpired:    er.IncludeExpired,
			ShardID:           er.ShardID,
			TopologyVersion:   er.TopologyVersion,
		})
		if err != nil {
			return s.notLeaderOrError(err)
		}
		return &ClientReply{Explore: &ExploreReply{KeyList: &res}}

	case ExploreKeyVersion:
		ts, ok := explorer.ParseVersionID(er.VersionID)
		if !ok {
			return &ClientReply{Err: "invalid version_id"}
		}
		ver, found, err := s.engine.ExploreKeyVersion(ctx, er.Consistency == explorer.ConsistencyLinearizable || er.Consistency == "", er.Key, ts, er.MaxPreviewBytes, er.IncludeFull)
		if err != nil {
			return s.notLeaderOrError(err)
		}
		if !found {
			return &ClientReply{Err: mvcc.ErrVersionNotFound.Error()}
		}
		return &ClientReply{Explore: &ExploreReply{Version: &ver}}

	case ExploreCompareVersions:
		leftTs, ok1 := explorer.ParseVersionID(er.CompareLeftID)
		rightTs, ok2 := explorer.ParseVersionID(er.CompareRightID)
		if !ok1 || !ok2 {
			return &ClientReply{Err: "invalid compare version_id"}
		}
		cmp, err := s.engine.ExploreCompareVersions(ctx, er.Key, leftTs, rightTs, er.MaxPreviewBytes)
		if err != nil {
			return &ClientReply{Err: err.Error()}
		}
		return &ClientReply{Explore: &ExploreReply{Comparison: &cmp}}

	case ExploreShardStats:
		st := s.engine.ExploreShardStats(er.ShardID)
		return &ClientReply{Explore: &ExploreReply{Stats: &st}}

	case ExploreParticipantTxns:
		txns := s.engine.ExploreParticipantTxns()
		return &ClientReply{Explore: &ExploreReply{Txns: txns}}

	default:
		return &ClientReply{Err: "unknown explore operation"}
	}
}
