package transport

import (
	"context"
	"crypto/tls"
	"encoding/gob"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"kvstore/internal/metrics"
	"kvstore/internal/mvcc"
	"kvstore/internal/raft"
	"kvstore/internal/storage"
)

type Server struct {
	addr      string
	node      *raft.Node
	engine    *storage.Engine
	listener  net.Listener
	wg        sync.WaitGroup
	stopCh    chan struct{}
	tlsConfig *tls.Config       // nil => plaintext TCP, unchanged from before TLS support existed
	metrics   *metrics.Registry // nil => no instrumentation, zero overhead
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

func (s *Server) Stop() error {
	close(s.stopCh)
	if s.listener != nil {
		s.listener.Close()
	}
	s.wg.Wait()
	return nil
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
	default:
		return "ops_unknown_total"
	}
}

func (s *Server) handleClientRequestInner(req *ClientRequest) *ClientReply {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	switch req.Op {
	case OpGet:
		txn, err := s.engine.Begin(ctx)
		if err != nil {
			return s.notLeaderOrError(err)
		}
		val, found := txn.Get(req.Key)
		txn.Rollback()
		return &ClientReply{Value: val, Found: found}

	case OpPut:
		txn, err := s.engine.Begin(ctx)
		if err != nil {
			return s.notLeaderOrError(err)
		}
		txn.Put(req.Key, req.Value)
		ts, err := txn.Commit(ctx)
		if err != nil {
			return s.commitError(err)
		}
		return &ClientReply{CommitTs: ts.String()}

	case OpDelete:
		txn, err := s.engine.Begin(ctx)
		if err != nil {
			return s.notLeaderOrError(err)
		}
		txn.Delete(req.Key)
		ts, err := txn.Commit(ctx)
		if err != nil {
			return s.commitError(err)
		}
		return &ClientReply{CommitTs: ts.String()}

	case OpTxn:
		txn, err := s.engine.Begin(ctx)
		if err != nil {
			return s.notLeaderOrError(err)
		}
		for _, op := range req.Ops {
			switch op.Kind {
			case OpPut:
				txn.Put(op.Key, op.Value)
			case OpDelete:
				txn.Delete(op.Key)
			case OpGet:
				txn.Get(op.Key)
			}
		}
		ts, err := txn.Commit(ctx)
		if err != nil {
			return s.commitError(err)
		}
		return &ClientReply{CommitTs: ts.String()}

	case OpStatus:
		status := s.node.StatusSnapshot()
		return &ClientReply{StatusText: fmt.Sprintf(
			"id=%d role=%s term=%d leader=%d hasLeader=%v commit=%d applied=%d lastLog=%d snapshot=%d config=%s",
			status.ID, status.Role, status.Term, status.Leader, status.HasLeader,
			status.CommitIndex, status.LastApplied, status.LastLogIdx, status.SnapshotIdx, status.Config.String(),
		)}

	case OpPrepareTxn:
		writes := make([]mvcc.WriteOp, 0, len(req.Ops))
		for _, op := range req.Ops {
			switch op.Kind {
			case OpPut:
				writes = append(writes, mvcc.WriteOp{Key: op.Key, Value: op.Value})
			case OpDelete:
				writes = append(writes, mvcc.WriteOp{Key: op.Key, Delete: true})
			}
		}
		prepared, conflicts, err := s.engine.PrepareTxn(ctx, req.TxnID, writes)
		if err != nil {
			return s.notLeaderOrError(err)
		}
		return &ClientReply{Prepared: prepared, ConflictKeys: conflicts}

	case OpCommitPreparedTxn:
		ts, err := s.engine.CommitPreparedTxn(ctx, req.TxnID)
		if err != nil {
			return s.notLeaderOrError(err)
		}
		return &ClientReply{CommitTs: ts.String()}

	case OpAbortPreparedTxn:
		if err := s.engine.AbortPreparedTxn(ctx, req.TxnID); err != nil {
			return s.notLeaderOrError(err)
		}
		return &ClientReply{}

	default:
		return &ClientReply{Err: "unknown op"}
	}
}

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
