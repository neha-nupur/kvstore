package transport

import (
	"context"
	"crypto/tls"
	"encoding/gob"
	"errors"
	"fmt"
	"net"
	"time"

	"kvstore/internal/hlc"
	"kvstore/internal/raft"
)

var ErrRemote = errors.New("transport: remote error")

type TCPTransport struct {
	dialTimeout time.Duration
	tlsConfig   *tls.Config // nil => plaintext TCP, the historical default
	clock       *hlc.Clock
}

func NewTCPTransport() *TCPTransport {
	return &TCPTransport{dialTimeout: 2 * time.Second}
}

// WithClock attaches a Hybrid Logical Clock used to stamp outgoing client RPCs
// (when HLC is unset) and validate/fold incoming reply HLC timestamps.
func (t *TCPTransport) WithClock(clk *hlc.Clock) *TCPTransport {
	t.clock = clk
	return t
}

// WithTLS enables TLS for every outbound call this transport makes. A nil
// config restores plaintext behavior. Every peer in a cluster must agree on
// whether TLS is in use — this is a cluster-wide setting exposed via the
// kvnode -tls flag, not negotiated per connection.
func (t *TCPTransport) WithTLS(cfg *tls.Config) *TCPTransport {
	t.tlsConfig = cfg
	return t
}

func (t *TCPTransport) call(ctx context.Context, addr string, env Envelope) (*EnvelopeReply, error) {
	deadline := time.Now().Add(2 * time.Second)
	if d, ok := ctx.Deadline(); ok {
		deadline = d
	}
	var conn net.Conn
	var err error
	if t.tlsConfig != nil {
		tlsDialer := &tls.Dialer{NetDialer: &net.Dialer{Timeout: t.dialTimeout}, Config: t.tlsConfig}
		conn, err = tlsDialer.DialContext(ctx, "tcp", addr)
	} else {
		dialer := net.Dialer{Timeout: t.dialTimeout}
		conn, err = dialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(deadline)

	enc := gob.NewEncoder(conn)
	if err := enc.Encode(env); err != nil {
		return nil, err
	}
	var reply EnvelopeReply
	dec := gob.NewDecoder(conn)
	if err := dec.Decode(&reply); err != nil {
		return nil, err
	}
	if reply.Err != "" {
		return &reply, fmt.Errorf("%w: %s", ErrRemote, reply.Err)
	}
	return &reply, nil
}

func (t *TCPTransport) RequestVote(ctx context.Context, target raft.NodeID, addr string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	reply, err := t.call(ctx, addr, Envelope{Kind: KindRequestVote, RequestVote: args})
	if err != nil {
		return nil, err
	}
	return reply.RequestVoteReply, nil
}

func (t *TCPTransport) AppendEntries(ctx context.Context, target raft.NodeID, addr string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	reply, err := t.call(ctx, addr, Envelope{Kind: KindAppendEntries, AppendEntries: args})
	if err != nil {
		return nil, err
	}
	return reply.AppendEntriesReply, nil
}

func (t *TCPTransport) InstallSnapshot(ctx context.Context, target raft.NodeID, addr string, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	reply, err := t.call(ctx, addr, Envelope{Kind: KindInstallSnapshot, InstallSnapshot: args})
	if err != nil {
		return nil, err
	}
	return reply.InstallSnapshotReply, nil
}

func (t *TCPTransport) TimeoutNow(ctx context.Context, target raft.NodeID, addr string, args *raft.TimeoutNowArgs) (*raft.TimeoutNowReply, error) {
	reply, err := t.call(ctx, addr, Envelope{Kind: KindTimeoutNow, TimeoutNow: args})
	if err != nil {
		return nil, err
	}
	return reply.TimeoutNowReply, nil
}

func (t *TCPTransport) ClientCall(ctx context.Context, addr string, req ClientRequest) (*ClientReply, error) {
	if req.HLC.IsZero() && t.clock != nil {
		req.HLC = t.clock.Now()
	}
	reply, err := t.call(ctx, addr, Envelope{Kind: KindClientRequest, ClientRequest: &req})
	if err != nil {
		if reply != nil && reply.ClientReply != nil {
			return reply.ClientReply, err
		}
		return nil, err
	}
	if reply.ClientReply != nil && !reply.ClientReply.HLC.IsZero() && t.clock != nil {
		if _, obsErr := t.clock.ObserveRemote(reply.ClientReply.HLC); obsErr != nil {
			return reply.ClientReply, obsErr
		}
	}
	return reply.ClientReply, nil
}
