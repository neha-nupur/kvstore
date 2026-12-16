package client

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"sync"
	"time"

	"kvstore/internal/explorer"
	"kvstore/internal/hlc"
	"kvstore/internal/transport"
)

var ErrNoLeaderFound = errors.New("client: unable to find cluster leader")

type Client struct {
	mu      sync.Mutex
	addrs   []string
	leader  string
	tp      *transport.TCPTransport
	retries int
	backoff time.Duration
}

func New(addrs []string) *Client {
	clk := hlc.NewClock(0, int64(500*time.Millisecond))
	return &Client{
		addrs:   append([]string{}, addrs...),
		tp:      transport.NewTCPTransport().WithClock(clk),
		retries: 6,
		backoff: 100 * time.Millisecond,
	}
}

// WithClock overrides the Hybrid Logical Clock used by the client transport
// for request/reply causal timestamp propagation (nil disables client stamping).
func (c *Client) WithClock(clk *hlc.Clock) *Client {
	c.tp = c.tp.WithClock(clk)
	return c
}

// WithTLS enables TLS for every call this client makes. A nil cfg is a
// no-op (plaintext, the default). Every node in the target cluster must be
// configured consistently — TLS is a cluster-wide setting, not negotiated
// per connection. Returns the client for chaining.
func (c *Client) WithTLS(cfg *tls.Config) *Client {
	c.tp = c.tp.WithTLS(cfg)
	return c
}

func (c *Client) currentTargets() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leader != "" {
		targets := []string{c.leader}
		for _, a := range c.addrs {
			if a != c.leader {
				targets = append(targets, a)
			}
		}
		return targets
	}
	return append([]string{}, c.addrs...)
}

func (c *Client) setLeader(addr string) {
	if addr == "" {
		return
	}
	c.mu.Lock()
	c.leader = addr
	c.mu.Unlock()
}

func (c *Client) clearLeader(addr string) {
	c.mu.Lock()
	if c.leader == addr {
		c.leader = ""
	}
	c.mu.Unlock()
}

func (c *Client) do(ctx context.Context, req transport.ClientRequest) (*transport.ClientReply, error) {
	var lastErr error
	for attempt := 0; attempt < c.retries; attempt++ {
		targets := c.currentTargets()
		for _, addr := range targets {
			cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			reply, err := c.tp.ClientCall(cctx, addr, req)
			cancel()
			if err != nil {
				c.clearLeader(addr)
				lastErr = err
				continue
			}
			if reply.NotLeader {
				c.clearLeader(addr)
				if reply.LeaderHint != "" {
					c.setLeader(reply.LeaderHint)
				}
				lastErr = fmt.Errorf("client: %s is not leader", addr)
				continue
			}
			if reply.Err != "" {
				return reply, errors.New(reply.Err)
			}
			c.setLeader(addr)
			return reply, nil
		}
		select {
		case <-time.After(c.backoff * time.Duration(attempt+1)):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if lastErr == nil {
		lastErr = ErrNoLeaderFound
	}
	return nil, lastErr
}

func (c *Client) Get(ctx context.Context, key string) ([]byte, bool, error) {
	reply, err := c.do(ctx, transport.ClientRequest{Op: transport.OpGet, Key: key})
	if err != nil {
		return nil, false, err
	}
	return reply.Value, reply.Found, nil
}

func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	_, err := c.do(ctx, transport.ClientRequest{Op: transport.OpPut, Key: key, Value: value})
	return err
}

func (c *Client) PutWithExpiresAt(ctx context.Context, key string, value []byte, expiresAtNs int64) error {
	_, err := c.do(ctx, transport.ClientRequest{Op: transport.OpPut, Key: key, Value: value, ExpiresAtNs: expiresAtNs})
	return err
}

func (c *Client) PutWithTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	var exp int64
	if ttl > 0 {
		exp = time.Now().Add(ttl).UnixNano()
	}
	return c.PutWithExpiresAt(ctx, key, value, exp)
}

func (c *Client) Explore(ctx context.Context, req transport.ExploreRequest) (*transport.ExploreReply, error) {
	reply, err := c.do(ctx, transport.ClientRequest{
		Op:      transport.OpExplore,
		Explore: &req,
	})
	if err != nil {
		return nil, err
	}
	if reply.Explore == nil {
		return nil, errors.New("client: empty explore response")
	}
	return reply.Explore, nil
}

func (c *Client) InspectKey(ctx context.Context, req transport.ExploreRequest) (*explorer.KeyInspection, error) {
	req.Kind = transport.ExploreInspectKey
	rep, err := c.Explore(ctx, req)
	if err != nil {
		return nil, err
	}
	if rep.Inspection == nil {
		return nil, errors.New("client: missing inspection payload")
	}
	return rep.Inspection, nil
}

func (c *Client) QueryKeys(ctx context.Context, req transport.ExploreRequest) (*explorer.KeyListResult, error) {
	req.Kind = transport.ExploreQueryKeys
	rep, err := c.Explore(ctx, req)
	if err != nil {
		return nil, err
	}
	if rep.KeyList == nil {
		return nil, errors.New("client: missing key_list payload")
	}
	return rep.KeyList, nil
}

func (c *Client) InspectKeyVersion(ctx context.Context, req transport.ExploreRequest) (*explorer.VersionSummary, error) {
	req.Kind = transport.ExploreKeyVersion
	rep, err := c.Explore(ctx, req)
	if err != nil {
		return nil, err
	}
	if rep.Version == nil {
		return nil, errors.New("client: missing version payload")
	}
	return rep.Version, nil
}

func (c *Client) CompareKeyVersions(ctx context.Context, req transport.ExploreRequest) (*explorer.VersionComparison, error) {
	req.Kind = transport.ExploreCompareVersions
	rep, err := c.Explore(ctx, req)
	if err != nil {
		return nil, err
	}
	if rep.Comparison == nil {
		return nil, errors.New("client: missing comparison payload")
	}
	return rep.Comparison, nil
}

func (c *Client) ShardStats(ctx context.Context, shardID string) (*explorer.ShardStatistics, error) {
	rep, err := c.Explore(ctx, transport.ExploreRequest{
		Kind:    transport.ExploreShardStats,
		ShardID: shardID,
	})
	if err != nil {
		return nil, err
	}
	if rep.Stats == nil {
		return nil, errors.New("client: missing stats payload")
	}
	return rep.Stats, nil
}

func (c *Client) ParticipantTxns(ctx context.Context) ([]explorer.TransactionInspection, error) {
	rep, err := c.Explore(ctx, transport.ExploreRequest{
		Kind: transport.ExploreParticipantTxns,
	})
	if err != nil {
		return nil, err
	}
	return rep.Txns, nil
}

func (c *Client) Delete(ctx context.Context, key string) error {
	_, err := c.do(ctx, transport.ClientRequest{Op: transport.OpDelete, Key: key})
	return err
}

func (c *Client) Txn(ctx context.Context, ops []transport.KVOp) error {
	_, err := c.do(ctx, transport.ClientRequest{Op: transport.OpTxn, Ops: ops})
	return err
}

// PrepareTxn asks this shard to vote on (and, if it votes yes, lock) the
// given writes under txnID as phase one of a cross-shard two-phase commit.
// See internal/mvcc's Intent doc comment and cmd/kvgateway's coordinator
// for the full protocol this participates in.
func (c *Client) PrepareTxn(ctx context.Context, txnID uint64, ops []transport.KVOp) (prepared bool, conflictKeys []string, err error) {
	reply, err := c.do(ctx, transport.ClientRequest{Op: transport.OpPrepareTxn, TxnID: txnID, Ops: ops})
	if err != nil {
		return false, nil, err
	}
	return reply.Prepared, reply.ConflictKeys, nil
}

// CommitPreparedTxn resolves a previously prepared txnID to committed on
// this shard. Idempotent — safe for a coordinator to retry after a
// timeout or during crash recovery.
func (c *Client) CommitPreparedTxn(ctx context.Context, txnID uint64) error {
	_, err := c.do(ctx, transport.ClientRequest{Op: transport.OpCommitPreparedTxn, TxnID: txnID})
	return err
}

// AbortPreparedTxn resolves a previously prepared txnID to aborted on this
// shard, releasing its locks. Idempotent and safe to call even if this
// shard never prepared txnID at all.
func (c *Client) AbortPreparedTxn(ctx context.Context, txnID uint64) error {
	_, err := c.do(ctx, transport.ClientRequest{Op: transport.OpAbortPreparedTxn, TxnID: txnID})
	return err
}

func (c *Client) Status(ctx context.Context, addr string) (string, error) {
	reply, err := c.tp.ClientCall(ctx, addr, transport.ClientRequest{Op: transport.OpStatus})
	if err != nil {
		return "", err
	}
	return reply.StatusText, nil
}

// InspectShardStatus queries peers in priority order (leader first) to obtain
// authoritative live Raft membership and leadership metadata over TCP.
func (c *Client) InspectShardStatus(ctx context.Context) (*transport.ShardStatusSummary, error) {
	targets := c.currentTargets()
	var fallback *transport.ShardStatusSummary
	var lastErr error
	for _, addr := range targets {
		cctx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
		reply, err := c.tp.ClientCall(cctx, addr, transport.ClientRequest{Op: transport.OpStatus})
		cancel()
		if err != nil {
			c.clearLeader(addr)
			lastErr = err
			continue
		}
		if reply.StatusInfo != nil {
			if reply.StatusInfo.Role == "leader" {
				c.setLeader(addr)
				return reply.StatusInfo, nil
			}
			if fallback == nil || reply.StatusInfo.Term >= fallback.Term {
				fallback = reply.StatusInfo
			}
		}
	}
	if fallback != nil {
		return fallback, nil
	}
	if lastErr == nil {
		lastErr = ErrNoLeaderFound
	}
	return nil, lastErr
}
