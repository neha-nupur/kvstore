package dataplane

import (
	"context"
	"errors"

	"kvstore/internal/controlplane/cluster"
)

// ClusterAdminAdapter bridges *Client to cluster.DataPlaneAdmin without
// creating a circular package dependency between cluster and dataplane.
type ClusterAdminAdapter struct {
	Client *Client
}

var _ cluster.DataPlaneAdmin = (*ClusterAdminAdapter)(nil)

func toClusterMembership(m *MembershipInfo) *cluster.MembershipInfo {
	if m == nil {
		return nil
	}
	voters := make([]cluster.MemberInfo, len(m.Voters))
	for i, v := range m.Voters {
		voters[i] = cluster.MemberInfo{NodeID: v.NodeID, Addr: v.Addr, Role: v.Role}
	}
	oldVoters := make([]cluster.MemberInfo, len(m.OldVoters))
	for i, v := range m.OldVoters {
		oldVoters[i] = cluster.MemberInfo{NodeID: v.NodeID, Addr: v.Addr, Role: v.Role}
	}
	learners := make([]cluster.MemberInfo, len(m.Learners))
	for i, l := range m.Learners {
		learners[i] = cluster.MemberInfo{NodeID: l.NodeID, Addr: l.Addr, Role: l.Role}
	}
	return &cluster.MembershipInfo{
		Voters:    voters,
		OldVoters: oldVoters,
		Learners:  learners,
		Joint:     m.Joint,
	}
}

func toClusterAdminOutcome(res AdminClusterResult, err error) (cluster.AdminOutcome, error) {
	out := cluster.AdminOutcome{
		OK:                     res.OK,
		OperationID:            res.OperationID,
		NodeID:                 res.NodeID,
		NewLeader:              res.NewLeader,
		Term:                   res.Term,
		LeadershipTransferred:  res.LeadershipTransferred,
		Removed:                res.Removed,
		RequiresReconciliation: res.RequiresReconciliation,
		Status:                 res.Status,
		NextStep:               res.NextStep,
		PeerRemovalError:       res.PeerRemovalError,
		Membership:             toClusterMembership(res.Membership),
	}
	if err != nil {
		out.Ambiguous = errors.Is(err, ErrUnreachable) || errors.Is(err, context.DeadlineExceeded)
	}
	return out, err
}

func (a *ClusterAdminAdapter) FetchNodeStatus(ctx context.Context, httpEndpoint string) (cluster.LiveNodeStatus, error) {
	st, err := a.Client.FetchNodeStatus(ctx, httpEndpoint)
	if err != nil {
		return cluster.LiveNodeStatus{}, err
	}
	prog := make([]cluster.ReplicationProgress, len(st.ReplicationProgress))
	for i, p := range st.ReplicationProgress {
		prog[i] = cluster.ReplicationProgress{
			NodeID:     p.NodeID,
			Addr:       p.Addr,
			Role:       p.Role,
			MatchIndex: p.MatchIndex,
			NextIndex:  p.NextIndex,
			Lag:        p.Lag,
		}
	}
	return cluster.LiveNodeStatus{
		NodeID:              st.NodeID,
		Role:                st.Role,
		Term:                st.Term,
		Leader:              st.Leader,
		HasLeader:           st.HasLeader,
		CommitIndex:         st.CommitIndex,
		LastApplied:         st.LastApplied,
		LastLogIdx:          st.LastLogIdx,
		Config:              st.Config,
		Membership:          toClusterMembership(st.Membership),
		ReplicationProgress: prog,
	}, nil
}

func (a *ClusterAdminAdapter) AddLearner(ctx context.Context, leaderHTTP, opID string, nodeID uint64, addr string) (cluster.AdminOutcome, error) {
	return toClusterAdminOutcome(a.Client.AddLearner(ctx, leaderHTTP, opID, nodeID, addr))
}

func (a *ClusterAdminAdapter) PromoteLearner(ctx context.Context, leaderHTTP, opID string, nodeID uint64) (cluster.AdminOutcome, error) {
	return toClusterAdminOutcome(a.Client.PromoteLearner(ctx, leaderHTTP, opID, nodeID))
}

func (a *ClusterAdminAdapter) RemoveMember(ctx context.Context, leaderHTTP, opID string, nodeID uint64) (cluster.AdminOutcome, error) {
	return toClusterAdminOutcome(a.Client.RemoveMember(ctx, leaderHTTP, opID, nodeID))
}

func (a *ClusterAdminAdapter) TransferLeadership(ctx context.Context, leaderHTTP, opID string, target uint64) (cluster.AdminOutcome, error) {
	return toClusterAdminOutcome(a.Client.TransferLeadership(ctx, leaderHTTP, opID, target))
}

func (a *ClusterAdminAdapter) DrainMember(ctx context.Context, leaderHTTP, opID string, nodeID, transferTo uint64) (cluster.AdminOutcome, error) {
	return toClusterAdminOutcome(a.Client.DrainMember(ctx, leaderHTTP, opID, nodeID, transferTo))
}
