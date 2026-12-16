package httpapi

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"kvstore/internal/backup"
	"kvstore/internal/hlc"
	"kvstore/internal/mvcc"
	"kvstore/internal/raft"
	"kvstore/internal/shard"
	"kvstore/internal/storage"
)

const clusterOpTimeout = 10 * time.Second

// handleClusterAdmin dispatches authenticated /api/v1/cluster/* requests.
func (s *Server) handleClusterAdmin(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Node == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "raft node is not available")
		return
	}

	rel := strings.TrimPrefix(r.URL.Path, "/api/v1/cluster/")
	switch {
	case rel == "members/learners":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSONError(w, http.StatusMethodNotAllowed, "add learner requires POST")
			return
		}
		s.handleAddLearner(w, r)
		return

	case rel == "leadership/transfer":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSONError(w, http.StatusMethodNotAllowed, "leadership transfer requires POST")
			return
		}
		s.handleClusterTransferLeadership(w, r)
		return

	case rel == "revocations":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSONError(w, http.StatusMethodNotAllowed, "revocations requires POST")
			return
		}
		s.handleRevokeClientToken(w, r)
		return

	case rel == "snapshots":
		switch r.Method {
		case http.MethodGet:
			s.handleListSnapshots(w, r)
		case http.MethodPost:
			s.handleTakeSnapshot(w, r)
		default:
			w.Header().Set("Allow", "GET, POST")
			writeJSONError(w, http.StatusMethodNotAllowed, "snapshots requires GET or POST")
		}
		return

	case rel == "backup/export":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSONError(w, http.StatusMethodNotAllowed, "backup export requires POST")
			return
		}
		s.handleBackupExport(w, r)
		return

	case rel == "wal/export":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSONError(w, http.StatusMethodNotAllowed, "wal export requires POST")
			return
		}
		s.handleWALExport(w, r)
		return

	case rel == "shard/export":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSONError(w, http.StatusMethodNotAllowed, "shard export requires POST")
			return
		}
		s.handleShardExport(w, r)
		return

	case rel == "shard/import":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSONError(w, http.StatusMethodNotAllowed, "shard import requires POST")
			return
		}
		s.handleShardImport(w, r)
		return

	case rel == "shard/replay":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSONError(w, http.StatusMethodNotAllowed, "shard replay requires POST")
			return
		}
		s.handleShardReplay(w, r)
		return

	case rel == "shard/fence":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSONError(w, http.StatusMethodNotAllowed, "shard fence requires POST")
			return
		}
		s.handleShardFence(w, r)
		return

	case rel == "shard/verify":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSONError(w, http.StatusMethodNotAllowed, "shard verify requires POST")
			return
		}
		s.handleShardVerify(w, r)
		return

	case rel == "shard/purge":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSONError(w, http.StatusMethodNotAllowed, "shard purge requires POST")
			return
		}
		s.handleShardPurge(w, r)
		return

	case strings.HasPrefix(rel, "members/learners/") && strings.HasSuffix(rel, "/promote"):
		idStr := strings.TrimSuffix(strings.TrimPrefix(rel, "members/learners/"), "/promote")
		if idStr == "" || strings.Contains(idStr, "/") {
			writeJSONError(w, http.StatusNotFound, "unknown cluster endpoint")
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSONError(w, http.StatusMethodNotAllowed, "promote learner requires POST")
			return
		}
		nodeID, ok := parseNodeIDPath(w, idStr)
		if !ok {
			return
		}
		s.handlePromoteLearner(w, r, nodeID)
		return

	case strings.HasPrefix(rel, "members/") && strings.HasSuffix(rel, "/drain"):
		idStr := strings.TrimSuffix(strings.TrimPrefix(rel, "members/"), "/drain")
		if idStr == "" || strings.Contains(idStr, "/") {
			writeJSONError(w, http.StatusNotFound, "unknown cluster endpoint")
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSONError(w, http.StatusMethodNotAllowed, "drain member requires POST")
			return
		}
		nodeID, ok := parseNodeIDPath(w, idStr)
		if !ok {
			return
		}
		s.handleDrainMember(w, r, nodeID)
		return

	case strings.HasPrefix(rel, "members/"):
		idStr := strings.TrimPrefix(rel, "members/")
		if idStr == "" || strings.Contains(idStr, "/") {
			writeJSONError(w, http.StatusNotFound, "unknown cluster endpoint")
			return
		}
		if r.Method != http.MethodDelete {
			w.Header().Set("Allow", http.MethodDelete)
			writeJSONError(w, http.StatusMethodNotAllowed, "remove member requires DELETE")
			return
		}
		nodeID, ok := parseNodeIDPath(w, idStr)
		if !ok {
			return
		}
		s.handleRemoveMember(w, r, nodeID)
		return

	default:
		writeJSONError(w, http.StatusNotFound, "unknown cluster endpoint")
		return
	}
}

func parseNodeIDPath(w http.ResponseWriter, raw string) (raft.NodeID, bool) {
	id, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || id == 0 {
		writeJSONError(w, http.StatusBadRequest, "invalid nodeId: must be a positive integer")
		return 0, false
	}
	return raft.NodeID(id), true
}

func decodeStrictJSON(r *http.Request, dst any, allowEmpty bool) error {
	if r.Body == nil {
		if allowEmpty {
			return nil
		}
		return errors.New("request body is required")
	}
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) && allowEmpty {
			return nil
		}
		return err
	}
	if dec.More() {
		return errors.New("unexpected trailing JSON content")
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing JSON content")
	}
	return nil
}

func (s *Server) writeRaftAdminError(w http.ResponseWriter, err error) {
	msg := err.Error()
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, raft.ErrProposalTimeout):
		writeJSONError(w, http.StatusGatewayTimeout, msg)
	case errors.Is(err, context.Canceled):
		writeJSONError(w, http.StatusRequestTimeout, msg)
	case errors.Is(err, raft.ErrNotLeader),
		errors.Is(err, raft.ErrJointInProgress),
		errors.Is(err, raft.ErrAlreadyMember),
		errors.Is(err, raft.ErrLearnerNotCaughtUp),
		strings.Contains(msg, "not leader"),
		strings.Contains(msg, "joint"),
		strings.Contains(msg, "already"),
		strings.Contains(msg, "not caught up"),
		strings.Contains(msg, "in progress"),
		strings.Contains(msg, "cannot"),
		strings.Contains(msg, "last voter"):
		writeJSONError(w, http.StatusConflict, msg)
	case errors.Is(err, raft.ErrNotLearner),
		errors.Is(err, raft.ErrNotVoter),
		strings.Contains(msg, "not a learner"),
		strings.Contains(msg, "not found"),
		strings.Contains(msg, "not a voter"),
		strings.Contains(msg, "not a member"):
		writeJSONError(w, http.StatusNotFound, msg)
	default:
		writeJSONError(w, http.StatusBadRequest, msg)
	}
}

func (s *Server) handleAddLearner(w http.ResponseWriter, r *http.Request) {
	var body struct {
		NodeID uint64 `json:"node_id"`
		Addr   string `json:"addr"`
	}
	if err := decodeStrictJSON(r, &body, false); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if body.NodeID == 0 {
		writeJSONError(w, http.StatusBadRequest, "node_id must be positive")
		return
	}
	addr := strings.TrimSpace(body.Addr)
	if addr == "" {
		writeJSONError(w, http.StatusBadRequest, "addr is required")
		return
	}
	if host, port, err := net.SplitHostPort(addr); err != nil || host == "" || port == "" {
		writeJSONError(w, http.StatusBadRequest, "addr must be a valid host:port")
		return
	}

	s.confMu.Lock()
	defer s.confMu.Unlock()

	targetID := raft.NodeID(body.NodeID)
	st := s.cfg.Node.StatusSnapshot()
	if st.Role != raft.Leader {
		writeJSONError(w, http.StatusConflict, "node is not leader")
		return
	}
	if st.Config.Joint {
		writeJSONError(w, http.StatusConflict, "membership transition already in progress")
		return
	}
	if st.Config.IsMember(targetID) {
		writeJSONError(w, http.StatusConflict, "node is already a cluster member")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), clusterOpTimeout)
	defer cancel()
	if err := s.cfg.Node.AddLearner(ctx, targetID, addr); err != nil {
		s.writeRaftAdminError(w, err)
		return
	}

	after, ok := s.waitConfigFinalized(ctx, func(cfg raft.Configuration) bool {
		return !cfg.Joint && cfg.IsLearner(targetID)
	})
	if !ok {
		writeJSONError(w, http.StatusConflict, "learner membership was not observed as committed")
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":         true,
		"node_id":    body.NodeID,
		"addr":       addr,
		"role":       "learner",
		"membership": buildMembershipJSON(after.Config),
	})
}

func (s *Server) handlePromoteLearner(w http.ResponseWriter, r *http.Request, nodeID raft.NodeID) {
	s.confMu.Lock()
	defer s.confMu.Unlock()

	st := s.cfg.Node.StatusSnapshot()
	if st.Role != raft.Leader {
		writeJSONError(w, http.StatusConflict, "node is not leader")
		return
	}
	if st.Config.Joint {
		writeJSONError(w, http.StatusConflict, "membership transition already in progress")
		return
	}
	if st.Config.IsVoter(nodeID) {
		writeJSONError(w, http.StatusConflict, "node is already a voter")
		return
	}
	if !st.Config.IsLearner(nodeID) {
		writeJSONError(w, http.StatusNotFound, "node is not a learner")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), clusterOpTimeout)
	defer cancel()
	if err := s.cfg.Node.PromoteLearner(ctx, nodeID); err != nil {
		s.writeRaftAdminError(w, err)
		return
	}

	after, ok := s.waitConfigFinalized(ctx, func(cfg raft.Configuration) bool {
		return !cfg.Joint && cfg.IsVoter(nodeID)
	})
	if !ok {
		writeJSONError(w, http.StatusConflict, "voter promotion did not finalize in committed configuration")
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":         true,
		"node_id":    uint64(nodeID),
		"role":       "voter",
		"membership": buildMembershipJSON(after.Config),
	})
}

func (s *Server) handleRemoveMember(w http.ResponseWriter, r *http.Request, nodeID raft.NodeID) {
	s.confMu.Lock()
	defer s.confMu.Unlock()

	st := s.cfg.Node.StatusSnapshot()
	if st.Role != raft.Leader {
		writeJSONError(w, http.StatusConflict, "node is not leader")
		return
	}
	if st.Config.Joint {
		writeJSONError(w, http.StatusConflict, "membership transition already in progress")
		return
	}
	if !st.Config.IsMember(nodeID) {
		writeJSONError(w, http.StatusNotFound, "node is not a cluster member")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), clusterOpTimeout)
	defer cancel()

	if st.Config.IsLearner(nodeID) {
		if err := s.cfg.Node.RemoveLearner(ctx, nodeID); err != nil {
			s.writeRaftAdminError(w, err)
			return
		}
	} else {
		if len(st.Config.Voters) <= 1 {
			writeJSONError(w, http.StatusConflict, "cannot remove the last voter from the cluster")
			return
		}
		if nodeID == st.ID {
			writeJSONError(w, http.StatusConflict, "cannot remove current leader directly; transfer leadership or drain first")
			return
		}
		newVoters := make(map[raft.NodeID]string, len(st.Config.Voters)-1)
		for id, addr := range st.Config.Voters {
			if id != nodeID {
				newVoters[id] = addr
			}
		}
		if err := s.cfg.Node.ProposeConfChange(ctx, newVoters); err != nil {
			s.writeRaftAdminError(w, err)
			return
		}
	}

	after, ok := s.waitConfigFinalized(ctx, func(cfg raft.Configuration) bool {
		return !cfg.Joint && !cfg.IsMember(nodeID)
	})
	if !ok {
		writeJSONError(w, http.StatusConflict, "member removal did not finalize in committed configuration")
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":         true,
		"node_id":    uint64(nodeID),
		"removed":    true,
		"membership": buildMembershipJSON(after.Config),
	})
}

func (s *Server) handleClusterTransferLeadership(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Target uint64 `json:"target"`
	}
	if err := decodeStrictJSON(r, &body, false); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if body.Target == 0 {
		writeJSONError(w, http.StatusBadRequest, "target must be positive")
		return
	}

	s.confMu.Lock()
	defer s.confMu.Unlock()

	targetID := raft.NodeID(body.Target)
	st := s.cfg.Node.StatusSnapshot()
	if st.Role != raft.Leader {
		writeJSONError(w, http.StatusConflict, "node is not leader")
		return
	}
	if st.Config.IsLearner(targetID) {
		writeJSONError(w, http.StatusConflict, "cannot transfer leadership to a non-voting learner")
		return
	}
	if !st.Config.IsVoter(targetID) {
		writeJSONError(w, http.StatusBadRequest, "target must be a voting cluster member")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), clusterOpTimeout)
	defer cancel()
	if err := s.cfg.Node.TransferLeadership(ctx, targetID); err != nil {
		s.writeRaftAdminError(w, err)
		return
	}

	after := s.cfg.Node.StatusSnapshot()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":         true,
		"new_leader": body.Target,
		"role":       after.Role.String(),
		"term":       after.Term,
	})
}

func (s *Server) handleDrainMember(w http.ResponseWriter, r *http.Request, nodeID raft.NodeID) {
	var body struct {
		TransferTo uint64 `json:"transfer_to"`
	}
	if err := decodeStrictJSON(r, &body, true); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}

	s.confMu.Lock()
	defer s.confMu.Unlock()

	st := s.cfg.Node.StatusSnapshot()
	if st.Role != raft.Leader {
		writeJSONError(w, http.StatusConflict, "node is not leader")
		return
	}
	if st.Config.Joint {
		writeJSONError(w, http.StatusConflict, "membership transition already in progress")
		return
	}
	if !st.Config.IsMember(nodeID) {
		writeJSONError(w, http.StatusNotFound, "node is not a cluster member")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), clusterOpTimeout)
	defer cancel()

	// Learners hold no leadership; drain removes them and waits for committed removal.
	opID := requestOperationID(r)
	if st.Config.IsLearner(nodeID) {
		if err := s.cfg.Node.RemoveLearner(ctx, nodeID); err != nil {
			s.writeRaftAdminError(w, err)
			return
		}
		after, ok := s.waitConfigFinalized(ctx, func(cfg raft.Configuration) bool {
			return !cfg.Joint && !cfg.IsMember(nodeID)
		})
		if !ok {
			if err := ctx.Err(); err != nil {
				s.writeRaftAdminError(w, err)
				return
			}
			writeJSONError(w, http.StatusConflict, "learner removal did not finalize in committed configuration")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":                      true,
			"operation_id":            opID,
			"node_id":                 uint64(nodeID),
			"leadership_transferred":  false,
			"removed":                 true,
			"requires_reconciliation": false,
			"status":                  "removed",
			"membership":              buildMembershipJSON(after.Config),
		})
		return
	}

	if len(st.Config.Voters) <= 1 {
		writeJSONError(w, http.StatusConflict, "cannot drain the last voter from the cluster")
		return
	}

	// If draining the current leader itself, transfer leadership to an eligible
	// healthy peer voter first using bounded per-candidate timeouts, verify the
	// actual new voter leader, and (when an authenticated peer-management
	// connection is available) remove this node through the verified new leader.
	if nodeID == st.ID {
		candidates, err := s.drainCandidateOrder(ctx, st, nodeID, body.TransferTo)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}

		var transferErr error
		var initiated bool
		for i, cand := range candidates {
			candCtx, candCancel := candidateAttemptContext(ctx, len(candidates)-i)
			err := s.cfg.Node.TransferLeadership(candCtx, cand)
			candCancel()
			if err != nil {
				transferErr = err
				if ctx.Err() != nil {
					break
				}
				continue
			}
			initiated = true
			break
		}
		if !initiated {
			if ctx.Err() != nil {
				s.writeRaftAdminError(w, ctx.Err())
				return
			}
			if transferErr == nil {
				transferErr = errors.New("no eligible healthy voter available for leadership transfer")
			}
			s.writeRaftAdminError(w, fmt.Errorf("no eligible voter completed leadership transfer: %w", transferErr))
			return
		}

		newLeader, after, verified := s.verifyNewLeader(ctx, nodeID, st.Term, st.CommitIndex)
		if !verified {
			if err := ctx.Err(); err != nil {
				s.writeRaftAdminError(w, err)
				return
			}
			writeJSONError(w, http.StatusConflict, "leadership transfer completed step-down but new voter leader could not be verified")
			return
		}

		if peerAddr := strings.TrimSpace(s.cfg.PeerHTTP[uint64(newLeader)]); peerAddr != "" && s.cfg.AdminSecret != "" {
			verifiedMembership, remErr := s.removeDrainedLeaderViaPeer(ctx, newLeader, peerAddr, nodeID)
			if remErr == nil {
				writeJSON(w, http.StatusOK, map[string]any{
					"ok":                      true,
					"operation_id":            opID,
					"node_id":                 uint64(nodeID),
					"leadership_transferred":  true,
					"new_leader":              uint64(newLeader),
					"removed":                 true,
					"requires_reconciliation": false,
					"status":                  "removed",
					"membership":              verifiedMembership,
				})
				return
			}
			after = s.cfg.Node.StatusSnapshot()
			writeJSON(w, http.StatusOK, map[string]any{
				"ok":                      true,
				"operation_id":            opID,
				"node_id":                 uint64(nodeID),
				"leadership_transferred":  true,
				"new_leader":              uint64(newLeader),
				"removed":                 false,
				"requires_reconciliation": true,
				"status":                  "leadership_transferred_pending_removal",
				"peer_removal_error":      remErr.Error(),
				"next_step":               fmt.Sprintf("send DELETE /api/v1/cluster/members/%d to leader node %d to complete removal", uint64(nodeID), uint64(newLeader)),
				"membership":              buildMembershipJSON(after.Config),
			})
			return
		}

		writeJSON(w, http.StatusOK, map[string]any{
			"ok":                      true,
			"operation_id":            opID,
			"node_id":                 uint64(nodeID),
			"leadership_transferred":  true,
			"new_leader":              uint64(newLeader),
			"removed":                 false,
			"requires_reconciliation": true,
			"status":                  "leadership_transferred_pending_removal",
			"next_step":               fmt.Sprintf("send DELETE /api/v1/cluster/members/%d to leader node %d to complete removal", uint64(nodeID), uint64(newLeader)),
			"membership":              buildMembershipJSON(after.Config),
		})
		return
	}

	// Draining a non-leader voter: remove it cleanly via joint consensus.
	newVoters := make(map[raft.NodeID]string, len(st.Config.Voters)-1)
	for id, addr := range st.Config.Voters {
		if id != nodeID {
			newVoters[id] = addr
		}
	}
	if err := s.cfg.Node.ProposeConfChange(ctx, newVoters); err != nil {
		s.writeRaftAdminError(w, err)
		return
	}

	after, ok := s.waitConfigFinalized(ctx, func(cfg raft.Configuration) bool {
		return !cfg.Joint && !cfg.IsMember(nodeID)
	})
	if !ok {
		if err := ctx.Err(); err != nil {
			s.writeRaftAdminError(w, err)
			return
		}
		writeJSONError(w, http.StatusConflict, "member removal did not finalize in committed configuration")
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                      true,
		"operation_id":            opID,
		"node_id":                 uint64(nodeID),
		"leadership_transferred":  false,
		"removed":                 true,
		"requires_reconciliation": false,
		"status":                  "removed",
		"membership":              buildMembershipJSON(after.Config),
	})
}

func requestOperationID(r *http.Request) string {
	if r != nil {
		if v := strings.TrimSpace(r.Header.Get("X-KV-Operation-ID")); v != "" && len(v) <= 64 {
			return v
		}
	}
	if id, err := randomAdminNonce(); err == nil {
		return "dp_" + id[:16]
	}
	return fmt.Sprintf("dp_%d", time.Now().UTC().UnixNano())
}

func candidateAttemptContext(parent context.Context, remainingCandidates int) (context.Context, context.CancelFunc) {
	const defaultCandidateTimeout = 2 * time.Second
	budget := defaultCandidateTimeout
	if deadline, ok := parent.Deadline(); ok {
		rem := time.Until(deadline)
		if rem <= 0 {
			return context.WithCancel(parent)
		}
		if remainingCandidates > 1 {
			// Reserve time for fallback candidates and post-transfer verification/removal.
			slice := rem / time.Duration(remainingCandidates+1)
			if slice < 400*time.Millisecond {
				slice = rem / time.Duration(remainingCandidates)
			}
			if slice > 0 && slice < budget {
				budget = slice
			}
		} else if rem < budget {
			budget = rem
		}
	}
	return context.WithTimeout(parent, budget)
}

func (s *Server) drainCandidateOrder(ctx context.Context, st raft.Status, selfID raft.NodeID, explicit uint64) ([]raft.NodeID, error) {
	if explicit != 0 {
		t := raft.NodeID(explicit)
		if t == selfID || st.Config.IsLearner(t) || !st.Config.IsVoter(t) {
			return nil, errors.New("transfer_to must be another voting cluster member")
		}
		return []raft.NodeID{t}, nil
	}

	type candidate struct {
		id         raft.NodeID
		reachScore int // 2 = peer HTTP reachable & healthy voter, 1 = peer HTTP not configured, 0 = peer HTTP unreachable
		caughtUp   int // 1 = matchIndex >= commitIndex, 0 = lagging
		matchIdx   uint64
	}
	cands := make([]candidate, 0, len(st.Config.Voters))
	for id := range st.Config.Voters {
		if id == selfID {
			continue
		}
		matchIdx := st.ReplicationProgress[id].MatchIndex
		caughtUp := 0
		if matchIdx >= st.CommitIndex {
			caughtUp = 1
		}
		c := candidate{
			id:         id,
			reachScore: 1,
			caughtUp:   caughtUp,
			matchIdx:   matchIdx,
		}
		if addr := strings.TrimSpace(s.cfg.PeerHTTP[uint64(id)]); addr != "" {
			probeCtx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
			peer, err := fetchPeerStatusWithAuth(probeCtx, s.cfg.HTTPClient, addr, s.cfg.TLSConfig != nil, mintPeerStatusToken(s.cfg))
			cancel()
			if err == nil && peer.NodeID == uint64(id) && (peer.Membership == nil || isVoterInMembership(peer.Membership, id)) {
				c.reachScore = 2
			} else {
				c.reachScore = 0
			}
		}
		cands = append(cands, c)
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].reachScore != cands[j].reachScore {
			return cands[i].reachScore > cands[j].reachScore
		}
		if cands[i].caughtUp != cands[j].caughtUp {
			return cands[i].caughtUp > cands[j].caughtUp
		}
		if cands[i].matchIdx != cands[j].matchIdx {
			return cands[i].matchIdx > cands[j].matchIdx
		}
		return cands[i].id < cands[j].id
	})
	out := make([]raft.NodeID, 0, len(cands))
	for _, c := range cands {
		if c.reachScore == 0 && len(out) > 0 {
			// Skip peers already proven unreachable over PeerHTTP when reachable candidates exist.
			continue
		}
		out = append(out, c.id)
	}
	if len(out) == 0 && len(cands) > 0 {
		for _, c := range cands {
			out = append(out, c.id)
		}
	}
	return out, nil
}

func isVoterInMembership(m *membershipJSON, nodeID raft.NodeID) bool {
	if m == nil {
		return false
	}
	target := uint64(nodeID)
	for _, v := range m.Voters {
		if v.NodeID == target {
			return true
		}
	}
	if m.Joint {
		for _, v := range m.OldVoters {
			if v.NodeID == target {
				return true
			}
		}
	}
	return false
}

func (s *Server) verifyNewLeader(ctx context.Context, oldLeaderID raft.NodeID, prevTerm uint64, minCommit uint64) (raft.NodeID, raft.Status, bool) {
	useTLS := s.cfg.TLSConfig != nil
	for {
		st := s.cfg.Node.StatusSnapshot()
		if st.Role != raft.Leader && st.HasLeader && st.Leader != 0 && st.Leader != oldLeaderID && st.Term > prevTerm && st.Config.IsVoter(st.Leader) {
			if addr := strings.TrimSpace(s.cfg.PeerHTTP[uint64(st.Leader)]); addr != "" {
				probeCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
				peer, err := fetchPeerStatusWithAuth(probeCtx, s.cfg.HTTPClient, addr, useTLS, mintPeerStatusToken(s.cfg))
				cancel()
				if err == nil &&
					peer.NodeID == uint64(st.Leader) &&
					peer.Role == "leader" &&
					peer.Term >= st.Term &&
					peer.Term > prevTerm &&
					peer.CommitIndex >= minCommit &&
					isVoterInMembership(peer.Membership, st.Leader) {
					return st.Leader, st, true
				}
			} else {
				return st.Leader, st, true
			}
		}

		// If local node hasn't observed a heartbeat from the new leader yet,
		// check trusted PeerHTTP voter peers directly to identify who won the election.
		if st.Role != raft.Leader && len(s.cfg.PeerHTTP) > 0 {
			for id, addr := range s.cfg.PeerHTTP {
				candID := raft.NodeID(id)
				if candID == oldLeaderID || !st.Config.IsVoter(candID) || strings.TrimSpace(addr) == "" {
					continue
				}
				probeCtx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
				peer, err := fetchPeerStatusWithAuth(probeCtx, s.cfg.HTTPClient, addr, useTLS, mintPeerStatusToken(s.cfg))
				cancel()
				if err == nil &&
					peer.NodeID == id &&
					peer.Role == "leader" &&
					peer.Term > prevTerm &&
					peer.CommitIndex >= minCommit &&
					isVoterInMembership(peer.Membership, candID) {
					return candID, st, true
				}
			}
		}

		select {
		case <-ctx.Done():
			return 0, st, false
		case <-time.After(15 * time.Millisecond):
		}
	}
}

func membershipContainsNode(m *membershipJSON, nodeID raft.NodeID) bool {
	if m == nil {
		return false
	}
	target := uint64(nodeID)
	for _, v := range m.Voters {
		if v.NodeID == target {
			return true
		}
	}
	for _, v := range m.OldVoters {
		if v.NodeID == target {
			return true
		}
	}
	for _, l := range m.Learners {
		if l.NodeID == target {
			return true
		}
	}
	return false
}

func randomAdminNonce() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func (s *Server) removeDrainedLeaderViaPeer(ctx context.Context, leaderID raft.NodeID, peerAddr string, removeID raft.NodeID) (*membershipJSON, error) {
	base := peerURL(peerAddr, s.cfg.TLSConfig != nil)
	path := fmt.Sprintf("/api/v1/cluster/members/%d", uint64(removeID))

	// Briefly retry if the newly elected leader is still finishing its initial
	// no-op/joint settle right after TimeoutNow.
	var lastErr error
	for attempt := 0; attempt < 10; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		nonce, err := randomAdminNonce()
		if err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodDelete, base+path, nil)
		if err != nil {
			return nil, err
		}
		if err := SignAdminRequest(req, s.cfg.AdminSecret, nil, time.Now().UTC(), nonce); err != nil {
			return nil, err
		}
		resp, err := noRedirectHTTPClient(s.cfg.HTTPClient).Do(req)
		if err != nil {
			lastErr = err
		} else {
			bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, maxAdminBodyBytes))
			resp.Body.Close()
			if resp.StatusCode >= 300 && resp.StatusCode < 400 {
				return nil, fmt.Errorf("peer node %d returned unexpected redirect (%d); redirects are disabled for admin requests", uint64(leaderID), resp.StatusCode)
			}
			if resp.StatusCode == http.StatusOK {
				var out struct {
					OK         bool            `json:"ok"`
					Removed    bool            `json:"removed"`
					Membership *membershipJSON `json:"membership"`
				}
				if readErr == nil && json.Unmarshal(bodyBytes, &out) == nil && out.OK && out.Removed && out.Membership != nil && !out.Membership.Joint && !membershipContainsNode(out.Membership, removeID) {
					return out.Membership, nil
				}
				// Verify directly against the new leader's /api/v1/status before reporting removed.
				peer, pErr := fetchPeerStatusWithAuth(ctx, s.cfg.HTTPClient, peerAddr, s.cfg.TLSConfig != nil, mintPeerStatusToken(s.cfg))
				if pErr == nil && peer.NodeID == uint64(leaderID) && peer.Membership != nil && !peer.Membership.Joint && !membershipContainsNode(peer.Membership, removeID) {
					return peer.Membership, nil
				}
				lastErr = errors.New("peer removal response could not verify committed configuration")
			} else {
				var errResp struct {
					Error string `json:"error"`
				}
				if json.Unmarshal(bodyBytes, &errResp) == nil && errResp.Error != "" {
					lastErr = fmt.Errorf("peer node %d returned %d: %s", uint64(leaderID), resp.StatusCode, errResp.Error)
				} else {
					lastErr = fmt.Errorf("peer node %d returned status %d", uint64(leaderID), resp.StatusCode)
				}
				if resp.StatusCode != http.StatusConflict {
					break
				}
			}
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(40 * time.Millisecond):
		}
	}
	return nil, lastErr
}

func (s *Server) waitConfigFinalized(ctx context.Context, pred func(raft.Configuration) bool) (raft.Status, bool) {
	for {
		st := s.cfg.Node.StatusSnapshot()
		if pred(st.Config) {
			return st, true
		}
		select {
		case <-ctx.Done():
			return st, false
		case <-time.After(15 * time.Millisecond):
		}
	}
}

func (s *Server) handleRevokeClientToken(w http.ResponseWriter, r *http.Request) {
	var body struct {
		JTI       string `json:"jti"`
		ExpiresAt string `json:"expires_at"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	jti := strings.TrimSpace(body.JTI)
	if jti == "" {
		writeJSONError(w, http.StatusBadRequest, "jti is required")
		return
	}
	var exp time.Time
	if strings.TrimSpace(body.ExpiresAt) != "" {
		parsed, err := time.Parse(time.RFC3339, strings.TrimSpace(body.ExpiresAt))
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "invalid expires_at RFC3339 timestamp")
			return
		}
		exp = parsed
	}
	if s.cfg.ClientAuth != nil {
		if err := s.cfg.ClientAuth.Revoke(jti, exp); err != nil {
			writeJSONError(w, http.StatusInternalServerError, "failed to record revocation")
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "jti": jti})
}

func (s *Server) handleTakeSnapshot(w http.ResponseWriter, r *http.Request) {
	s.confMu.Lock()
	defer s.confMu.Unlock()

	if err := s.cfg.Node.TakeSnapshot(); err != nil {
		writeJSONError(w, http.StatusInternalServerError, fmt.Sprintf("snapshot capture failed: %v", err))
		return
	}
	st := s.cfg.Node.StatusSnapshot()
	cat := s.cfg.Node.SnapshotCatalog()
	var latest *raft.SnapshotCatalogEntry
	if len(cat) > 0 {
		last := cat[len(cat)-1]
		latest = &last
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":             true,
		"node_id":        uint64(st.ID),
		"snapshot_index": st.SnapshotIdx,
		"term":           st.Term,
		"latest":         latest,
		"catalog":        cat,
	})
}

func (s *Server) handleListSnapshots(w http.ResponseWriter, _ *http.Request) {
	st := s.cfg.Node.StatusSnapshot()
	cat := s.cfg.Node.SnapshotCatalog()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":             true,
		"node_id":        uint64(st.ID),
		"snapshot_index": st.SnapshotIdx,
		"catalog":        cat,
	})
}

func (s *Server) handleBackupExport(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Engine == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "storage engine is not available")
		return
	}
	var req struct {
		ClusterID string `json:"cluster_id"`
		OrgID     string `json:"org_id"`
		ShardID   string `json:"shard_id"`
	}
	if err := decodeStrictJSON(r, &req, true); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid request body: %v", err))
		return
	}
	bundle, err := backup.BuildExportBundleFromNode(req.ClusterID, req.OrgID, req.ShardID, s.cfg.Node, s.cfg.Engine, nil)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, fmt.Sprintf("backup export failed: %v", err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":     true,
		"bundle": bundle,
	})
}

func (s *Server) handleWALExport(w http.ResponseWriter, r *http.Request) {
	var req struct {
		AfterIndex uint64 `json:"after_index"`
	}
	if err := decodeStrictJSON(r, &req, true); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid request body: %v", err))
		return
	}
	entries, snapIdx, commitIdx := s.cfg.Node.CommittedEntriesAfter(req.AfterIndex)
	var pendingIntents, appliedTxns int
	var maxTs hlc.Timestamp
	if s.cfg.Engine != nil {
		pendingIntents, appliedTxns, maxTs = s.cfg.Engine.TransactionMetaSummary()
		for _, e := range entries {
			if ts, ok := storage.ExtractEntryCommitTs(e); ok && maxTs.Less(ts) {
				maxTs = ts
			}
		}
	}
	st := s.cfg.Node.StatusSnapshot()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                    true,
		"node_id":               uint64(st.ID),
		"snapshot_index":        snapIdx,
		"commit_index":          commitIdx,
		"after_index":           req.AfterIndex,
		"entries":               entries,
		"pending_intents_count": pendingIntents,
		"applied_txns_count":    appliedTxns,
		"max_committed_ts":      maxTs,
	})
}

func (s *Server) handleShardExport(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Engine == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "storage engine is not available")
		return
	}
	var req struct {
		Spec shard.PartitionSpec `json:"spec"`
	}
	if err := decodeStrictJSON(r, &req, false); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid request body: %v", err))
		return
	}
	if err := req.Spec.Validate(); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), clusterOpTimeout)
	defer cancel()
	readIdx, err := s.cfg.Node.LinearizableReadIndex(ctx)
	if err != nil {
		s.writeRaftAdminError(w, err)
		return
	}
	if err := s.cfg.Node.WaitApplied(ctx, readIdx); err != nil {
		s.writeRaftAdminError(w, err)
		return
	}
	st := s.cfg.Node.StatusSnapshot()
	keys, intents, applied, maxTs, digest := s.cfg.Engine.Store().ExportPartition(req.Spec)
	liveKeys, _, pendingIntents, _ := s.cfg.Engine.Store().ComputePartitionDigest(req.Spec)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":               true,
		"node_id":          uint64(st.ID),
		"term":             st.Term,
		"commit_index":     readIdx,
		"applied_index":    st.LastApplied,
		"live_key_count":   liveKeys,
		"pending_intents":  pendingIntents,
		"max_committed_ts": maxTs,
		"digest":           digest,
		"keys":             keys,
		"intents":          intents,
		"applied_txns":     applied,
	})
}

func (s *Server) handleShardImport(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Engine == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "storage engine is not available")
		return
	}
	var req struct {
		Keys        []mvcc.PartitionKeyData  `json:"keys"`
		Intents     []mvcc.Intent            `json:"intents"`
		AppliedTxns map[uint64]hlc.Timestamp `json:"applied_txns"`
	}
	if err := decodeStrictJSON(r, &req, false); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid request body: %v", err))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), clusterOpTimeout)
	defer cancel()
	imported, err := s.cfg.Engine.ProposeImportPartition(ctx, req.Keys, req.Intents, req.AppliedTxns)
	if err != nil {
		s.writeRaftAdminError(w, err)
		return
	}
	st := s.cfg.Node.StatusSnapshot()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":            true,
		"node_id":       uint64(st.ID),
		"imported_keys": imported,
		"commit_index":  st.CommitIndex,
		"term":          st.Term,
	})
}

func (s *Server) handleShardReplay(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Engine == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "storage engine is not available")
		return
	}
	var req struct {
		Spec    shard.PartitionSpec `json:"spec"`
		Entries []raft.LogEntry     `json:"entries"`
	}
	if err := decodeStrictJSON(r, &req, false); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid request body: %v", err))
		return
	}
	if err := req.Spec.Validate(); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), clusterOpTimeout)
	defer cancel()
	replayed, err := s.cfg.Engine.ReplayMatchedEntries(ctx, req.Spec, req.Entries)
	if err != nil {
		s.writeRaftAdminError(w, err)
		return
	}
	st := s.cfg.Node.StatusSnapshot()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":               true,
		"replayed_entries": replayed,
		"commit_index":     st.CommitIndex,
		"term":             st.Term,
	})
}

func (s *Server) handleShardFence(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Engine == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "storage engine is not available")
		return
	}
	var req struct {
		MigrationID string              `json:"migration_id"`
		Spec        shard.PartitionSpec `json:"spec"`
	}
	if err := decodeStrictJSON(r, &req, false); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid request body: %v", err))
		return
	}
	if strings.TrimSpace(req.MigrationID) == "" {
		writeJSONError(w, http.StatusBadRequest, "migration_id is required")
		return
	}
	if err := req.Spec.Validate(); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), clusterOpTimeout)
	defer cancel()
	if err := s.cfg.Engine.ProposeSetPartitionFence(ctx, req.MigrationID, req.Spec); err != nil {
		s.writeRaftAdminError(w, err)
		return
	}
	st := s.cfg.Node.StatusSnapshot()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":           true,
		"fenced":       true,
		"migration_id": req.MigrationID,
		"commit_index": st.CommitIndex,
		"term":         st.Term,
	})
}

func (s *Server) handleShardVerify(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Engine == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "storage engine is not available")
		return
	}
	var req struct {
		Spec shard.PartitionSpec `json:"spec"`
	}
	if err := decodeStrictJSON(r, &req, false); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid request body: %v", err))
		return
	}
	if err := req.Spec.Validate(); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), clusterOpTimeout)
	defer cancel()
	readIdx, err := s.cfg.Node.LinearizableReadIndex(ctx)
	if err != nil {
		s.writeRaftAdminError(w, err)
		return
	}
	if err := s.cfg.Node.WaitApplied(ctx, readIdx); err != nil {
		s.writeRaftAdminError(w, err)
		return
	}
	liveKeys, totalVersions, pendingIntents, digest := s.cfg.Engine.Store().ComputePartitionDigest(req.Spec)
	st := s.cfg.Node.StatusSnapshot()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":              true,
		"node_id":         uint64(st.ID),
		"commit_index":    readIdx,
		"applied_index":   st.LastApplied,
		"term":            st.Term,
		"live_key_count":  liveKeys,
		"total_versions":  totalVersions,
		"pending_intents": pendingIntents,
		"digest":          digest,
	})
}

func (s *Server) handleShardPurge(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Engine == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "storage engine is not available")
		return
	}
	var req struct {
		Spec shard.PartitionSpec `json:"spec"`
	}
	if err := decodeStrictJSON(r, &req, false); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid request body: %v", err))
		return
	}
	if err := req.Spec.Validate(); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), clusterOpTimeout)
	defer cancel()
	removed, err := s.cfg.Engine.ProposePurgePartition(ctx, req.Spec)
	if err != nil {
		s.writeRaftAdminError(w, err)
		return
	}
	st := s.cfg.Node.StatusSnapshot()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":           true,
		"purged_keys":  removed,
		"commit_index": st.CommitIndex,
		"term":         st.Term,
	})
}
