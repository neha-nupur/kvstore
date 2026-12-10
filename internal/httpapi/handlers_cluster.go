package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"kvstore/internal/raft"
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
	case errors.Is(err, context.DeadlineExceeded):
		writeJSONError(w, http.StatusGatewayTimeout, msg)
	case strings.Contains(msg, "not leader"),
		strings.Contains(msg, "joint"),
		strings.Contains(msg, "already"),
		strings.Contains(msg, "not caught up"),
		strings.Contains(msg, "in progress"),
		strings.Contains(msg, "cannot"),
		strings.Contains(msg, "last voter"):
		writeJSONError(w, http.StatusConflict, msg)
	case strings.Contains(msg, "not a learner"),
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

	// Learners hold no leadership; drain simply removes them.
	if st.Config.IsLearner(nodeID) {
		if err := s.cfg.Node.RemoveLearner(ctx, nodeID); err != nil {
			s.writeRaftAdminError(w, err)
			return
		}
		after := s.cfg.Node.StatusSnapshot()
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":                    true,
			"node_id":               uint64(nodeID),
			"leadership_transferred": false,
			"removed":               true,
			"membership":            buildMembershipJSON(after.Config),
		})
		return
	}

	if len(st.Config.Voters) <= 1 {
		writeJSONError(w, http.StatusConflict, "cannot drain the last voter from the cluster")
		return
	}

	// If draining the current leader itself, transfer leadership to a healthy
	// peer voter first and verify step-down before returning.
	if nodeID == st.ID {
		var candidates []raft.NodeID
		if body.TransferTo != 0 {
			t := raft.NodeID(body.TransferTo)
			if t == nodeID || !st.Config.IsVoter(t) {
				writeJSONError(w, http.StatusBadRequest, "transfer_to must be another voting cluster member")
				return
			}
			candidates = append(candidates, t)
		} else {
			for id := range st.Config.Voters {
				if id != nodeID {
					candidates = append(candidates, id)
				}
			}
		}

		var transferredTo raft.NodeID
		var lastErr error
		for _, cand := range candidates {
			if err := s.cfg.Node.TransferLeadership(ctx, cand); err != nil {
				lastErr = err
				continue
			}
			transferredTo = cand
			break
		}
		if transferredTo == 0 {
			if lastErr == nil {
				lastErr = errors.New("no eligible voter available for leadership transfer")
			}
			s.writeRaftAdminError(w, lastErr)
			return
		}

		after := s.cfg.Node.StatusSnapshot()
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":                    true,
			"node_id":               uint64(nodeID),
			"leadership_transferred": true,
			"new_leader":            uint64(transferredTo),
			"removed":               false,
			"membership":            buildMembershipJSON(after.Config),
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
		writeJSONError(w, http.StatusConflict, "member removal did not finalize in committed configuration")
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                    true,
		"node_id":               uint64(nodeID),
		"leadership_transferred": false,
		"removed":               true,
		"membership":            buildMembershipJSON(after.Config),
	})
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
