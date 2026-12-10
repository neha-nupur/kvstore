package raft

import "context"

func validateVoterMap(voters map[NodeID]string, learners map[NodeID]string) error {
	if len(voters) == 0 {
		return ErrInvalidConfig
	}
	for id, addr := range voters {
		if id == 0 || addr == "" {
			return ErrInvalidConfig
		}
		if _, dup := learners[id]; dup {
			return ErrAlreadyMember
		}
	}
	return nil
}

// ProposeConfChange transitions voter membership through two-phase joint consensus
// (C_old,new -> C_new), preserving any existing non-voting learners (excluding
// any node newly promoted into voters).
func (n *Node) ProposeConfChange(ctx context.Context, newVoters map[NodeID]string) error {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return ErrNotLeader
	}
	if n.config.Joint {
		n.mu.Unlock()
		return ErrJointInProgress
	}
	newLearners := cloneAddrMap(n.config.Learners)
	for id := range newVoters {
		delete(newLearners, id)
	}
	if err := validateVoterMap(newVoters, newLearners); err != nil {
		n.mu.Unlock()
		return err
	}
	oldVoters := cloneAddrMap(n.config.Voters)
	n.mu.Unlock()

	payload := ConfChangePayload{
		NewVoters:   cloneAddrMap(newVoters),
		OldVoters:   oldVoters,
		NewLearners: newLearners,
		Finalize:    false,
	}
	data, err := gobEncode(payload)
	if err != nil {
		return err
	}
	_, err = n.proposeEntry(ctx, EntryConfChange, data)
	return err
}

// AddLearner adds a non-voting learner node through the Raft log.
// Learners receive log replication and snapshots but cannot vote or become leader.
func (n *Node) AddLearner(ctx context.Context, id NodeID, addr string) error {
	if id == 0 || addr == "" {
		return ErrInvalidConfig
	}
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return ErrNotLeader
	}
	if n.config.Joint {
		n.mu.Unlock()
		return ErrJointInProgress
	}
	if n.config.IsVoter(id) || n.config.IsLearner(id) {
		n.mu.Unlock()
		return ErrAlreadyMember
	}
	newLearners := cloneAddrMap(n.config.Learners)
	newLearners[id] = addr
	voters := cloneAddrMap(n.config.Voters)
	n.mu.Unlock()

	payload := ConfChangePayload{
		NewVoters:   voters,
		NewLearners: newLearners,
		LearnerOnly: true,
	}
	data, err := gobEncode(payload)
	if err != nil {
		return err
	}
	_, err = n.proposeEntry(ctx, EntryConfChange, data)
	return err
}

// PromoteLearner promotes a caught-up learner to a voting member via joint consensus.
// Returns ErrLearnerNotCaughtUp if the learner has not replicated through commitIndex.
func (n *Node) PromoteLearner(ctx context.Context, id NodeID) error {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return ErrNotLeader
	}
	if n.config.Joint {
		n.mu.Unlock()
		return ErrJointInProgress
	}
	if !n.config.IsLearner(id) {
		n.mu.Unlock()
		return ErrNotLearner
	}
	if n.commitIndex < n.firstIndexOfTerm || n.matchIndex[id] < n.commitIndex {
		n.mu.Unlock()
		return ErrLearnerNotCaughtUp
	}
	addr := n.config.Learners[id]
	newVoters := cloneAddrMap(n.config.Voters)
	newVoters[id] = addr
	newLearners := cloneAddrMap(n.config.Learners)
	delete(newLearners, id)
	oldVoters := cloneAddrMap(n.config.Voters)
	n.mu.Unlock()

	payload := ConfChangePayload{
		NewVoters:   newVoters,
		OldVoters:   oldVoters,
		NewLearners: newLearners,
		Finalize:    false,
	}
	data, err := gobEncode(payload)
	if err != nil {
		return err
	}
	_, err = n.proposeEntry(ctx, EntryConfChange, data)
	return err
}

// RemoveLearner removes a non-voting learner without altering voter quorum.
func (n *Node) RemoveLearner(ctx context.Context, id NodeID) error {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return ErrNotLeader
	}
	if n.config.Joint {
		n.mu.Unlock()
		return ErrJointInProgress
	}
	if !n.config.IsLearner(id) {
		n.mu.Unlock()
		return ErrNotLearner
	}
	newLearners := cloneAddrMap(n.config.Learners)
	delete(newLearners, id)
	voters := cloneAddrMap(n.config.Voters)
	n.mu.Unlock()

	payload := ConfChangePayload{
		NewVoters:   voters,
		NewLearners: newLearners,
		LearnerOnly: true,
	}
	data, err := gobEncode(payload)
	if err != nil {
		return err
	}
	_, err = n.proposeEntry(ctx, EntryConfChange, data)
	return err
}

func cloneAddrMap(m map[NodeID]string) map[NodeID]string {
	c := make(map[NodeID]string, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

func applyConfChangeToConfig(cur Configuration, entry LogEntry) Configuration {
	var payload ConfChangePayload
	if err := gobDecode(entry.Data, &payload); err != nil {
		return cur
	}
	learners := cloneAddrMap(payload.NewLearners)
	if payload.NewLearners == nil && !payload.LearnerOnly {
		learners = cloneAddrMap(cur.Learners)
	}
	for id := range payload.NewVoters {
		delete(learners, id)
	}
	if payload.LearnerOnly {
		for id := range cur.Voters {
			delete(learners, id)
		}
		return Configuration{
			Joint:     cur.Joint,
			Voters:    cloneAddrMap(cur.Voters),
			OldVoters: cloneAddrMap(cur.OldVoters),
			Learners:  learners,
		}
	}
	if payload.Finalize {
		return Configuration{
			Joint:    false,
			Voters:   cloneAddrMap(payload.NewVoters),
			Learners: learners,
		}
	}
	for id := range payload.OldVoters {
		delete(learners, id)
	}
	return Configuration{
		Joint:     true,
		Voters:    cloneAddrMap(payload.NewVoters),
		OldVoters: cloneAddrMap(payload.OldVoters),
		Learners:  learners,
	}
}

func (n *Node) applyConfChangeLocked(entry LogEntry) {
	newConfig := applyConfChangeToConfig(n.config, entry)
	n.config = newConfig
	if err := n.storage.SaveConfiguration(newConfig); err != nil {
		n.recordWALFailureLocked("SaveConfiguration", err)
	}

	last := n.lastIndexLocked()
	members := newConfig.AllMembers()
	for id := range members {
		if _, ok := n.nextIndex[id]; !ok {
			n.nextIndex[id] = last + 1
		}
		if _, ok := n.matchIndex[id]; !ok {
			n.matchIndex[id] = 0
		}
	}
	if !newConfig.Joint {
		for id := range n.nextIndex {
			if _, ok := members[id]; !ok {
				delete(n.nextIndex, id)
				delete(n.matchIndex, id)
			}
		}
	}
}

func (n *Node) configAtFromBaseLocked(maxIdx uint64, base Configuration) Configuration {
	cfg := base.Clone()
	for _, e := range n.entries {
		if e.Index > maxIdx {
			break
		}
		if e.Type == EntryConfChange {
			cfg = applyConfChangeToConfig(cfg, e)
		}
	}
	return cfg
}

func (n *Node) configAtLocked(maxIdx uint64) Configuration {
	return n.configAtFromBaseLocked(maxIdx, n.baseConfig)
}

func (n *Node) rebuildConfigFromLogLocked() {
	n.config = n.configAtFromBaseLocked(n.lastIndexLocked(), n.baseConfig)
	if err := n.storage.SaveConfiguration(n.config); err != nil {
		n.recordWALFailureLocked("SaveConfiguration(rollback)", err)
	}
}

func (n *Node) hasPendingFinalizeLocked() bool {
	for i := len(n.entries) - 1; i >= 0; i-- {
		e := n.entries[i]
		if e.Index <= n.lastApplied {
			break
		}
		if e.Type != EntryConfChange {
			continue
		}
		var payload ConfChangePayload
		if err := gobDecode(e.Data, &payload); err == nil && payload.Finalize {
			return true
		}
	}
	return false
}

// maybeProposeFinalize schedules a C_new finalization entry if this node is
// leader in a joint configuration and has not already proposed finalization
// in the current term. Safe across leader crashes and repeated elections.
func (n *Node) maybeProposeFinalize(entry LogEntry) {
	var payload ConfChangePayload
	if err := gobDecode(entry.Data, &payload); err != nil || payload.Finalize || payload.LearnerOnly {
		return
	}
	n.mu.Lock()
	n.maybeProposeFinalizeLocked()
	n.mu.Unlock()
}

func (n *Node) maybeProposeFinalizeLocked() {
	if n.role != Leader || !n.config.Joint {
		return
	}
	if n.finalizeTerm == n.currentTerm || n.hasPendingFinalizeLocked() {
		return
	}
	n.finalizeTerm = n.currentTerm
	finalPayload := ConfChangePayload{
		NewVoters:   cloneAddrMap(n.config.Voters),
		NewLearners: cloneAddrMap(n.config.Learners),
		Finalize:    true,
	}
	data, err := gobEncode(finalPayload)
	if err != nil {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), n.opts.ProposalTimeout)
		defer cancel()
		if _, err := n.proposeEntry(ctx, EntryConfChange, data); err != nil {
			n.mu.Lock()
			// Allow retry if this leader is still in joint state and proposal failed.
			n.finalizeTerm = 0
			n.mu.Unlock()
		}
	}()
}
