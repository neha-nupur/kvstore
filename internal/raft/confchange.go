package raft

import "context"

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
	oldVoters := make(map[NodeID]string, len(n.config.Voters))
	for k, v := range n.config.Voters {
		oldVoters[k] = v
	}
	n.mu.Unlock()

	payload := ConfChangePayload{NewVoters: cloneAddrMap(newVoters), OldVoters: oldVoters, Finalize: false}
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

func (n *Node) applyConfChangeLocked(entry LogEntry) {
	var payload ConfChangePayload
	if err := gobDecode(entry.Data, &payload); err != nil {
		return
	}

	var newConfig Configuration
	if payload.Finalize {
		newConfig = Configuration{Joint: false, Voters: cloneAddrMap(payload.NewVoters)}
	} else {
		newConfig = Configuration{Joint: true, Voters: cloneAddrMap(payload.NewVoters), OldVoters: cloneAddrMap(payload.OldVoters)}
	}
	n.config = newConfig
	if err := n.storage.SaveConfiguration(newConfig); err != nil {
		n.recordWALFailureLocked("SaveConfiguration", err)
	}

	last := n.lastIndexLocked()
	for id := range newConfig.AllMembers() {
		if _, ok := n.nextIndex[id]; !ok {
			n.nextIndex[id] = last + 1
		}
		if _, ok := n.matchIndex[id]; !ok {
			n.matchIndex[id] = 0
		}
	}
}

func (n *Node) maybeProposeFinalize(entry LogEntry) {
	var payload ConfChangePayload
	if err := gobDecode(entry.Data, &payload); err != nil {
		return
	}
	if payload.Finalize {
		return
	}

	n.mu.Lock()
	isLeader := n.role == Leader
	stillJoint := n.config.Joint
	n.mu.Unlock()
	if !isLeader || !stillJoint {
		return
	}

	finalPayload := ConfChangePayload{NewVoters: cloneAddrMap(payload.NewVoters), Finalize: true}
	data, err := gobEncode(finalPayload)
	if err != nil {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), n.opts.ProposalTimeout)
		defer cancel()
		_, _ = n.proposeEntry(ctx, EntryConfChange, data)
	}()
}
