package raft

import "fmt"

type NodeID uint64

type EntryType uint8

const (
	EntryNormal EntryType = iota
	EntryNoOp
	EntryConfChange
)

type LogEntry struct {
	Term  uint64
	Index uint64
	Type  EntryType
	Data  []byte
}

type Configuration struct {
	Voters    map[NodeID]string
	OldVoters map[NodeID]string
	Joint     bool
}

func NewConfiguration(voters map[NodeID]string) Configuration {
	v := make(map[NodeID]string, len(voters))
	for k, val := range voters {
		v[k] = val
	}
	return Configuration{Voters: v}
}

func (c Configuration) Clone() Configuration {
	nc := Configuration{Joint: c.Joint}
	nc.Voters = make(map[NodeID]string, len(c.Voters))
	for k, v := range c.Voters {
		nc.Voters[k] = v
	}
	if c.OldVoters != nil {
		nc.OldVoters = make(map[NodeID]string, len(c.OldVoters))
		for k, v := range c.OldVoters {
			nc.OldVoters[k] = v
		}
	}
	return nc
}

func (c Configuration) AllMembers() map[NodeID]string {
	all := make(map[NodeID]string)
	for k, v := range c.Voters {
		all[k] = v
	}
	if c.Joint {
		for k, v := range c.OldVoters {
			all[k] = v
		}
	}
	return all
}

func (c Configuration) IsVoter(id NodeID) bool {
	if _, ok := c.Voters[id]; ok {
		return true
	}
	if c.Joint {
		if _, ok := c.OldVoters[id]; ok {
			return true
		}
	}
	return false
}

func majority(votes map[NodeID]bool, members map[NodeID]string) bool {
	if len(members) == 0 {
		return true
	}
	count := 0
	for id := range members {
		if votes[id] {
			count++
		}
	}
	return count > len(members)/2
}

func (c Configuration) HasQuorum(votes map[NodeID]bool) bool {
	if !c.Joint {
		return majority(votes, c.Voters)
	}
	return majority(votes, c.Voters) && majority(votes, c.OldVoters)
}

func matchIndexQuorum(c Configuration, matchIndex map[NodeID]uint64, threshold uint64) bool {
	votes := make(map[NodeID]bool, len(matchIndex))
	for id, idx := range matchIndex {
		votes[id] = idx >= threshold
	}
	return c.HasQuorum(votes)
}

func (c Configuration) String() string {
	if !c.Joint {
		return fmt.Sprintf("Simple%v", c.Voters)
	}
	return fmt.Sprintf("Joint{old:%v,new:%v}", c.OldVoters, c.Voters)
}

type ConfChangePayload struct {
	NewVoters map[NodeID]string
	OldVoters map[NodeID]string
	Finalize  bool
}
