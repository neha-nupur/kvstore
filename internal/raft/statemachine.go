package raft

type ApplyResult struct {
	Index uint64
	Term  uint64
	Data  []byte
	Err   error
}

type StateMachine interface {
	Apply(entry LogEntry) ([]byte, error)
	Snapshot() ([]byte, error)
	Restore(data []byte) error
}
