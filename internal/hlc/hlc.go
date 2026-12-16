package hlc

import (
	"fmt"
	"sync"
	"time"
)

type Timestamp struct {
	Physical int64
	Logical  uint32
	NodeID   uint64
}

func (t Timestamp) Compare(o Timestamp) int {
	if t.Physical != o.Physical {
		if t.Physical < o.Physical {
			return -1
		}
		return 1
	}
	if t.Logical != o.Logical {
		if t.Logical < o.Logical {
			return -1
		}
		return 1
	}
	if t.NodeID != o.NodeID {
		if t.NodeID < o.NodeID {
			return -1
		}
		return 1
	}
	return 0
}

func (t Timestamp) Less(o Timestamp) bool    { return t.Compare(o) < 0 }
func (t Timestamp) LessEq(o Timestamp) bool  { return t.Compare(o) <= 0 }
func (t Timestamp) Greater(o Timestamp) bool { return t.Compare(o) > 0 }
func (t Timestamp) Equal(o Timestamp) bool   { return t.Compare(o) == 0 }

func (t Timestamp) String() string {
	return fmt.Sprintf("%d.%04d@%d", t.Physical, t.Logical, t.NodeID)
}

var Zero = Timestamp{}

// IsZero reports whether t is the zero/unset HLC timestamp (used for
// backward compatibility with wire messages that do not carry HLC metadata).
func (t Timestamp) IsZero() bool {
	return t.Physical == 0 && t.Logical == 0 && t.NodeID == 0
}

type PhysicalClock func() int64

func DefaultPhysicalClock() int64 {
	return time.Now().UnixNano()
}

type Clock struct {
	mu       sync.Mutex
	nodeID   uint64
	last     Timestamp
	pclock   PhysicalClock
	maxDrift int64
	skewMu   sync.RWMutex
	skewNs   int64
}

func NewClock(nodeID uint64, maxDriftNanos int64) *Clock {
	return &Clock{
		nodeID:   nodeID,
		pclock:   DefaultPhysicalClock,
		maxDrift: maxDriftNanos,
	}
}

func (c *Clock) SetPhysicalClock(f PhysicalClock) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pclock = f
}

func (c *Clock) InjectSkew(deltaNanos int64) {
	c.skewMu.Lock()
	c.skewNs = deltaNanos
	c.skewMu.Unlock()
}

func (c *Clock) physicalNow() int64 {
	c.skewMu.RLock()
	skew := c.skewNs
	c.skewMu.RUnlock()
	return c.pclock() + skew
}

func (c *Clock) Now() Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()

	pt := c.physicalNow()
	if pt > c.last.Physical {
		c.last = Timestamp{Physical: pt, Logical: 0, NodeID: c.nodeID}
	} else {
		c.last = Timestamp{Physical: c.last.Physical, Logical: c.last.Logical + 1, NodeID: c.nodeID}
	}
	return c.last
}

var (
	ErrClockDriftExceeded = fmt.Errorf("hlc: remote clock drift exceeds maximum tolerated skew")
	ErrInvalidTimestamp   = fmt.Errorf("hlc: malformed remote timestamp")
)

// MaxDrift returns the configured maximum tolerated forward physical skew in nanoseconds.
func (c *Clock) MaxDrift() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.maxDrift
}

// ObserveRemote validates a remote wire timestamp and advances the local HLC to
// maintain the causal ordering invariant (post-event timestamp strictly > remote):
//   - Zero timestamps are treated as omitted for backward compatibility (no error, no advance).
//   - Non-zero timestamps with Physical <= 0 are rejected with ErrInvalidTimestamp.
//   - Remote timestamps more than maxDrift ahead of local physical time are rejected
//     with ErrClockDriftExceeded instead of silently clamping (which would break causality).
func (c *Clock) ObserveRemote(remote Timestamp) (Timestamp, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if remote.IsZero() {
		return c.last, nil
	}
	if remote.Physical <= 0 {
		return Timestamp{}, ErrInvalidTimestamp
	}

	pt := c.physicalNow()
	if c.maxDrift > 0 && remote.Physical-pt > c.maxDrift {
		return Timestamp{}, ErrClockDriftExceeded
	}
	return c.advanceLocked(pt, remote), nil
}

func (c *Clock) Update(remote Timestamp) (Timestamp, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	pt := c.physicalNow()

	if c.maxDrift > 0 {
		drift := remote.Physical - pt
		if drift > c.maxDrift || -drift > c.maxDrift {
			if remote.Physical > pt {
				pt = remote.Physical
			}
		}
	}

	return c.advanceLocked(pt, remote), nil
}

func (c *Clock) advanceLocked(pt int64, remote Timestamp) Timestamp {
	switch {
	case pt > c.last.Physical && pt > remote.Physical:
		c.last = Timestamp{Physical: pt, Logical: 0, NodeID: c.nodeID}
	case c.last.Physical == remote.Physical && c.last.Physical >= pt:
		l := c.last.Logical
		if remote.Logical > l {
			l = remote.Logical
		}
		c.last = Timestamp{Physical: c.last.Physical, Logical: l + 1, NodeID: c.nodeID}
	case remote.Physical > c.last.Physical && remote.Physical >= pt:
		c.last = Timestamp{Physical: remote.Physical, Logical: remote.Logical + 1, NodeID: c.nodeID}
	case c.last.Physical >= pt && c.last.Physical > remote.Physical:
		c.last = Timestamp{Physical: c.last.Physical, Logical: c.last.Logical + 1, NodeID: c.nodeID}
	default:
		c.last = Timestamp{Physical: pt, Logical: 0, NodeID: c.nodeID}
	}
	return c.last
}
