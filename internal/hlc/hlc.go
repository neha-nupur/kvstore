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

var ErrClockDriftExceeded = fmt.Errorf("hlc: remote clock drift exceeds maximum tolerated skew")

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
	return c.last, nil
}
