package ai

import (
	"fmt"
	"sort"
	"time"
)

// LeaderAdvisor scores cluster nodes on observed health and recommends
// whether the current leader should hand off leadership to a healthier
// follower. It is advisory only: it never forces a raft election itself,
// it emits a Recommendation that an operator (or, if -ai-auto-transfer is
// enabled, the node's own control loop) can act on via the existing raft
// leadership-transfer path.
//
// Scoring is a simple weighted linear model over normalized features. This
// is deliberately not a black box: every recommendation carries the feature
// breakdown that produced it.
type LeaderAdvisor struct {
	weights AdvisorWeights
}

// AdvisorWeights controls how much each observed feature contributes to a
// node's fitness score (higher score = better leadership candidate).
type AdvisorWeights struct {
	LatencyPenalty float64 // per ms of EWMA latency
	ErrorPenalty   float64 // per unit of error rate (0..1)
	LagPenalty     float64 // per uncommitted log entry
	QueuePenalty   float64 // per in-flight op
}

// DefaultAdvisorWeights are tuned so that latency dominates (it's the most
// direct proxy for "will clients notice"), error rate is a strong secondary
// signal, and replication lag / queue depth are tie-breakers.
func DefaultAdvisorWeights() AdvisorWeights {
	return AdvisorWeights{
		LatencyPenalty: 1.0,
		ErrorPenalty:   200.0,
		LagPenalty:     5.0,
		QueuePenalty:   2.0,
	}
}

func NewLeaderAdvisor(w AdvisorWeights) *LeaderAdvisor {
	return &LeaderAdvisor{weights: w}
}

// NodeScore is one node's computed fitness, best (highest) first.
type NodeScore struct {
	NodeID uint64  `json:"node_id"`
	Score  float64 `json:"score"`
	Reason string  `json:"reason"`
}

func (la *LeaderAdvisor) score(obs NodeObservation) NodeScore {
	if !obs.IsReachable {
		return NodeScore{NodeID: obs.NodeID, Score: -1e9, Reason: "unreachable"}
	}
	penalty := la.weights.LatencyPenalty*obs.LatencyEWMA +
		la.weights.ErrorPenalty*obs.ErrorRate +
		la.weights.LagPenalty*float64(obs.LogLag) +
		la.weights.QueuePenalty*obs.QueueDepth
	return NodeScore{
		NodeID: obs.NodeID,
		Score:  -penalty, // less penalty is better; negate so "higher is better"
		Reason: fmt.Sprintf("latency=%.2fms errRate=%.3f lag=%d queue=%.1f", obs.LatencyEWMA, obs.ErrorRate, obs.LogLag, obs.QueueDepth),
	}
}

// Recommendation is the advisor's current best suggestion.
type Recommendation struct {
	Timestamp       time.Time   `json:"timestamp"`
	CurrentLeader   uint64      `json:"current_leader"`
	SuggestedLeader uint64      `json:"suggested_leader,omitempty"`
	ShouldTransfer  bool        `json:"should_transfer"`
	Margin          float64     `json:"margin"` // score gap that triggered the suggestion
	Scores          []NodeScore `json:"scores"`
}

// minMarginToRecommend avoids leadership ping-pong on noise: the challenger
// must beat the incumbent by a meaningful margin, not just any positive
// delta, before a transfer is suggested.
const minMarginToRecommend = 5.0

// Evaluate scores every observed node and decides whether a leadership
// transfer is worth recommending. observations must include the current
// leader.
func (la *LeaderAdvisor) Evaluate(observations []NodeObservation) Recommendation {
	scores := make([]NodeScore, 0, len(observations))
	var currentLeader uint64
	var currentScore float64
	for _, obs := range observations {
		s := la.score(obs)
		scores = append(scores, s)
		if obs.IsLeader {
			currentLeader = obs.NodeID
			currentScore = s.Score
		}
	}
	sort.Slice(scores, func(i, j int) bool { return scores[i].Score > scores[j].Score })

	rec := Recommendation{
		Timestamp:     time.Now(),
		CurrentLeader: currentLeader,
		Scores:        scores,
	}
	if len(scores) == 0 || currentLeader == 0 {
		return rec
	}
	best := scores[0]
	if best.NodeID != currentLeader && best.Score-currentScore >= minMarginToRecommend {
		rec.ShouldTransfer = true
		rec.SuggestedLeader = best.NodeID
		rec.Margin = best.Score - currentScore
	}
	return rec
}
