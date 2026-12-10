package security

import (
	"sync"
	"time"
)

// RateLimiter implements a bounded sliding-window rate limiter keyed by IP/email/keyID.
type RateLimiter struct {
	mu      sync.Mutex
	max     int
	window  time.Duration
	entries map[string][]time.Time
}

// NewRateLimiter allows max requests per window for each key.
func NewRateLimiter(max int, window time.Duration) *RateLimiter {
	return &RateLimiter{
		max:     max,
		window:  window,
		entries: make(map[string][]time.Time),
	}
}

// Allow reports whether key is within its rate limit and records the attempt.
func (rl *RateLimiter) Allow(key string) bool {
	if rl == nil || rl.max <= 0 {
		return true
	}
	now := time.Now()
	cutoff := now.Add(-rl.window)

	rl.mu.Lock()
	defer rl.mu.Unlock()

	hits := rl.entries[key]
	kept := hits[:0]
	for _, t := range hits {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	if len(kept) >= rl.max {
		rl.entries[key] = kept
		return false
	}
	kept = append(kept, now)
	rl.entries[key] = kept
	return true
}
