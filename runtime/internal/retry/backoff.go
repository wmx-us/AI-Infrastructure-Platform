// Package retry provides exponential backoff with full jitter for pure-read,
// LLM rate-limit (HTTP 429), and queryable reconciliation polling.
package retry

import (
	"math/rand"
	"time"
)

// Policy configures exponential backoff timing bounds.
type Policy struct {
	BaseDelay   time.Duration
	MaxDelay    time.Duration
	MaxAttempts int
}

// DefaultPolicy returns sensible defaults for runtime retry and reconciliation loops.
func DefaultPolicy() Policy {
	return Policy{
		BaseDelay:   100 * time.Millisecond,
		MaxDelay:    10 * time.Second,
		MaxAttempts: 5,
	}
}

// Delay computes full-jitter backoff for zero-based attempt index.
// If rng is nil, deterministic non-jittered capped exponential delay is returned.
func (p Policy) Delay(attempt int, rng *rand.Rand) time.Duration {
	base := p.BaseDelay
	if base <= 0 {
		base = 100 * time.Millisecond
	}
	maxD := p.MaxDelay
	if maxD < base {
		maxD = base
	}
	if attempt < 0 {
		attempt = 0
	}

	delay := base
	for i := 0; i < attempt; i++ {
		if delay >= maxD/2 {
			delay = maxD
			break
		}
		delay *= 2
	}
	if delay > maxD {
		delay = maxD
	}
	if rng == nil || delay <= 0 {
		return delay
	}
	return time.Duration(rng.Int63n(int64(delay) + 1))
}
