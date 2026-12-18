// Package breaker is a per-upstream circuit breaker.
//
// Closed: requests flow; consecutive failures are counted.
// Open: after Threshold consecutive failures, requests are refused until the cooldown ends.
// Half-open: after the cooldown one probe request is let through; success closes the breaker,
// failure opens it again.
package breaker

import (
	"sync"
	"time"
)

type State int

const (
	Closed State = iota
	Open
	HalfOpen
)

func (s State) String() string {
	return [...]string{"closed", "open", "half_open"}[s]
}

type Breaker struct {
	mu        sync.Mutex
	threshold int
	cooldown  time.Duration
	now       func() time.Time

	state     State
	failures  int
	openUntil time.Time
	probing   bool
}

func New(threshold int, cooldown time.Duration) *Breaker {
	if threshold < 1 {
		threshold = 1
	}
	return &Breaker{threshold: threshold, cooldown: cooldown, now: time.Now}
}

// SetClock replaces the time source (tests).
func (b *Breaker) SetClock(now func() time.Time) { b.now = now }

// Allow reports whether a request may be sent now. In half-open state only one caller gets true
// until that probe reports back.
func (b *Breaker) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case Closed:
		return true
	case Open:
		if b.now().Before(b.openUntil) {
			return false
		}
		b.state = HalfOpen
		b.probing = true
		return true
	default: // HalfOpen
		if b.probing {
			return false
		}
		b.probing = true
		return true
	}
}

func (b *Breaker) Success() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.state, b.failures, b.probing = Closed, 0, false
}

// Failure records a failed request. retryAfter, if positive, overrides the cooldown (for example from a
// 429 response's Retry-After header) and opens the breaker immediately.
func (b *Breaker) Failure(retryAfter time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures++
	b.probing = false
	if b.state == HalfOpen || b.failures >= b.threshold || retryAfter > 0 {
		wait := b.cooldown
		if retryAfter > wait {
			wait = retryAfter
		}
		b.state, b.openUntil = Open, b.now().Add(wait)
	}
}

func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == Open && !b.now().Before(b.openUntil) {
		return HalfOpen
	}
	return b.state
}
