package breaker

import (
	"testing"
	"time"
)

func TestLifecycle(t *testing.T) {
	now := time.Unix(0, 0)
	b := New(2, 30*time.Second)
	b.SetClock(func() time.Time { return now })

	b.Failure(0)
	if !b.Allow() || b.State() != Closed {
		t.Fatal("one failure should not open")
	}
	b.Failure(0)
	if b.Allow() || b.State() != Open {
		t.Fatal("threshold reached, should be open")
	}
	now = now.Add(31 * time.Second)
	if !b.Allow() {
		t.Fatal("cooldown over: probe should be allowed")
	}
	if b.Allow() {
		t.Fatal("only one probe at a time in half-open")
	}
	b.Failure(0)
	if b.State() != Open {
		t.Fatal("failed probe should reopen")
	}
	now = now.Add(31 * time.Second)
	b.Allow()
	b.Success()
	if b.State() != Closed || !b.Allow() {
		t.Fatal("successful probe should close")
	}
}

func TestRetryAfterExtendsCooldown(t *testing.T) {
	now := time.Unix(0, 0)
	b := New(5, 10*time.Second)
	b.SetClock(func() time.Time { return now })
	b.Failure(60 * time.Second)
	now = now.Add(30 * time.Second)
	if b.Allow() {
		t.Fatal("Retry-After of 60s should keep it open at 30s")
	}
	now = now.Add(31 * time.Second)
	if !b.Allow() {
		t.Fatal("should probe after Retry-After")
	}
}
