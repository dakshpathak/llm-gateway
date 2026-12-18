package ratelimit

import (
	"testing"
	"time"
)

func TestBurstThenRefill(t *testing.T) {
	now := time.Unix(0, 0)
	l := New(60, 3) // 1 token per second
	l.SetClock(func() time.Time { return now })
	for i := 0; i < 3; i++ {
		if ok, _ := l.Allow("a"); !ok {
			t.Fatalf("burst request %d refused", i)
		}
	}
	ok, wait := l.Allow("a")
	if ok || wait <= 0 || wait > time.Second {
		t.Fatalf("4th: ok=%v wait=%v", ok, wait)
	}
	if ok, _ := l.Allow("b"); !ok {
		t.Fatal("keys must not share a bucket")
	}
	now = now.Add(time.Second)
	if ok, _ := l.Allow("a"); !ok {
		t.Fatal("one token should have refilled")
	}
}

func TestEvict(t *testing.T) {
	now := time.Unix(0, 0)
	l := New(60, 1)
	l.SetClock(func() time.Time { return now })
	l.Allow("a")
	now = now.Add(time.Hour)
	if n := l.Evict(10 * time.Minute); n != 1 {
		t.Fatalf("evicted %d", n)
	}
}
