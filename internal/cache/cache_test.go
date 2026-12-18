package cache

import (
	"testing"
	"time"
)

func TestLRUAndTTL(t *testing.T) {
	now := time.Unix(0, 0)
	c := New(2, time.Minute)
	c.SetClock(func() time.Time { return now })
	c.Put("a", []byte("1"), nil)
	c.Put("b", []byte("2"), nil)
	c.Get("a") // a is now most recent
	c.Put("c", []byte("3"), nil)
	if _, _, ok := c.Get("b"); ok {
		t.Fatal("b should have been evicted as least recently used")
	}
	if v, _, ok := c.Get("a"); !ok || string(v) != "1" {
		t.Fatal("a should survive")
	}
	now = now.Add(2 * time.Minute)
	if _, _, ok := c.Get("a"); ok || c.Len() != 1 {
		t.Fatalf("expired entry returned; len %d", c.Len())
	}
}
