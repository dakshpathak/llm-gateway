// Package cache is a size-bounded LRU with per-entry TTL, safe for concurrent use.
package cache

import (
	"container/list"
	"sync"
	"time"
)

type entry struct {
	key     string
	value   []byte
	header  map[string]string
	expires time.Time
}

type Cache struct {
	mu    sync.Mutex
	max   int
	ttl   time.Duration
	ll    *list.List
	items map[string]*list.Element
	now   func() time.Time
}

func New(maxEntries int, ttl time.Duration) *Cache {
	return &Cache{max: maxEntries, ttl: ttl, ll: list.New(), items: map[string]*list.Element{}, now: time.Now}
}

func (c *Cache) SetClock(now func() time.Time) { c.now = now }

func (c *Cache) Get(key string) ([]byte, map[string]string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[key]
	if !ok {
		return nil, nil, false
	}
	e := el.Value.(*entry)
	if c.now().After(e.expires) {
		c.ll.Remove(el)
		delete(c.items, key)
		return nil, nil, false
	}
	c.ll.MoveToFront(el)
	return e.value, e.header, true
}

func (c *Cache) Put(key string, value []byte, header map[string]string) {
	if c.max <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		c.ll.MoveToFront(el)
		e := el.Value.(*entry)
		e.value, e.header, e.expires = value, header, c.now().Add(c.ttl)
		return
	}
	c.items[key] = c.ll.PushFront(&entry{key: key, value: value, header: header, expires: c.now().Add(c.ttl)})
	for c.ll.Len() > c.max {
		last := c.ll.Back()
		c.ll.Remove(last)
		delete(c.items, last.Value.(*entry).key)
	}
}

func (c *Cache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len()
}
