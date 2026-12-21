// Package cache is an in-memory LRU cache with a TTL for complete responses.
package cache

import (
	"container/list"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sync"
	"time"

	"github.com/dimaland1/switchyard/internal/openai"
)

// Entry is a cached upstream response.
type Entry struct {
	Body        []byte
	ContentType string
	Backend     string
	Usage       *openai.Usage
}

type item struct {
	key     string
	entry   *Entry
	expires time.Time
}

// Cache is safe for concurrent use.
type Cache struct {
	mu       sync.Mutex
	ll       *list.List // front: most recently used
	items    map[string]*list.Element
	max      int
	maxBytes int
	ttl      time.Duration
	now      func() time.Time
}

// New returns a cache holding at most maxEntries responses of at most
// maxEntryBytes each, for ttl.
func New(maxEntries, maxEntryBytes int, ttl time.Duration) *Cache {
	return &Cache{
		ll: list.New(), items: map[string]*list.Element{},
		max: maxEntries, maxBytes: maxEntryBytes, ttl: ttl, now: time.Now,
	}
}

// Key derives a cache key from the public model name and the request fields.
// json.Marshal sorts map keys, so the order of top-level fields in the client's
// body does not change the key.
func Key(model string, raw map[string]json.RawMessage) string {
	b, _ := json.Marshal(raw)
	h := sha256.New()
	h.Write([]byte(model))
	h.Write([]byte{0})
	h.Write(b)
	return hex.EncodeToString(h.Sum(nil))
}

// Get returns a live entry.
func (c *Cache) Get(key string) (*Entry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[key]
	if !ok {
		return nil, false
	}
	it := el.Value.(*item)
	if c.now().After(it.expires) {
		c.ll.Remove(el)
		delete(c.items, key)
		return nil, false
	}
	c.ll.MoveToFront(el)
	return it.entry, true
}

// Put stores an entry, evicting the least recently used one when full.
// Entries larger than the size limit are not stored.
func (c *Cache) Put(key string, e *Entry) {
	if len(e.Body) > c.maxBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		it := el.Value.(*item)
		it.entry, it.expires = e, c.now().Add(c.ttl)
		c.ll.MoveToFront(el)
		return
	}
	c.items[key] = c.ll.PushFront(&item{key: key, entry: e, expires: c.now().Add(c.ttl)})
	for c.ll.Len() > c.max {
		last := c.ll.Back()
		c.ll.Remove(last)
		delete(c.items, last.Value.(*item).key)
	}
}

// Len returns the number of stored entries, expired ones included.
func (c *Cache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len()
}
