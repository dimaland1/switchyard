package cache

import (
	"encoding/json"
	"testing"
	"time"
)

func TestLRUAndTTL(t *testing.T) {
	c := New(2, 100, time.Minute)
	now := time.Unix(0, 0)
	c.now = func() time.Time { return now }

	c.Put("a", &Entry{Body: []byte("A")})
	c.Put("b", &Entry{Body: []byte("B")})
	c.Get("a") // a becomes most recent
	c.Put("c", &Entry{Body: []byte("C")})
	if _, ok := c.Get("b"); ok {
		t.Fatal("b should have been evicted as least recently used")
	}
	if _, ok := c.Get("a"); !ok {
		t.Fatal("a should still be cached")
	}
	now = now.Add(2 * time.Minute)
	if _, ok := c.Get("a"); ok {
		t.Fatal("a should have expired")
	}
	c.Put("big", &Entry{Body: make([]byte, 101)})
	if _, ok := c.Get("big"); ok {
		t.Fatal("entries over the size limit must not be stored")
	}
}

func TestKey(t *testing.T) {
	var a, b map[string]json.RawMessage
	_ = json.Unmarshal([]byte(`{"x":1,"y":2}`), &a)
	_ = json.Unmarshal([]byte(`{"y":2,"x":1}`), &b)
	if Key("m", a) != Key("m", b) {
		t.Fatal("field order must not change the key")
	}
	if Key("m", a) == Key("other", a) {
		t.Fatal("the model must be part of the key")
	}
}
