// Package limits enforces per-key request rates and daily token quotas.
// State is in memory: correct for one gateway instance (see DESIGN.md).
package limits

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/dimaland1/switchyard/internal/auth"
)

// RateLimiter is a token bucket per key: the bucket holds up to rpm tokens
// and refills at rpm/60 tokens per second; each request takes one.
type RateLimiter struct {
	mu      sync.Mutex
	buckets map[string]*bucket
	now     func() time.Time
}

type bucket struct {
	tokens float64
	last   time.Time
}

// NewRateLimiter returns an empty limiter.
func NewRateLimiter() *RateLimiter {
	return &RateLimiter{buckets: map[string]*bucket{}, now: time.Now}
}

// Allow takes a token for the key. When refused, it returns how long until a
// token is available.
func (l *RateLimiter) Allow(key string, rpm int) (bool, time.Duration) {
	if rpm <= 0 {
		return true, 0
	}
	capacity := float64(rpm)
	perSecond := capacity / 60
	now := l.now()

	l.mu.Lock()
	defer l.mu.Unlock()
	b, ok := l.buckets[key]
	if !ok {
		b = &bucket{tokens: capacity, last: now}
		l.buckets[key] = b
	}
	b.tokens = math.Min(capacity, b.tokens+now.Sub(b.last).Seconds()*perSecond)
	b.last = now
	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	wait := time.Duration((1 - b.tokens) / perSecond * float64(time.Second))
	return false, wait
}

// UsageSource gives the tokens a key already used, to seed the quota counter
// after a restart.
type UsageSource interface {
	TokensUsedSince(ctx context.Context, keyID int64, t time.Time) (int64, error)
}

// Quota tracks tokens per key per UTC day.
type Quota struct {
	src UsageSource // may be nil
	now func() time.Time

	mu sync.Mutex
	m  map[string]*dayCounter
}

type dayCounter struct {
	mu     sync.Mutex
	day    time.Time
	used   int64
	loaded bool
}

// NewQuota returns a quota tracker. src may be nil (configuration keys).
func NewQuota(src UsageSource) *Quota {
	return &Quota{src: src, now: time.Now, m: map[string]*dayCounter{}}
}

func (q *Quota) counter(name string) *dayCounter {
	q.mu.Lock()
	defer q.mu.Unlock()
	c, ok := q.m[name]
	if !ok {
		c = &dayCounter{}
		q.m[name] = c
	}
	return c
}

func (q *Quota) today() time.Time {
	return q.now().UTC().Truncate(24 * time.Hour)
}

// Check reports whether the key still has tokens today. The first check of
// a day loads the count from the database. If that load fails the request is
// allowed and the error returned for logging: a quota is not worth an outage.
func (q *Quota) Check(ctx context.Context, k *auth.Key) (bool, error) {
	if k.DailyTokenQuota <= 0 {
		return true, nil
	}
	c := q.counter(k.Name)
	c.mu.Lock()
	defer c.mu.Unlock()
	today := q.today()
	if !c.day.Equal(today) {
		c.day, c.used, c.loaded = today, 0, false
	}
	var err error
	if !c.loaded && q.src != nil && k.ID != 0 {
		var used int64
		if used, err = q.src.TokensUsedSince(ctx, k.ID, today); err == nil {
			c.used += used
			c.loaded = true
		}
	}
	return c.used < k.DailyTokenQuota, err
}

// Add counts tokens once a response is complete. A single request can take
// a key past its quota; the next one is refused.
func (q *Quota) Add(k *auth.Key, tokens int64) {
	if k.DailyTokenQuota <= 0 || tokens <= 0 {
		return
	}
	c := q.counter(k.Name)
	c.mu.Lock()
	defer c.mu.Unlock()
	today := q.today()
	if !c.day.Equal(today) {
		c.day, c.used, c.loaded = today, 0, false
	}
	c.used += tokens
}
