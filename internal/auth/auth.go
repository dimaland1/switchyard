// Package auth checks API keys.
package auth

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/dimaland1/switchyard/internal/config"
	"github.com/dimaland1/switchyard/internal/store"
)

// Key is an authenticated client.
type Key struct {
	ID              int64 // 0 for keys defined in the configuration file
	Name            string
	RPM             int   // requests per minute, 0: unlimited
	DailyTokenQuota int64 // tokens per UTC day, 0: unlimited
}

// ErrInvalidKey means the key is unknown or revoked.
var ErrInvalidKey = errors.New("invalid API key")

// Authenticator resolves a bearer token to a key.
type Authenticator interface {
	Authenticate(ctx context.Context, token string) (*Key, error)
}

// BearerToken extracts the token of an Authorization header.
func BearerToken(header string) string {
	scheme, token, ok := strings.Cut(header, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return ""
	}
	return strings.TrimSpace(token)
}

// Static holds keys defined in the configuration file.
type Static struct {
	keys map[[32]byte]*Key
}

// NewStatic reads each key from the environment variable its entry names.
func NewStatic(entries []config.StaticKey) (*Static, error) {
	s := &Static{keys: map[[32]byte]*Key{}}
	for _, e := range entries {
		v := os.Getenv(e.KeyEnv)
		if v == "" {
			return nil, fmt.Errorf("auth: key %q: environment variable %s is empty", e.Name, e.KeyEnv)
		}
		s.keys[sha256.Sum256([]byte(v))] = &Key{Name: e.Name, RPM: e.RPM, DailyTokenQuota: e.DailyTokenQuota}
	}
	return s, nil
}

// Authenticate implements Authenticator.
func (s *Static) Authenticate(_ context.Context, token string) (*Key, error) {
	if k, ok := s.keys[sha256.Sum256([]byte(token))]; ok {
		return k, nil
	}
	return nil, ErrInvalidKey
}

// KeyLookup is the part of the store the database authenticator needs.
type KeyLookup interface {
	KeyByHash(ctx context.Context, hash []byte) (*store.Key, error)
}

// maxCached bounds the lookup cache. Unknown keys are cached too (so that a
// client retrying with a bad key does not hit the database each time); the
// bound stops random keys from growing the map without limit.
const maxCached = 10_000

// DB authenticates against the api_keys table, with a short-lived cache: a
// revoked key keeps working for at most ttl.
type DB struct {
	lookup KeyLookup
	ttl    time.Duration
	now    func() time.Time

	mu    sync.Mutex
	cache map[[32]byte]cached
}

type cached struct {
	key     *Key // nil: invalid
	expires time.Time
}

// NewDB returns a database authenticator.
func NewDB(lookup KeyLookup, ttl time.Duration) *DB {
	return &DB{lookup: lookup, ttl: ttl, now: time.Now, cache: map[[32]byte]cached{}}
}

// Authenticate implements Authenticator.
func (d *DB) Authenticate(ctx context.Context, token string) (*Key, error) {
	if !strings.HasPrefix(token, store.KeyPrefix) {
		return nil, ErrInvalidKey
	}
	h := sha256.Sum256([]byte(token))
	d.mu.Lock()
	c, ok := d.cache[h]
	d.mu.Unlock()
	if ok && d.now().Before(c.expires) {
		if c.key == nil {
			return nil, ErrInvalidKey
		}
		return c.key, nil
	}

	sk, err := d.lookup.KeyByHash(ctx, h[:])
	var k *Key
	switch {
	case errors.Is(err, store.ErrNotFound):
	case err != nil:
		return nil, err // database trouble: do not cache, do not call it invalid
	case sk.RevokedAt == nil:
		k = &Key{ID: sk.ID, Name: sk.Name, RPM: sk.RPM, DailyTokenQuota: sk.DailyTokenQuota}
	}
	d.mu.Lock()
	if len(d.cache) >= maxCached {
		d.cache = map[[32]byte]cached{}
	}
	d.cache[h] = cached{key: k, expires: d.now().Add(d.ttl)}
	d.mu.Unlock()
	if k == nil {
		return nil, ErrInvalidKey
	}
	return k, nil
}
