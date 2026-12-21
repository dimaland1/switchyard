package auth

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dimaland1/switchyard/internal/config"
	"github.com/dimaland1/switchyard/internal/store"
)

func TestBearerToken(t *testing.T) {
	for in, want := range map[string]string{
		"Bearer abc":  "abc",
		"bearer  abc": "abc",
		"Basic abc":   "",
		"abc":         "",
		"":            "",
	} {
		if got := BearerToken(in); got != want {
			t.Errorf("%q: got %q want %q", in, got, want)
		}
	}
}

func TestStatic(t *testing.T) {
	t.Setenv("SY_KEY", "secret-1")
	s, err := NewStatic([]config.StaticKey{{Name: "dev", KeyEnv: "SY_KEY", RPM: 5}})
	if err != nil {
		t.Fatal(err)
	}
	if k, err := s.Authenticate(context.Background(), "secret-1"); err != nil || k.Name != "dev" || k.RPM != 5 {
		t.Fatalf("got %+v %v", k, err)
	}
	if _, err := s.Authenticate(context.Background(), "nope"); !errors.Is(err, ErrInvalidKey) {
		t.Fatal("unknown key accepted")
	}
	if _, err := NewStatic([]config.StaticKey{{Name: "x", KeyEnv: "SY_UNSET_VAR"}}); err == nil {
		t.Fatal("an empty environment variable must be an error")
	}
}

type fakeLookup struct {
	keys  map[string]*store.Key // by hex of hash
	err   error
	calls int
}

func (f *fakeLookup) KeyByHash(_ context.Context, h []byte) (*store.Key, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	if k, ok := f.keys[string(h)]; ok {
		return k, nil
	}
	return nil, store.ErrNotFound
}

func TestDBCachesAndExpires(t *testing.T) {
	plain := store.NewKey()
	sk := &store.Key{ID: 7, Name: "app", RPM: 10}
	f := &fakeLookup{keys: map[string]*store.Key{string(store.HashKey(plain)): sk}}
	d := NewDB(f, 30*time.Second)
	now := time.Unix(0, 0)
	d.now = func() time.Time { return now }
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		if k, err := d.Authenticate(ctx, plain); err != nil || k.ID != 7 {
			t.Fatalf("got %+v %v", k, err)
		}
	}
	if f.calls != 1 {
		t.Fatalf("lookups = %d, want 1 (cached)", f.calls)
	}

	// Revoked in the database: still accepted from cache, refused after TTL.
	revoked := time.Now()
	sk.RevokedAt = &revoked
	if _, err := d.Authenticate(ctx, plain); err != nil {
		t.Fatal("within the TTL the cached key is still valid")
	}
	now = now.Add(31 * time.Second)
	if _, err := d.Authenticate(ctx, plain); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("revoked key accepted after TTL: %v", err)
	}

	// Malformed keys never reach the database.
	before := f.calls
	if _, err := d.Authenticate(ctx, "not-a-switchyard-key"); !errors.Is(err, ErrInvalidKey) || f.calls != before {
		t.Fatal("malformed key")
	}
	// A database error is not an invalid key, and is not cached.
	f.err = errors.New("connection refused")
	other := store.NewKey()
	if _, err := d.Authenticate(ctx, other); err == nil || errors.Is(err, ErrInvalidKey) {
		t.Fatalf("got %v", err)
	}
	f.err = nil
	if _, err := d.Authenticate(ctx, other); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("got %v", err)
	}
}
