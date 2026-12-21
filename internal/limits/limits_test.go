package limits

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dimaland1/switchyard/internal/auth"
)

func TestRateLimiter(t *testing.T) {
	l := NewRateLimiter()
	now := time.Unix(1000, 0)
	l.now = func() time.Time { return now }

	// 60 rpm: a burst of 60, then one more per second.
	for i := 0; i < 60; i++ {
		if ok, _ := l.Allow("k", 60); !ok {
			t.Fatalf("request %d refused inside the burst", i)
		}
	}
	ok, wait := l.Allow("k", 60)
	if ok || wait <= 0 || wait > time.Second {
		t.Fatalf("61st request: ok=%v wait=%v", ok, wait)
	}
	now = now.Add(time.Second)
	if ok, _ := l.Allow("k", 60); !ok {
		t.Fatal("a token should have refilled after one second")
	}
	if ok, _ := l.Allow("other", 60); !ok {
		t.Fatal("keys must not share a bucket")
	}
	if ok, _ := l.Allow("free", 0); !ok {
		t.Fatal("rpm 0 means unlimited")
	}
}

type fakeUsage struct {
	used  int64
	err   error
	calls int
}

func (f *fakeUsage) TokensUsedSince(context.Context, int64, time.Time) (int64, error) {
	f.calls++
	return f.used, f.err
}

func TestQuota(t *testing.T) {
	src := &fakeUsage{used: 900}
	q := NewQuota(src)
	now := time.Date(2026, 12, 21, 23, 0, 0, 0, time.UTC)
	q.now = func() time.Time { return now }
	k := &auth.Key{ID: 1, Name: "k", DailyTokenQuota: 1000}

	if ok, _ := q.Check(context.Background(), k); !ok {
		t.Fatal("900 of 1000 used: allowed")
	}
	q.Add(k, 150) // this request overshoots
	if ok, _ := q.Check(context.Background(), k); ok {
		t.Fatal("1050 of 1000 used: refused")
	}
	if src.calls != 1 {
		t.Fatalf("database read %d times, want once per day", src.calls)
	}
	now = now.Add(2 * time.Hour) // next UTC day
	src.used = 0
	if ok, _ := q.Check(context.Background(), k); !ok {
		t.Fatal("new day: allowed again")
	}
	if src.calls != 2 {
		t.Fatal("the count must be reloaded on a new day")
	}
}

func TestQuotaFailsOpen(t *testing.T) {
	q := NewQuota(&fakeUsage{err: errors.New("db down")})
	ok, err := q.Check(context.Background(), &auth.Key{ID: 1, Name: "k", DailyTokenQuota: 10})
	if !ok || err == nil {
		t.Fatalf("ok=%v err=%v: a failed load must allow and report", ok, err)
	}
}
