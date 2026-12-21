package usage

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/dimaland1/switchyard/internal/store"
)

type fakeSink struct {
	mu       sync.Mutex
	batches  [][]store.UsageRecord
	failures int // fail this many calls first
}

func (f *fakeSink) InsertUsage(_ context.Context, recs []store.UsageRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failures > 0 {
		f.failures--
		return errors.New("db down")
	}
	f.batches = append(f.batches, append([]store.UsageRecord(nil), recs...))
	return nil
}

func (f *fakeSink) total() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, b := range f.batches {
		n += len(b)
	}
	return n
}

var quiet = slog.New(slog.NewJSONHandler(io.Discard, nil))

func TestBatchesAndDrainOnShutdown(t *testing.T) {
	sink := &fakeSink{}
	w := NewWriter(sink, quiet, 100, 10, 1, time.Hour) // the ticker never fires
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { w.Run(ctx, time.Second); close(done) }()

	for i := 0; i < 25; i++ {
		w.Submit(store.UsageRecord{RequestID: "r"})
	}
	deadline := time.Now().Add(2 * time.Second)
	for sink.total() < 20 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if sink.total() != 20 {
		t.Fatalf("two full batches expected before shutdown, got %d records", sink.total())
	}
	cancel()
	<-done
	if sink.total() != 25 || w.Written() != 25 {
		t.Fatalf("shutdown must flush the rest: %d", sink.total())
	}
}

func TestRetriesFailedFlush(t *testing.T) {
	sink := &fakeSink{failures: 2}
	w := NewWriter(sink, quiet, 100, 1, 1, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go w.Run(ctx, time.Second)
	w.Submit(store.UsageRecord{})
	deadline := time.Now().Add(3 * time.Second)
	for sink.total() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if sink.total() != 1 || w.FlushErrors() != 2 {
		t.Fatalf("written %d, flush errors %d", sink.total(), w.FlushErrors())
	}
}

func TestDropsWhenFull(t *testing.T) {
	w := NewWriter(&fakeSink{}, quiet, 2, 10, 1, time.Hour) // not running
	w.Submit(store.UsageRecord{})
	w.Submit(store.UsageRecord{})
	if w.Submit(store.UsageRecord{}) || w.Dropped() != 1 {
		t.Fatal("a full queue must drop, not block")
	}
}

func TestSeveralWorkersWriteEverything(t *testing.T) {
	sink := &fakeSink{}
	w := NewWriter(sink, quiet, 10_000, 50, 4, 10*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { w.Run(ctx, time.Second); close(done) }()
	for i := 0; i < 5000; i++ {
		w.Submit(store.UsageRecord{})
	}
	cancel()
	<-done
	if sink.total() != 5000 || w.Dropped() != 0 {
		t.Fatalf("written %d, dropped %d", sink.total(), w.Dropped())
	}
}
