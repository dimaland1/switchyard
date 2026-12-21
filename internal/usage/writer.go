// Package usage writes usage records off the request path, in batches.
package usage

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dimaland1/switchyard/internal/store"
)

// Sink persists a batch of records. It must be idempotent per event id,
// because a batch that failed half-way is retried whole.
type Sink interface {
	InsertUsage(ctx context.Context, recs []store.UsageRecord) error
}

// Writer buffers records in a bounded queue and flushes them in batches.
// When the queue is full, Submit drops the record rather than block a user
// request; drops are counted.
type Writer struct {
	sink     Sink
	log      *slog.Logger
	ch       chan store.UsageRecord
	batch    int
	interval time.Duration
	workers  int

	dropped     atomic.Int64
	written     atomic.Int64
	flushErrors atomic.Int64
}

// NewWriter returns a writer with the given number of flush loops, each
// writing its own batches; call Run to start it.
func NewWriter(sink Sink, log *slog.Logger, queueSize, batchSize, workers int, interval time.Duration) *Writer {
	return &Writer{
		sink: sink, log: log, ch: make(chan store.UsageRecord, queueSize),
		batch: batchSize, interval: interval, workers: max(1, workers),
	}
}

// Submit queues a record without blocking. It returns false if it was dropped.
func (w *Writer) Submit(r store.UsageRecord) bool {
	select {
	case w.ch <- r:
		return true
	default:
		w.dropped.Add(1)
		return false
	}
}

// QueueLen, Dropped, Written and FlushErrors expose counters for metrics.
func (w *Writer) QueueLen() int      { return len(w.ch) }
func (w *Writer) Dropped() int64     { return w.dropped.Load() }
func (w *Writer) Written() int64     { return w.written.Load() }
func (w *Writer) FlushErrors() int64 { return w.flushErrors.Load() }

// Run starts the flush loops and returns when they have all stopped: when
// ctx is cancelled, each drains the queue and flushes what is left, giving
// up after drainTimeout.
func (w *Writer) Run(ctx context.Context, drainTimeout time.Duration) {
	var wg sync.WaitGroup
	for i := 0; i < w.workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.loop(ctx, drainTimeout)
		}()
	}
	wg.Wait()
}

func (w *Writer) loop(ctx context.Context, drainTimeout time.Duration) {
	t := time.NewTicker(w.interval)
	defer t.Stop()
	buf := make([]store.UsageRecord, 0, w.batch)
	for {
		select {
		case r := <-w.ch:
			buf = append(buf, r)
			if len(buf) >= w.batch {
				buf = w.flush(ctx, buf)
			}
		case <-t.C:
			if len(buf) > 0 {
				buf = w.flush(ctx, buf)
			}
		case <-ctx.Done():
			dctx, cancel := context.WithTimeout(context.Background(), drainTimeout)
			defer cancel()
			for {
				select {
				case r := <-w.ch:
					buf = append(buf, r)
					if len(buf) >= w.batch {
						buf = w.flush(dctx, buf)
					}
					continue
				default:
				}
				break
			}
			if len(buf) > 0 {
				w.flush(dctx, buf)
			}
			return
		}
	}
}

// flush writes buf, retrying with backoff while the context allows. Records
// keep arriving in the queue meanwhile, and are dropped only if it fills up.
func (w *Writer) flush(ctx context.Context, buf []store.UsageRecord) []store.UsageRecord {
	backoff := 100 * time.Millisecond
	for {
		err := w.sink.InsertUsage(ctx, buf)
		if err == nil {
			w.written.Add(int64(len(buf)))
			return buf[:0]
		}
		w.flushErrors.Add(1)
		w.log.Warn("usage flush failed", "records", len(buf), "error", err)
		select {
		case <-ctx.Done():
			// Shutting down and still failing: these records are lost.
			w.dropped.Add(int64(len(buf)))
			w.log.Error("usage records lost at shutdown", "records", len(buf))
			return buf[:0]
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}
