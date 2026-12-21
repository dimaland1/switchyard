package events

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"
)

// Relay publishes outbox rows to JetStream. Several gateway instances can run
// a relay on the same database: FOR UPDATE SKIP LOCKED gives each batch to one
// of them.
//
// Delivery is at least once. A crash after publishing and before marking rows
// published means those rows are published again; JetStream drops the second
// copy if it comes within DuplicateWindow (same Nats-Msg-Id), and the
// consumer ignores event ids it has already applied.
type Relay struct {
	pool     *pgxpool.Pool
	js       jetstream.JetStream
	log      *slog.Logger
	batch    int
	interval time.Duration

	published atomic.Int64
	failures  atomic.Int64
	backlog   atomic.Int64
}

// NewRelay returns a relay; call Run to start it.
func NewRelay(pool *pgxpool.Pool, js jetstream.JetStream, log *slog.Logger, batch int, interval time.Duration) *Relay {
	return &Relay{pool: pool, js: js, log: log, batch: batch, interval: interval}
}

// Published, Failures and Backlog expose counters for metrics.
func (r *Relay) Published() int64 { return r.published.Load() }
func (r *Relay) Failures() int64  { return r.failures.Load() }
func (r *Relay) Backlog() int64   { return r.backlog.Load() }

// Run publishes until ctx is cancelled. A full batch is followed immediately
// by the next one; otherwise the relay waits for the interval.
func (r *Relay) Run(ctx context.Context) {
	lastCleanup := time.Time{}
	streamReady := false
	for {
		if !streamReady {
			// NATS may be down when the gateway starts: keep trying, while
			// the outbox holds the events.
			if _, err := EnsureStream(ctx, r.js); err != nil {
				if ctx.Err() != nil {
					return
				}
				r.failures.Add(1)
				r.log.Warn("outbox relay: stream not ready", "error", err)
				r.updateBacklog(ctx)
				select {
				case <-ctx.Done():
					return
				case <-time.After(2 * time.Second):
				}
				continue
			}
			streamReady = true
		}
		n, err := r.publishBatch(ctx)
		if err != nil && ctx.Err() == nil {
			r.failures.Add(1)
			r.log.Warn("outbox relay", "error", err)
		}
		if time.Since(lastCleanup) > 10*time.Minute {
			r.cleanup(ctx)
			lastCleanup = time.Now()
		}
		r.updateBacklog(ctx)
		if n == r.batch && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(r.interval):
		}
	}
}

type outboxRow struct {
	id      int64
	eventID string
	subject string
	payload []byte
}

// publishBatch publishes up to batch rows and marks those that JetStream
// acknowledged. It stops at the first failure: later rows wait, in order.
func (r *Relay) publishBatch(ctx context.Context) (int, error) {
	var published int
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT id, event_id::text, subject, payload::text FROM outbox
			WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, r.batch)
		if err != nil {
			return err
		}
		batch, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (outboxRow, error) {
			var o outboxRow
			err := row.Scan(&o.id, &o.eventID, &o.subject, &o.payload)
			return o, err
		})
		if err != nil {
			return err
		}
		// Publish the whole batch asynchronously, then wait for every ack:
		// one round trip per batch instead of one per event. Only rows
		// JetStream acknowledged are marked; the others are retried later.
		// Aggregation is order-independent, so a gap is harmless.
		futures := make([]jetstream.PubAckFuture, len(batch))
		var pubErr error
		for i, o := range batch {
			futures[i], pubErr = r.js.PublishAsync(o.subject, o.payload, jetstream.WithMsgID(o.eventID))
			if pubErr != nil {
				futures = futures[:i]
				break
			}
		}
		var done []int64
		timeout := time.After(10 * time.Second)
	wait:
		for i, f := range futures {
			select {
			case <-f.Ok():
				done = append(done, batch[i].id)
			case err := <-f.Err():
				pubErr = err
			case <-timeout:
				pubErr = errors.New("timed out waiting for JetStream acks")
				break wait
			case <-ctx.Done():
				pubErr = ctx.Err()
				break wait
			}
		}
		if len(done) > 0 {
			if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, done); err != nil {
				return err
			}
		}
		published = len(done)
		r.published.Add(int64(published))
		return pubErr
	})
	return published, err
}

func (r *Relay) updateBacklog(ctx context.Context) {
	var n int64
	if err := r.pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&n); err == nil {
		r.backlog.Store(n)
	}
}

// cleanup deletes rows published more than a day ago.
func (r *Relay) cleanup(ctx context.Context) {
	if _, err := r.pool.Exec(ctx, `DELETE FROM outbox WHERE published_at < now() - interval '1 day'`); err != nil && ctx.Err() == nil {
		r.log.Warn("outbox cleanup", "error", err)
	}
}
