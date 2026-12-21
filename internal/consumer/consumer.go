// Package consumer reads usage and audit events from JetStream and applies
// them to PostgreSQL exactly once in effect: delivery is at least once, and
// every event id is recorded in the same transaction as its effect.
package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/dimaland1/switchyard/internal/events"
)

// Durable is the consumer name in JetStream; restarts resume where it stopped.
const Durable = "usage-aggregator"

// MaxDeliver is the number of attempts before a message goes to the
// dead-letter subject.
const MaxDeliver = 5

// Applier applies one event. It returns applied=false when the event id was
// already processed.
type Applier interface {
	ApplyUsage(ctx context.Context, e events.Usage) (applied bool, err error)
	ApplyAudit(ctx context.Context, e events.Audit) (applied bool, err error)
}

// Publisher sends a message to the dead-letter subject.
type Publisher interface {
	PublishMsg(ctx context.Context, msg *nats.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error)
}

// Stats counts outcomes.
type Stats struct {
	Applied    atomic.Int64
	Duplicates atomic.Int64
	Retried    atomic.Int64
	DeadLetter atomic.Int64
}

// Handler decides what happens to each message.
type Handler struct {
	Apply Applier
	DLQ   Publisher
	Log   *slog.Logger
	Stats *Stats
}

// errPoison marks a message that can never succeed (it does not decode).
var errPoison = errors.New("undecodable event")

// Handle processes one message and acknowledges it in the right way:
//   - applied or duplicate: Ack;
//   - temporary failure: NakWithDelay, with a delay growing per attempt;
//   - poison, or temporary failure on the last attempt: copy to the
//     dead-letter subject, then Term so it is not redelivered.
func (h *Handler) Handle(ctx context.Context, msg jetstream.Msg) {
	applied, err := h.apply(ctx, msg)
	if err == nil {
		if applied {
			h.Stats.Applied.Add(1)
		} else {
			h.Stats.Duplicates.Add(1)
		}
		_ = msg.Ack()
		return
	}
	attempt := uint64(1)
	if md, mdErr := msg.Metadata(); mdErr == nil {
		attempt = md.NumDelivered
	}
	if errors.Is(err, errPoison) || attempt >= MaxDeliver {
		h.deadLetter(ctx, msg, err, attempt)
		return
	}
	h.Stats.Retried.Add(1)
	delay := Backoff(attempt)
	h.Log.Warn("event failed, will retry", "subject", msg.Subject(), "attempt", attempt, "delay", delay.String(), "error", err)
	_ = msg.NakWithDelay(delay)
}

func (h *Handler) apply(ctx context.Context, msg jetstream.Msg) (bool, error) {
	switch msg.Subject() {
	case events.SubjectUsage:
		var e events.Usage
		if err := json.Unmarshal(msg.Data(), &e); err != nil || e.EventID == "" {
			return false, poison(err)
		}
		return h.Apply.ApplyUsage(ctx, e)
	case events.SubjectAudit:
		var e events.Audit
		if err := json.Unmarshal(msg.Data(), &e); err != nil || e.EventID == "" {
			return false, poison(err)
		}
		return h.Apply.ApplyAudit(ctx, e)
	default:
		return false, fmt.Errorf("%w: unexpected subject %s", errPoison, msg.Subject())
	}
}

func poison(err error) error {
	if err == nil {
		return fmt.Errorf("%w: no event_id", errPoison)
	}
	return fmt.Errorf("%w: %w", errPoison, err)
}

func (h *Handler) deadLetter(ctx context.Context, msg jetstream.Msg, cause error, attempt uint64) {
	subject := events.SubjectDLQUsage
	if msg.Subject() == events.SubjectAudit {
		subject = events.SubjectDLQAudit
	}
	dl := nats.NewMsg(subject)
	dl.Data = msg.Data()
	dl.Header.Set("Switchyard-Original-Subject", msg.Subject())
	dl.Header.Set("Switchyard-Error", cause.Error())
	dl.Header.Set("Switchyard-Attempts", fmt.Sprint(attempt))
	if _, err := h.DLQ.PublishMsg(ctx, dl); err != nil {
		// Leave the message to be redelivered rather than lose it.
		h.Log.Error("dead-letter publish failed", "error", err)
		_ = msg.NakWithDelay(Backoff(attempt))
		return
	}
	h.Stats.DeadLetter.Add(1)
	h.Log.Error("event sent to dead-letter subject", "subject", msg.Subject(), "attempt", attempt, "error", cause)
	_ = msg.TermWithReason(cause.Error())
}

// Backoff returns the redelivery delay after the given attempt: 1 s, 2 s,
// 4 s... capped at 30 s.
func Backoff(attempt uint64) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := time.Second << min(attempt-1, 5)
	return min(d, 30*time.Second)
}

// PG applies events to PostgreSQL.
type PG struct {
	Pool *pgxpool.Pool
}

// ApplyUsage records the event id and adds the event to its daily aggregate,
// in one transaction.
func (p *PG) ApplyUsage(ctx context.Context, e events.Usage) (bool, error) {
	applied := false
	err := pgx.BeginFunc(ctx, p.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO processed_events (event_id) VALUES ($1) ON CONFLICT DO NOTHING`, e.EventID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return nil // already applied
		}
		isErr, cached := 0, 0
		if e.Status >= 400 {
			isErr = 1
		}
		if e.Cached {
			cached = 1
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO usage_daily (day, key_id, model, backend, requests, errors, cached,
				prompt_tokens, completion_tokens, duration_ms_sum)
			VALUES (($1::timestamptz AT TIME ZONE 'UTC')::date, $2, $3, $4, 1, $5, $6, $7, $8, $9)
			ON CONFLICT (day, key_id, model, backend) DO UPDATE SET
				requests          = usage_daily.requests + 1,
				errors            = usage_daily.errors + EXCLUDED.errors,
				cached            = usage_daily.cached + EXCLUDED.cached,
				prompt_tokens     = usage_daily.prompt_tokens + EXCLUDED.prompt_tokens,
				completion_tokens = usage_daily.completion_tokens + EXCLUDED.completion_tokens,
				duration_ms_sum   = usage_daily.duration_ms_sum + EXCLUDED.duration_ms_sum`,
			e.Time, e.KeyID, e.Model, e.Backend, isErr, cached, e.PromptTokens, e.CompletionTokens, e.DurationMS)
		applied = err == nil
		return err
	})
	return applied, err
}

// ApplyAudit stores an audit event once.
func (p *PG) ApplyAudit(ctx context.Context, e events.Audit) (bool, error) {
	tag, err := p.Pool.Exec(ctx, `INSERT INTO audit_log (event_id, type, key_name, created_at)
		VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`, e.EventID, e.Type, e.KeyName, e.Time)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// EnsureConsumer creates or updates the durable pull consumer.
func EnsureConsumer(ctx context.Context, js jetstream.JetStream) (jetstream.Consumer, error) {
	if _, err := events.EnsureStream(ctx, js); err != nil {
		return nil, err
	}
	return js.CreateOrUpdateConsumer(ctx, events.StreamName, jetstream.ConsumerConfig{
		Durable:        Durable,
		AckPolicy:      jetstream.AckExplicitPolicy,
		AckWait:        30 * time.Second,
		MaxDeliver:     MaxDeliver,
		FilterSubjects: []string{events.SubjectUsage, events.SubjectAudit},
	})
}

// Run fetches and handles messages until ctx is cancelled. A batch in
// progress is finished before returning.
func Run(ctx context.Context, cons jetstream.Consumer, h *Handler) error {
	for ctx.Err() == nil {
		batch, err := cons.Fetch(100, jetstream.FetchMaxWait(time.Second))
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			h.Log.Warn("fetch failed", "error", err)
			time.Sleep(time.Second)
			continue
		}
		for msg := range batch.Messages() {
			// Each message gets its own deadline, not the shutdown context:
			// a message already fetched is processed to the end.
			mctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			h.Handle(mctx, msg)
			cancel()
		}
		if err := batch.Error(); err != nil && !errors.Is(err, nats.ErrTimeout) && ctx.Err() == nil {
			h.Log.Warn("batch error", "error", err)
		}
	}
	return nil
}
