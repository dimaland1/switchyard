package consumer

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/dimaland1/switchyard/internal/events"
)

// fakeMsg implements the parts of jetstream.Msg the handler uses.
type fakeMsg struct {
	jetstream.Msg
	subject   string
	data      []byte
	delivered uint64

	acked, termed bool
	nakDelay      time.Duration
}

func (m *fakeMsg) Subject() string { return m.subject }
func (m *fakeMsg) Data() []byte    { return m.data }
func (m *fakeMsg) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{NumDelivered: m.delivered}, nil
}
func (m *fakeMsg) Ack() error                         { m.acked = true; return nil }
func (m *fakeMsg) TermWithReason(string) error        { m.termed = true; return nil }
func (m *fakeMsg) NakWithDelay(d time.Duration) error { m.nakDelay = d; return nil }

type fakeApplier struct {
	seen map[string]bool
	err  error
}

func (f *fakeApplier) ApplyUsage(_ context.Context, e events.Usage) (bool, error) {
	if f.err != nil {
		return false, f.err
	}
	if f.seen[e.EventID] {
		return false, nil
	}
	f.seen[e.EventID] = true
	return true, nil
}

func (f *fakeApplier) ApplyAudit(context.Context, events.Audit) (bool, error) { return true, nil }

type fakeDLQ struct{ msgs []*nats.Msg }

func (f *fakeDLQ) PublishMsg(_ context.Context, m *nats.Msg, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	f.msgs = append(f.msgs, m)
	return &jetstream.PubAck{}, nil
}

func newHandler(a *fakeApplier, d *fakeDLQ) *Handler {
	return &Handler{Apply: a, DLQ: d, Log: slog.New(slog.NewJSONHandler(io.Discard, nil)), Stats: &Stats{}}
}

const usageJSON = `{"event_id":"0b9d4a52-6a4e-4d43-8f7e-2f2b1c1d0001","model":"chat","prompt_tokens":3}`

func TestDuplicateIsAcked(t *testing.T) {
	a, d := &fakeApplier{seen: map[string]bool{}}, &fakeDLQ{}
	h := newHandler(a, d)
	for i := 0; i < 2; i++ {
		m := &fakeMsg{subject: events.SubjectUsage, data: []byte(usageJSON), delivered: 1}
		h.Handle(context.Background(), m)
		if !m.acked {
			t.Fatalf("delivery %d not acked", i+1)
		}
	}
	if h.Stats.Applied.Load() != 1 || h.Stats.Duplicates.Load() != 1 {
		t.Fatalf("applied %d duplicates %d", h.Stats.Applied.Load(), h.Stats.Duplicates.Load())
	}
}

func TestTemporaryFailureIsRetriedThenDeadLettered(t *testing.T) {
	a, d := &fakeApplier{err: errors.New("db down")}, &fakeDLQ{}
	h := newHandler(a, d)

	m := &fakeMsg{subject: events.SubjectUsage, data: []byte(usageJSON), delivered: 2}
	h.Handle(context.Background(), m)
	if m.acked || m.termed || m.nakDelay != 2*time.Second {
		t.Fatalf("attempt 2: acked=%v termed=%v delay=%v", m.acked, m.termed, m.nakDelay)
	}

	m = &fakeMsg{subject: events.SubjectUsage, data: []byte(usageJSON), delivered: MaxDeliver}
	h.Handle(context.Background(), m)
	if !m.termed || len(d.msgs) != 1 || d.msgs[0].Subject != events.SubjectDLQUsage {
		t.Fatalf("last attempt must go to the dead-letter subject: termed=%v dlq=%d", m.termed, len(d.msgs))
	}
	if d.msgs[0].Header.Get("Switchyard-Error") == "" || string(d.msgs[0].Data) != usageJSON {
		t.Fatal("dead letter must keep the payload and the error")
	}
}

func TestPoisonGoesStraightToDeadLetter(t *testing.T) {
	a, d := &fakeApplier{seen: map[string]bool{}}, &fakeDLQ{}
	h := newHandler(a, d)
	m := &fakeMsg{subject: events.SubjectUsage, data: []byte(`{not json`), delivered: 1}
	h.Handle(context.Background(), m)
	if !m.termed || len(d.msgs) != 1 || h.Stats.DeadLetter.Load() != 1 {
		t.Fatal("an undecodable event must not be retried")
	}
}

func TestBackoff(t *testing.T) {
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second}
	for i, w := range want {
		if got := Backoff(uint64(i + 1)); got != w {
			t.Errorf("attempt %d: %v want %v", i+1, got, w)
		}
	}
}
