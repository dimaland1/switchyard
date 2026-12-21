//go:build integration

package app

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/dimaland1/switchyard/internal/consumer"
	"github.com/dimaland1/switchyard/internal/events"
	"github.com/dimaland1/switchyard/internal/mockllm"
	"github.com/dimaland1/switchyard/internal/store"
)

// natsJS connects to the test NATS server and deletes the stream, so each
// test starts with no messages and no consumer state.
func natsJS(t *testing.T) (string, jetstream.JetStream) {
	t.Helper()
	url := os.Getenv("SWITCHYARD_TEST_NATS_URL")
	if url == "" {
		t.Skip("SWITCHYARD_TEST_NATS_URL not set")
	}
	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	_ = js.DeleteStream(context.Background(), events.StreamName)
	return url, js
}

// startConsumer runs the usage consumer in-process against dbURL.
func startConsumer(t *testing.T, js jetstream.JetStream, dbURL string) *consumer.Stats {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	st, err := store.Open(ctx, dbURL)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	cons, err := consumer.EnsureConsumer(ctx, js)
	if err != nil {
		t.Fatal(err)
	}
	stats := &consumer.Stats{}
	h := &consumer.Handler{Apply: &consumer.PG{Pool: st.Pool()}, DLQ: js,
		Log: slog.New(slog.NewJSONHandler(io.Discard, nil)), Stats: stats}
	done := make(chan struct{})
	go func() { _ = consumer.Run(ctx, cons, h); close(done) }()
	t.Cleanup(func() { cancel(); <-done; st.Close() })
	return stats
}

// waitFor polls cond for up to 10 s.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

type daily struct{ requests, prompt, completion int64 }

func readDaily(t *testing.T, st *store.Store) daily {
	var d daily
	_ = st.Pool().QueryRow(context.Background(),
		`SELECT COALESCE(SUM(requests),0), COALESCE(SUM(prompt_tokens),0), COALESCE(SUM(completion_tokens),0) FROM usage_daily`).
		Scan(&d.requests, &d.prompt, &d.completion)
	return d
}

func TestUsageEventsReachAggregates(t *testing.T) {
	natsURL, js := natsJS(t)
	dbURL := freshDatabase(t)
	mock := httptest.NewServer(mockllm.New(mockllm.Options{Tokens: 9}))
	defer mock.Close()

	g := startApp(t, dbURL, mock.URL, "events: {nats_url: \""+natsURL+"\", relay_interval: 50ms}")
	g.store.EnableOutbox()
	key, _, err := g.store.CreateKey(context.Background(), "app", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	stats := startConsumer(t, js, dbURL)
	for i := 0; i < 3; i++ {
		if code := chat(t, g.url, key); code != 200 {
			t.Fatalf("request %d: %d", i, code)
		}
	}
	waitFor(t, "3 requests in usage_daily", func() bool { return readDaily(t, g.store).requests == 3 })
	if d := readDaily(t, g.store); d.prompt != 6 || d.completion != 27 {
		t.Fatalf("aggregate tokens %d+%d, want 6+27", d.prompt, d.completion)
	}
	var audits int
	waitFor(t, "key.created in audit_log", func() bool {
		_ = g.store.Pool().QueryRow(context.Background(),
			`SELECT count(*) FROM audit_log WHERE type = 'key.created' AND key_name = 'app'`).Scan(&audits)
		return audits == 1
	})
	if stats.Applied.Load() != 4 {
		t.Fatalf("applied %d events, want 3 usage + 1 audit", stats.Applied.Load())
	}
}

func TestDuplicateDeliveryCountsOnce(t *testing.T) {
	_, js := natsJS(t)
	dbURL := freshDatabase(t)
	ctx := context.Background()
	if _, err := events.EnsureStream(ctx, js); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(ctx, dbURL)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	stats := startConsumer(t, js, dbURL)

	payload := []byte(`{"event_id":"6f1c2b9e-3d4a-4b5c-8d6e-7f8091a2b3c4","time":"2026-12-21T10:00:00Z",
		"model":"chat","backend":"mock","status":200,"prompt_tokens":5,"completion_tokens":7}`)

	// Same message id twice: JetStream itself drops the second copy.
	if _, err := js.Publish(ctx, events.SubjectUsage, payload, jetstream.WithMsgID("dup-1")); err != nil {
		t.Fatal(err)
	}
	ack, err := js.Publish(ctx, events.SubjectUsage, payload, jetstream.WithMsgID("dup-1"))
	if err != nil || !ack.Duplicate {
		t.Fatalf("second publish with the same id: duplicate=%v err=%v", ack != nil && ack.Duplicate, err)
	}
	// Same event under another message id (a publish outside the duplicate
	// window, or a replay): the consumer's processed_events catches it.
	if _, err := js.Publish(ctx, events.SubjectUsage, payload, jetstream.WithMsgID("dup-2")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "both deliveries handled", func() bool { return stats.Applied.Load()+stats.Duplicates.Load() == 2 })
	if d := readDaily(t, st); d.requests != 1 || d.prompt != 5 || d.completion != 7 {
		t.Fatalf("aggregate %+v: the event must count once", d)
	}
	if stats.Duplicates.Load() != 1 {
		t.Fatalf("duplicates %d", stats.Duplicates.Load())
	}

	// A message that cannot be decoded goes to the dead-letter subject.
	if _, err := js.Publish(ctx, events.SubjectUsage, []byte("{oops")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "dead letter", func() bool { return stats.DeadLetter.Load() == 1 })
	stream, err := js.Stream(ctx, events.StreamName)
	if err != nil {
		t.Fatal(err)
	}
	dl, err := stream.GetLastMsgForSubject(ctx, events.SubjectDLQUsage)
	if err != nil || string(dl.Data) != "{oops" {
		t.Fatalf("dead letter not stored: %v", err)
	}
}

func TestEventsWaitInOutboxWhileNATSIsDown(t *testing.T) {
	natsURL, js := natsJS(t)
	dbURL := freshDatabase(t)
	mock := httptest.NewServer(mockllm.New(mockllm.Options{Tokens: 4}))
	defer mock.Close()

	// A NATS URL where nothing listens: the gateway starts anyway.
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	dead := "nats://" + ln.Addr().String()
	ln.Close()
	g := startApp(t, dbURL, mock.URL, "events: {nats_url: \""+dead+"\", relay_interval: 50ms}")
	key, _, err := g.store.CreateKey(context.Background(), "app", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if code := chat(t, g.url, key); code != 200 {
			t.Fatalf("request %d with NATS down: %d", i, code)
		}
	}
	g.stop() // drains usage records into the outbox
	var pending int
	_ = g.store.Pool().QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&pending)
	if pending != 5 {
		var recs, total int
		_ = g.store.Pool().QueryRow(context.Background(), `SELECT count(*) FROM usage_records`).Scan(&recs)
		_ = g.store.Pool().QueryRow(context.Background(), `SELECT count(*) FROM outbox`).Scan(&total)
		t.Logf("usage_records=%d outbox=%d", recs, total)
		t.Fatalf("outbox holds %d unpublished events, want 5", pending)
	}

	// NATS is back: a new gateway publishes the backlog.
	g2 := startApp(t, dbURL, mock.URL, "events: {nats_url: \""+natsURL+"\", relay_interval: 50ms}")
	startConsumer(t, js, dbURL)
	waitFor(t, "backlog aggregated", func() bool { return readDaily(t, g2.store).requests == 5 })
	waitFor(t, "outbox drained", func() bool {
		_ = g2.store.Pool().QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&pending)
		return pending == 0
	})
}
