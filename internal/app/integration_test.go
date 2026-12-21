//go:build integration

// Integration tests against a real PostgreSQL. Run with:
//
//	docker compose up -d postgres
//	SWITCHYARD_TEST_DATABASE_URL=postgres://switchyard:switchyard@localhost:5432/switchyard?sslmode=disable \
//	  go test -tags=integration ./internal/app/
//
// Each test creates its own database and drops it afterwards.
package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dimaland1/switchyard/internal/config"
	"github.com/dimaland1/switchyard/internal/mockllm"
	"github.com/dimaland1/switchyard/internal/store"
)

// freshDatabase creates an empty database and returns its URL.
func freshDatabase(t *testing.T) string {
	t.Helper()
	base := os.Getenv("SWITCHYARD_TEST_DATABASE_URL")
	if base == "" {
		t.Skip("SWITCHYARD_TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	var b [6]byte
	_, _ = rand.Read(b[:])
	name := "sy_test_" + hex.EncodeToString(b[:])
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP DATABASE "+name+" WITH (FORCE)")
		_ = admin.Close(context.Background())
	})
	u, _ := url.Parse(base)
	u.Path = "/" + name
	return u.String()
}

type gateway struct {
	url   string
	store *store.Store
	stop  func()
}

// startApp runs a full gateway (database, auth, usage writer) on a random port.
func startApp(t *testing.T, dbURL, mockURL, extra string) *gateway {
	t.Helper()
	cfg, err := config.Parse([]byte(fmt.Sprintf(`
health_check: {disabled: true}
database: {url: "%s", migrate_on_start: true}
usage: {flush_interval: 50ms}
%s
backends:
  - {name: mock, base_url: %s/v1}
models:
  - name: chat
    targets: [{backend: mock, model: m}]
`, dbURL, extra, mockURL)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	a, err := New(ctx, cfg, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(ctx, dbURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close) // runs after g.stop (cleanups run last-in first-out)
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx, ln, nil) }()
	g := &gateway{url: "http://" + ln.Addr().String(), store: st}
	var once sync.Once
	g.stop = func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				t.Error(err)
			}
		})
	}
	t.Cleanup(g.stop)
	return g
}

func chat(t *testing.T, gw, key string) int {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, gw+"/v1/chat/completions",
		strings.NewReader(`{"model":"chat","messages":[{"role":"user","content":"hello there"}]}`))
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode
}

func TestMigrationsAreIdempotentAndSerialized(t *testing.T) {
	dbURL := freshDatabase(t)
	ctx := context.Background()
	var wg sync.WaitGroup
	results := make([][]string, 3)
	errs := make([]error, 3)
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			st, err := store.Open(ctx, dbURL)
			if err != nil {
				errs[i] = err
				return
			}
			defer st.Close()
			results[i], errs[i] = st.Migrate(ctx)
		}(i)
	}
	wg.Wait()
	// The advisory lock serializes the runs: the first applies everything,
	// the others find nothing to do.
	runsThatApplied := 0
	for i := range results {
		if errs[i] != nil {
			t.Fatal(errs[i])
		}
		if len(results[i]) > 0 {
			runsThatApplied++
		}
	}
	if runsThatApplied != 1 {
		t.Fatalf("%d runs applied migrations, want exactly 1: %v", runsThatApplied, results)
	}
}

func TestKeyLifecycleAndUsageRecords(t *testing.T) {
	dbURL := freshDatabase(t)
	mock := httptest.NewServer(mockllm.New(mockllm.Options{Tokens: 9}))
	defer mock.Close()
	g := startApp(t, dbURL, mock.URL, "auth: {cache_ttl: 200ms}")
	ctx := context.Background()

	key, k, err := g.store.CreateKey(ctx, "app", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if code := chat(t, g.url, key); code != 200 {
		t.Fatalf("valid key: %d", code)
	}
	if code := chat(t, g.url, store.NewKey()); code != 401 {
		t.Fatalf("unknown key: %d", code)
	}

	// The usage record reaches the database within a flush interval.
	var prompt, completion, keyID int64
	var backend string
	deadline := time.Now().Add(3 * time.Second)
	for {
		err = g.store.Pool().QueryRow(ctx, `SELECT key_id, backend, prompt_tokens, completion_tokens
			FROM usage_records`).Scan(&keyID, &backend, &prompt, &completion)
		if err == nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	if keyID != k.ID || backend != "mock" || prompt != 2 || completion != 9 {
		t.Fatalf("record: key %d backend %s tokens %d+%d", keyID, backend, prompt, completion)
	}

	// Revocation takes effect once the cached lookup expires.
	if err := g.store.RevokeKey(ctx, "app"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	if code := chat(t, g.url, key); code != 401 {
		t.Fatalf("revoked key: %d", code)
	}
}

func TestQuotaSurvivesRestart(t *testing.T) {
	dbURL := freshDatabase(t)
	mock := httptest.NewServer(mockllm.New(mockllm.Options{Tokens: 10}))
	defer mock.Close()
	ctx := context.Background()

	// First gateway: a key with 20 tokens a day uses 12.
	g := startApp(t, dbURL, mock.URL, "")
	key, _, err := g.store.CreateKey(ctx, "app", 0, 20)
	if err != nil {
		t.Fatal(err)
	}
	if code := chat(t, g.url, key); code != 200 {
		t.Fatalf("first request: %d", code)
	}
	g.stop() // drains the usage writer

	// Second gateway: its counter starts from the database, so one more
	// request (to 24) is allowed and the next refused.
	g2 := startApp(t, dbURL, mock.URL, "")
	if code := chat(t, g2.url, key); code != 200 {
		t.Fatalf("after restart, 12/20 used: %d", code)
	}
	if code := chat(t, g2.url, key); code != 429 {
		t.Fatalf("after restart, 24/20 used: %d", code)
	}
}

// The batch insert sends each column as an array; nullable columns (no key,
// no first-token time) must come back as NULL.
func TestUsageBatchWithNulls(t *testing.T) {
	dbURL := freshDatabase(t)
	ctx := context.Background()
	st, err := store.Open(ctx, dbURL)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var recs []store.UsageRecord
	for i := 0; i < 3; i++ {
		r := store.UsageRecord{RequestID: fmt.Sprint("r", i), Model: "m", Backend: "b", Status: 200,
			PromptTokens: i, CompletionTokens: 2 * i, Duration: time.Duration(i) * time.Millisecond, Time: time.Now().UTC()}
		_, _ = rand.Read(r.EventID[:])
		if i == 1 {
			r.TTFT = 5 * time.Millisecond
		}
		recs = append(recs, r)
	}
	if err := st.InsertUsage(ctx, recs); err != nil {
		t.Fatal(err)
	}
	// Retrying the same batch inserts nothing new.
	if err := st.InsertUsage(ctx, recs); err != nil {
		t.Fatal(err)
	}
	var n, nullKeys, ttfts, tokens int
	err = st.Pool().QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE key_id IS NULL),
		count(ttft_ms), sum(prompt_tokens + completion_tokens) FROM usage_records`).Scan(&n, &nullKeys, &ttfts, &tokens)
	if err != nil {
		t.Fatal(err)
	}
	if n != 3 || nullKeys != 3 || ttfts != 1 || tokens != 9 {
		t.Fatalf("rows %d, null keys %d, ttft values %d, tokens %d", n, nullKeys, ttfts, tokens)
	}
}
