package app

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dimaland1/switchyard/internal/config"
	"github.com/dimaland1/switchyard/internal/mockllm"
)

// A stream in flight when shutdown starts must be allowed to finish, and the
// listener must stop accepting new connections.
func TestGracefulShutdownLetsStreamsFinish(t *testing.T) {
	mock := httptest.NewServer(mockllm.New(mockllm.Options{Tokens: 20, TokenDelay: 20 * time.Millisecond}))
	defer mock.Close()

	cfg, err := config.Parse([]byte(fmt.Sprintf(`
shutdown_timeout: 5s
health_check: {disabled: true}
backends:
  - {name: mock, base_url: %s/v1}
models:
  - name: chat
    targets: [{backend: mock, model: m}]
`, mock.URL)))
	if err != nil {
		t.Fatal(err)
	}
	a, err := New(context.Background(), cfg, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	url := "http://" + ln.Addr().String()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx, ln, nil) }()

	resp, err := http.Post(url+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"chat","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	rd := bufio.NewReader(resp.Body)
	if _, err := rd.ReadString('\n'); err != nil {
		t.Fatal(err)
	}

	cancel() // as if SIGTERM arrived while ~400 ms of stream remain

	rest, err := io.ReadAll(rd)
	if err != nil {
		t.Fatalf("stream cut by shutdown: %v", err)
	}
	if !strings.Contains(string(rest), "data: [DONE]") {
		t.Fatalf("stream did not complete: %q", rest)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}
	if _, err := http.Get(url + "/healthz"); err == nil {
		t.Fatal("listener still accepting after shutdown")
	}
}
