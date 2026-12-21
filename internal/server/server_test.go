package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/dimaland1/switchyard/internal/backend"
	"github.com/dimaland1/switchyard/internal/cache"
	"github.com/dimaland1/switchyard/internal/config"
	"github.com/dimaland1/switchyard/internal/metrics"
	"github.com/dimaland1/switchyard/internal/mockllm"
	"github.com/dimaland1/switchyard/internal/router"
)

func startMock(t *testing.T, opts mockllm.Options) (*mockllm.Server, string) {
	t.Helper()
	m := mockllm.New(opts)
	ts := httptest.NewServer(m)
	t.Cleanup(ts.Close)
	return m, ts.URL + "/v1"
}

// startGateway builds a gateway from YAML and returns its base URL. The
// test gateway also serves /metrics.
func startGateway(t *testing.T, yaml string) string {
	t.Helper()
	cfg, err := config.Parse([]byte(yaml))
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]*backend.Backend{}
	var all []*backend.Backend
	for _, b := range cfg.Backends {
		byName[b.Name] = backend.New(b, cfg.HealthCheck.UnhealthyThreshold)
		all = append(all, byName[b.Name])
	}
	m := metrics.New(all)
	opts := Options{Metrics: m}
	if cfg.Cache.Enabled {
		opts.Cache = cache.New(cfg.Cache.MaxEntries, cfg.Cache.MaxEntryBytes, cfg.Cache.TTL)
	}
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	mux := http.NewServeMux()
	mux.Handle("/", New(cfg, router.New(cfg, byName), log, opts).Handler())
	mux.Handle("/metrics", promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{}))
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return ts.URL
}

func oneBackend(url, extra string) string {
	return fmt.Sprintf(`
backends:
  - name: primary
    base_url: %s
%s
models:
  - name: chat
    targets:
      - {backend: primary, model: upstream-model}
`, url, extra)
}

func post(t *testing.T, url, body string, hdr ...string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func decode(t *testing.T, r io.Reader) map[string]any {
	t.Helper()
	var v map[string]any
	if err := json.NewDecoder(r).Decode(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

func errorCode(t *testing.T, resp *http.Response) string {
	t.Helper()
	v := decode(t, resp.Body)
	e, _ := v["error"].(map[string]any)
	code, _ := e["code"].(string)
	return code
}

// events reads an SSE response and returns the data payloads.
func events(t *testing.T, r io.Reader) []string {
	t.Helper()
	var out []string
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		if v, ok := strings.CutPrefix(sc.Text(), "data: "); ok {
			out = append(out, v)
		}
	}
	return out
}

const simple = `{"model":"chat","messages":[{"role":"user","content":"hello there"}]}`

func TestNonStreaming(t *testing.T) {
	m, url := startMock(t, mockllm.Options{Tokens: 5})
	gw := startGateway(t, oneBackend(url, ""))

	resp := post(t, gw, simple, "X-Request-Id", "req-123")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if resp.Header.Get("X-Request-Id") != "req-123" || resp.Header.Get("X-Switchyard-Backend") != "primary" {
		t.Fatalf("headers: %v", resp.Header)
	}
	v := decode(t, resp.Body)
	if v["usage"].(map[string]any)["completion_tokens"] != float64(5) {
		t.Fatalf("body: %v", v)
	}
	up, hdr := m.LastRequest()
	if !bytes.Contains(up, []byte(`"model":"upstream-model"`)) {
		t.Fatalf("model not rewritten upstream: %s", up)
	}
	if hdr.Get("X-Request-Id") != "req-123" {
		t.Fatal("request id not propagated upstream")
	}
}

func TestStreaming(t *testing.T) {
	m, url := startMock(t, mockllm.Options{Tokens: 4})
	gw := startGateway(t, oneBackend(url, ""))

	resp := post(t, gw, `{"model":"chat","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("content type %q", ct)
	}
	evs := events(t, resp.Body)
	// 4 tokens + finish chunk + [DONE]; the usage chunk was requested by the
	// gateway but not by the client, so it must be filtered out.
	if len(evs) != 6 || evs[len(evs)-1] != "[DONE]" {
		t.Fatalf("events: %q", evs)
	}
	for _, e := range evs {
		if strings.Contains(e, `"usage"`) {
			t.Fatalf("usage chunk leaked to client: %s", e)
		}
	}
	up, _ := m.LastRequest()
	if !bytes.Contains(up, []byte(`"include_usage":true`)) {
		t.Fatalf("include_usage not forced upstream: %s", up)
	}
}

func TestStreamingUsageWhenRequested(t *testing.T) {
	_, url := startMock(t, mockllm.Options{Tokens: 3})
	gw := startGateway(t, oneBackend(url, ""))
	resp := post(t, gw, `{"model":"chat","stream":true,"stream_options":{"include_usage":true},
		"messages":[{"role":"user","content":"hi"}]}`)
	evs := events(t, resp.Body)
	if len(evs) < 2 || !strings.Contains(evs[len(evs)-2], `"completion_tokens":3`) {
		t.Fatalf("usage chunk missing: %q", evs)
	}
}

const withTools = `{"model":"chat","stream":%t,"messages":[{"role":"user","content":"weather in Nimes?"}],
	"tools":[{"type":"function","function":{"name":"get_weather","description":"d",
	"parameters":{"type":"object","properties":{"city":{"type":"string"}}}}}],"tool_choice":"auto"}`

func TestToolCallsPassThrough(t *testing.T) {
	m, url := startMock(t, mockllm.Options{})
	gw := startGateway(t, oneBackend(url, ""))

	resp := post(t, gw, fmt.Sprintf(withTools, false))
	v := decode(t, resp.Body)
	msg := v["choices"].([]any)[0].(map[string]any)["message"].(map[string]any)
	call := msg["tool_calls"].([]any)[0].(map[string]any)["function"].(map[string]any)
	if call["name"] != "get_weather" {
		t.Fatalf("tool call: %v", msg)
	}
	up, _ := m.LastRequest()
	var sent map[string]json.RawMessage
	_ = json.Unmarshal(up, &sent)
	if !strings.Contains(string(sent["tools"]), `"properties":{"city":{"type":"string"}}`) || string(sent["tool_choice"]) != `"auto"` {
		t.Fatalf("tools not forwarded intact: %s", up)
	}

	resp = post(t, gw, fmt.Sprintf(withTools, true))
	all := strings.Join(events(t, resp.Body), "\n")
	if !strings.Contains(all, `"name":"get_weather"`) || !strings.Contains(all, `"finish_reason":"tool_calls"`) {
		t.Fatalf("streamed tool call missing: %s", all)
	}
}

func TestUnknownModel(t *testing.T) {
	_, url := startMock(t, mockllm.Options{})
	gw := startGateway(t, oneBackend(url, ""))
	resp := post(t, gw, `{"model":"nope","messages":[]}`)
	if resp.StatusCode != http.StatusNotFound || errorCode(t, resp) != "model_not_found" {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestBadRequest(t *testing.T) {
	_, url := startMock(t, mockllm.Options{})
	gw := startGateway(t, oneBackend(url, "")+"max_body_bytes: 200\n")
	if resp := post(t, gw, `{"model":`); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid JSON: status %d", resp.StatusCode)
	}
	big := `{"model":"chat","messages":[{"role":"user","content":"` + strings.Repeat("a", 300) + `"}]}`
	if resp := post(t, gw, big); resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("large body: status %d", resp.StatusCode)
	}
}

func TestUpstreamClientErrorIsPassedThrough(t *testing.T) {
	_, url := startMock(t, mockllm.Options{Status: http.StatusBadRequest})
	gw := startGateway(t, oneBackend(url, ""))
	resp := post(t, gw, simple)
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "configured to fail") {
		t.Fatalf("status %d body %s", resp.StatusCode, body)
	}
}

func TestUpstreamServerError(t *testing.T) {
	_, url := startMock(t, mockllm.Options{Status: http.StatusInternalServerError})
	gw := startGateway(t, oneBackend(url, ""))
	resp := post(t, gw, simple)
	if resp.StatusCode != http.StatusBadGateway || errorCode(t, resp) != "upstream_error" {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestBackendDown(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	ln.Close() // nothing listens there any more
	gw := startGateway(t, oneBackend("http://"+addr+"/v1", ""))
	resp := post(t, gw, simple)
	if resp.StatusCode != http.StatusBadGateway || errorCode(t, resp) != "upstream_unavailable" {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestFirstByteTimeout(t *testing.T) {
	_, url := startMock(t, mockllm.Options{TTFT: time.Second})
	gw := startGateway(t, oneBackend(url, "    first_byte_timeout: 100ms"))
	start := time.Now()
	resp := post(t, gw, simple)
	if resp.StatusCode != http.StatusGatewayTimeout || errorCode(t, resp) != "upstream_timeout" {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if d := time.Since(start); d > 800*time.Millisecond {
		t.Fatalf("timeout took %v", d)
	}
}

func TestStreamIdleTimeout(t *testing.T) {
	_, url := startMock(t, mockllm.Options{Tokens: 10, StallAfter: 2})
	gw := startGateway(t, oneBackend(url, "    idle_timeout: 150ms"))
	resp := post(t, gw, `{"model":"chat","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	evs := events(t, resp.Body)
	if len(evs) != 3 || !strings.Contains(evs[2], "upstream_idle_timeout") {
		t.Fatalf("events: %q", evs)
	}
}

func TestStreamBrokenMidway(t *testing.T) {
	_, url := startMock(t, mockllm.Options{Tokens: 10, BreakAfter: 3})
	gw := startGateway(t, oneBackend(url, ""))
	resp := post(t, gw, `{"model":"chat","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	evs := events(t, resp.Body)
	if len(evs) != 4 || !strings.Contains(evs[3], "upstream_stream_error") {
		t.Fatalf("events: %q", evs)
	}
}

func TestClientDisconnectCancelsUpstream(t *testing.T) {
	m, url := startMock(t, mockllm.Options{Tokens: 200, TokenDelay: 20 * time.Millisecond})
	gw := startGateway(t, oneBackend(url, ""))

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, gw+"/v1/chat/completions",
		strings.NewReader(`{"model":"chat","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = bufio.NewReader(resp.Body).ReadString('\n') // first chunk arrived
	cancel()
	resp.Body.Close()

	deadline := time.Now().Add(2 * time.Second)
	for m.Canceled.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("upstream generation was not cancelled")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestModels(t *testing.T) {
	_, url := startMock(t, mockllm.Options{})
	gw := startGateway(t, oneBackend(url, ""))
	resp, err := http.Get(gw + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	v := decode(t, resp.Body)
	if v["data"].([]any)[0].(map[string]any)["id"] != "chat" {
		t.Fatalf("models: %v", v)
	}
}
