package server

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dimaland1/switchyard/internal/mockllm"
)

// twoBackends routes model "chat" to primary, then secondary.
func twoBackends(primary, primaryExtra, secondary string) string {
	return fmt.Sprintf(`
backends:
  - name: primary
    base_url: %s
%s
  - name: secondary
    base_url: %s
models:
  - name: chat
    targets:
      - {backend: primary, model: p-model}
      - {backend: secondary, model: s-model}
`, primary, primaryExtra, secondary)
}

func deadURL(t *testing.T) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return "http://" + addr + "/v1"
}

func TestFallback(t *testing.T) {
	cases := map[string]struct {
		primary func(t *testing.T) (string, string)
	}{
		"connection refused": {func(t *testing.T) (string, string) { return deadURL(t), "" }},
		"upstream 500": {func(t *testing.T) (string, string) {
			_, url := startMock(t, mockllm.Options{Status: 500})
			return url, ""
		}},
		"upstream 429": {func(t *testing.T) (string, string) {
			_, url := startMock(t, mockllm.Options{Status: 429})
			return url, ""
		}},
		"first byte timeout": {func(t *testing.T) (string, string) {
			_, url := startMock(t, mockllm.Options{TTFT: time.Second})
			return url, "    first_byte_timeout: 100ms"
		}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			purl, extra := c.primary(t)
			sec, surl := startMock(t, mockllm.Options{Name: "secondary"})
			gw := startGateway(t, twoBackends(purl, extra, surl))
			for _, stream := range []bool{false, true} {
				resp := post(t, gw, fmt.Sprintf(`{"model":"chat","stream":%t,"messages":[{"role":"user","content":"hi"}]}`, stream))
				body, _ := io.ReadAll(resp.Body)
				if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Switchyard-Backend") != "secondary" {
					t.Fatalf("stream=%t: status %d backend %q body %s", stream, resp.StatusCode, resp.Header.Get("X-Switchyard-Backend"), body)
				}
			}
			up, _ := sec.LastRequest()
			if !strings.Contains(string(up), `"model":"s-model"`) {
				t.Fatalf("secondary got the wrong model name: %s", up)
			}
		})
	}
}

func TestNoFallbackOnClientError(t *testing.T) {
	_, purl := startMock(t, mockllm.Options{Status: 400})
	sec, surl := startMock(t, mockllm.Options{})
	gw := startGateway(t, twoBackends(purl, "", surl))
	if resp := post(t, gw, simple); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if sec.Requests.Load() != 0 {
		t.Fatal("a 400 must not be retried on another backend")
	}
}

func TestNoFallbackOnceStreaming(t *testing.T) {
	_, purl := startMock(t, mockllm.Options{Tokens: 10, BreakAfter: 3})
	sec, surl := startMock(t, mockllm.Options{})
	gw := startGateway(t, twoBackends(purl, "", surl))
	resp := post(t, gw, `{"model":"chat","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	evs := events(t, resp.Body)
	if !strings.Contains(evs[len(evs)-1], "upstream_stream_error") {
		t.Fatalf("events: %q", evs)
	}
	if sec.Requests.Load() != 0 {
		t.Fatal("a stream that already started must not switch backends")
	}
}

func TestAllBackendsFail(t *testing.T) {
	_, purl := startMock(t, mockllm.Options{Status: 503})
	_, surl := startMock(t, mockllm.Options{Status: 502})
	gw := startGateway(t, twoBackends(purl, "", surl))
	resp := post(t, gw, simple)
	if resp.StatusCode != http.StatusBadGateway || errorCode(t, resp) != "upstream_error" {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestUnhealthyBackendIsSkipped(t *testing.T) {
	_, surl := startMock(t, mockllm.Options{Name: "secondary"})
	gw := startGateway(t, twoBackends(deadURL(t), "", surl)+"health_check: {unhealthy_threshold: 2}\n")

	// Two failures mark primary down; after that, requests go straight to
	// secondary in one attempt.
	for i := 0; i < 2; i++ {
		post(t, gw, simple)
	}
	if got := metricValue(t, gw, `switchyard_backend_up{backend="primary"}`); got != "0" {
		t.Fatalf("primary up = %s", got)
	}
	before := metricValue(t, gw, `switchyard_fallbacks_total{model="chat"}`)
	post(t, gw, simple)
	if after := metricValue(t, gw, `switchyard_fallbacks_total{model="chat"}`); after != before {
		t.Fatalf("unhealthy primary was still tried first (fallbacks %s -> %s)", before, after)
	}
}

func TestBusyBackendOverflowsToNext(t *testing.T) {
	_, purl := startMock(t, mockllm.Options{Name: "primary", TTFT: 300 * time.Millisecond})
	_, surl := startMock(t, mockllm.Options{Name: "secondary"})
	gw := startGateway(t, twoBackends(purl, "    max_concurrent: 1", surl))

	got := make(chan string, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(delay time.Duration) {
			defer wg.Done()
			time.Sleep(delay)
			resp := post(t, gw, simple)
			got <- resp.Header.Get("X-Switchyard-Backend")
		}(time.Duration(i) * 50 * time.Millisecond)
	}
	wg.Wait()
	close(got)
	seen := map[string]int{}
	for b := range got {
		seen[b]++
	}
	if seen["primary"] != 1 || seen["secondary"] != 1 {
		t.Fatalf("backends used: %v", seen)
	}
}

func TestQueueWhenEveryTargetIsBusy(t *testing.T) {
	_, url := startMock(t, mockllm.Options{TTFT: 300 * time.Millisecond})
	run := func(queue string) []int {
		gw := startGateway(t, oneBackend(url, "    max_concurrent: 1\n    queue_timeout: "+queue))
		codes := make(chan int, 2)
		var wg sync.WaitGroup
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(delay time.Duration) {
				defer wg.Done()
				time.Sleep(delay)
				codes <- post(t, gw, simple).StatusCode
			}(time.Duration(i) * 50 * time.Millisecond)
		}
		wg.Wait()
		close(codes)
		var out []int
		for c := range codes {
			out = append(out, c)
		}
		sort.Ints(out) // completion order varies
		return out
	}
	// A long enough queue lets the second request wait for the first.
	if codes := run("2s"); codes[0] != 200 || codes[1] != 200 {
		t.Fatalf("queued: %v", codes)
	}
	// A short one turns it away with 503 and Retry-After.
	codes := run("50ms")
	if codes[0] != 200 || codes[1] != 503 {
		t.Fatalf("short queue: %v", codes)
	}
}

func TestCache(t *testing.T) {
	m, url := startMock(t, mockllm.Options{})
	gw := startGateway(t, oneBackend(url, "")+"cache: {enabled: true}\n")
	det := `{"model":"chat","temperature":0,"messages":[{"role":"user","content":"same"}]}`
	// Same fields in another order: same key.
	reordered := `{"messages":[{"role":"user","content":"same"}],"temperature":0,"model":"chat"}`

	first := post(t, gw, det)
	b1, _ := io.ReadAll(first.Body)
	second := post(t, gw, reordered)
	b2, _ := io.ReadAll(second.Body)
	if first.Header.Get("X-Switchyard-Cache") != "miss" || second.Header.Get("X-Switchyard-Cache") != "hit" {
		t.Fatalf("cache headers: %q %q", first.Header.Get("X-Switchyard-Cache"), second.Header.Get("X-Switchyard-Cache"))
	}
	if string(b1) != string(b2) || m.Requests.Load() != 1 {
		t.Fatalf("hit must replay the stored body without calling the backend (requests=%d)", m.Requests.Load())
	}
	// Not cached: sampling, streaming, explicit no-cache.
	post(t, gw, `{"model":"chat","temperature":0.7,"messages":[{"role":"user","content":"same"}]}`)
	resp := post(t, gw, `{"model":"chat","temperature":0,"stream":true,"messages":[{"role":"user","content":"same"}]}`)
	_, _ = io.ReadAll(resp.Body)
	post(t, gw, det, "Cache-Control", "no-cache")
	if m.Requests.Load() != 4 {
		t.Fatalf("requests = %d, want 4", m.Requests.Load())
	}
}

func TestMetricsAndReadiness(t *testing.T) {
	_, url := startMock(t, mockllm.Options{Tokens: 7})
	gw := startGateway(t, oneBackend(url, ""))
	post(t, gw, simple)
	post(t, gw, `{"model":"not-configured","messages":[]}`)

	if v := metricValue(t, gw, `switchyard_requests_total{backend="primary",model="chat",status="200"}`); v != "1" {
		t.Fatalf("requests_total = %q", v)
	}
	if v := metricValue(t, gw, `switchyard_tokens_total{backend="primary",kind="completion",model="chat"}`); v != "7" {
		t.Fatalf("completion tokens = %q", v)
	}
	// An unknown model name from a client must not become a label value.
	if v := metricValue(t, gw, `switchyard_requests_total{backend="none",model="unknown",status="404"}`); v != "1" {
		t.Fatalf("unknown model not folded: %q", v)
	}
	resp, err := http.Get(gw + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("readyz %d", resp.StatusCode)
	}
}

// metricValue returns the value of one series from /metrics, or "".
func metricValue(t *testing.T, gw, series string) string {
	t.Helper()
	resp, err := http.Get(gw + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	for _, line := range strings.Split(string(body), "\n") {
		if v, ok := strings.CutPrefix(line, series+" "); ok {
			return v
		}
	}
	return ""
}
