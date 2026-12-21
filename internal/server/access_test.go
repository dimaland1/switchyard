package server

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/dimaland1/switchyard/internal/auth"
	"github.com/dimaland1/switchyard/internal/backend"
	"github.com/dimaland1/switchyard/internal/config"
	"github.com/dimaland1/switchyard/internal/mockllm"
	"github.com/dimaland1/switchyard/internal/router"
)

func startWithKeys(t *testing.T, mockURL string, keys string) string {
	t.Helper()
	cfg, err := config.Parse([]byte(oneBackend(mockURL, "") + "auth:\n  keys:\n" + keys))
	if err != nil {
		t.Fatal(err)
	}
	st, err := auth.NewStatic(cfg.Auth.Keys)
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]*backend.Backend{"primary": backend.New(cfg.Backends[0], 3)}
	srv := New(cfg, router.New(cfg, byName), slog.New(slog.NewJSONHandler(io.Discard, nil)), Options{Auth: st})
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return ts.URL
}

func TestAuthentication(t *testing.T) {
	t.Setenv("SY_TEST_KEY", "k-123")
	_, url := startMock(t, mockllm.Options{})
	gw := startWithKeys(t, url, "    - {name: app, key_env: SY_TEST_KEY}\n")

	if resp := post(t, gw, simple); resp.StatusCode != 401 || errorCode(t, resp) != "missing_api_key" {
		t.Fatalf("no key: %d", resp.StatusCode)
	}
	if resp := post(t, gw, simple, "Authorization", "Bearer wrong"); resp.StatusCode != 401 || errorCode(t, resp) != "invalid_api_key" {
		t.Fatalf("bad key: %d", resp.StatusCode)
	}
	if resp := post(t, gw, simple, "Authorization", "Bearer k-123"); resp.StatusCode != 200 {
		t.Fatalf("good key: %d", resp.StatusCode)
	}
	// /v1/models needs a key too; health endpoints do not.
	if resp, _ := http.Get(gw + "/v1/models"); resp.StatusCode != 401 {
		t.Fatalf("models without key: %d", resp.StatusCode)
	}
	if resp, _ := http.Get(gw + "/healthz"); resp.StatusCode != 200 {
		t.Fatalf("healthz: %d", resp.StatusCode)
	}
}

func TestRateLimitPerKey(t *testing.T) {
	t.Setenv("SY_TEST_KEY", "k-123")
	_, url := startMock(t, mockllm.Options{})
	gw := startWithKeys(t, url, "    - {name: app, key_env: SY_TEST_KEY, rpm: 3}\n")
	for i := 0; i < 3; i++ {
		if resp := post(t, gw, simple, "Authorization", "Bearer k-123"); resp.StatusCode != 200 {
			t.Fatalf("request %d: %d", i, resp.StatusCode)
		}
	}
	resp := post(t, gw, simple, "Authorization", "Bearer k-123")
	if resp.StatusCode != 429 || resp.Header.Get("Retry-After") == "" || errorCode(t, resp) != "rate_limit_exceeded" {
		t.Fatalf("4th request: %d retry-after %q", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
}

func TestDailyQuota(t *testing.T) {
	t.Setenv("SY_TEST_KEY", "k-123")
	// Each reply costs 2 prompt + 10 completion tokens; the quota is 20.
	_, url := startMock(t, mockllm.Options{Tokens: 10})
	gw := startWithKeys(t, url, "    - {name: app, key_env: SY_TEST_KEY, daily_token_quota: 20}\n")
	codes := []int{}
	for i := 0; i < 3; i++ {
		resp := post(t, gw, simple, "Authorization", "Bearer k-123")
		_, _ = io.ReadAll(resp.Body)
		codes = append(codes, resp.StatusCode)
	}
	// 12 used: allowed; 24 used (overshoot by one request): refused.
	if fmt.Sprint(codes) != "[200 200 429]" {
		t.Fatalf("codes %v", codes)
	}
}
