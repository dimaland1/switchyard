package health

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dimaland1/switchyard/internal/backend"
	"github.com/dimaland1/switchyard/internal/config"
)

func TestProbesMarkDownAndUp(t *testing.T) {
	var failing atomic.Bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if failing.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, `{"object":"list","data":[]}`)
	}))
	defer ts.Close()

	b := backend.New(config.Backend{Name: "x", BaseURL: ts.URL + "/v1", ConnectTimeout: time.Second}, 2)
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	ctx := context.Background()

	CheckAll(ctx, []*backend.Backend{b}, time.Second, log)
	if !b.Healthy() {
		t.Fatal("should start healthy")
	}
	failing.Store(true)
	CheckAll(ctx, []*backend.Backend{b}, time.Second, log)
	if !b.Healthy() {
		t.Fatal("one failure is below the threshold")
	}
	CheckAll(ctx, []*backend.Backend{b}, time.Second, log)
	if b.Healthy() {
		t.Fatal("two consecutive failures should mark it down")
	}
	failing.Store(false)
	CheckAll(ctx, []*backend.Backend{b}, time.Second, log)
	if !b.Healthy() {
		t.Fatal("one success should mark it up")
	}
}
