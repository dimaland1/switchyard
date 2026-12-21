package server

import (
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/dimaland1/switchyard/internal/backend"
	"github.com/dimaland1/switchyard/internal/config"
	"github.com/dimaland1/switchyard/internal/mockllm"
	"github.com/dimaland1/switchyard/internal/record"
	"github.com/dimaland1/switchyard/internal/router"
)

// Requests are recorded exactly as the client sent them, before the model
// name is rewritten for the backend.
func TestRecordsRequestsAsReceived(t *testing.T) {
	_, url := startMock(t, mockllm.Options{})
	cfg, err := config.Parse([]byte(oneBackend(url, "")))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	rec, err := record.New(dir)
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]*backend.Backend{"primary": backend.New(cfg.Backends[0], 3)}
	srv := New(cfg, router.New(cfg, byName), slog.New(slog.NewJSONHandler(io.Discard, nil)), Options{Record: rec})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	post(t, ts.URL, simple)
	post(t, ts.URL, `{"model":`) // invalid: not recorded
	files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	if len(files) != 1 {
		t.Fatalf("recorded %d files, want 1", len(files))
	}
	b, _ := os.ReadFile(files[0])
	if string(b) != simple {
		t.Fatalf("recorded %s", b)
	}
}
