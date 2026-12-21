// Package app wires the gateway together and runs it until shutdown.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/dimaland1/switchyard/internal/backend"
	"github.com/dimaland1/switchyard/internal/cache"
	"github.com/dimaland1/switchyard/internal/config"
	"github.com/dimaland1/switchyard/internal/health"
	"github.com/dimaland1/switchyard/internal/metrics"
	"github.com/dimaland1/switchyard/internal/router"
	"github.com/dimaland1/switchyard/internal/server"
)

// App is a configured gateway.
type App struct {
	cfg      *config.Config
	log      *slog.Logger
	backends []*backend.Backend
	metrics  *metrics.Metrics
	server   *server.Server
}

// New builds the gateway from its configuration.
func New(cfg *config.Config, log *slog.Logger) (*App, error) {
	a := &App{cfg: cfg, log: log}
	byName := map[string]*backend.Backend{}
	for _, bc := range cfg.Backends {
		b := backend.New(bc, cfg.HealthCheck.UnhealthyThreshold)
		byName[bc.Name] = b
		a.backends = append(a.backends, b)
	}
	a.metrics = metrics.New(a.backends)
	opts := server.Options{Metrics: a.metrics}
	if cfg.Cache.Enabled {
		opts.Cache = cache.New(cfg.Cache.MaxEntries, cfg.Cache.MaxEntryBytes, cfg.Cache.TTL)
	}
	a.server = server.New(cfg, router.New(cfg, byName), log, opts)
	return a, nil
}

// Handler returns the public handler. Without a separate admin listener it
// also serves /metrics.
func (a *App) Handler(withMetrics bool) http.Handler {
	if !withMetrics {
		return a.server.Handler()
	}
	mux := http.NewServeMux()
	mux.Handle("/", a.server.Handler())
	mux.Handle("GET /metrics", a.metricsHandler())
	return mux
}

// AdminHandler serves metrics and health endpoints.
func (a *App) AdminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", a.metricsHandler())
	mux.HandleFunc("GET /healthz", a.server.HandleHealthz)
	mux.HandleFunc("GET /readyz", a.server.HandleReadyz)
	return mux
}

func (a *App) metricsHandler() http.Handler {
	return promhttp.HandlerFor(a.metrics.Registry, promhttp.HandlerOpts{})
}

// Run serves on ln (and adminLn, if not nil) until ctx is cancelled, then
// shuts down gracefully: listeners close at once, in-flight requests, streams
// included, get up to ShutdownTimeout to finish.
func (a *App) Run(ctx context.Context, ln, adminLn net.Listener) error {
	bgCtx, stopBackground := context.WithCancel(context.Background())
	defer stopBackground()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		health.Run(bgCtx, a.backends, a.cfg.HealthCheck, a.log)
	}()

	servers := []*http.Server{newHTTPServer(a.Handler(adminLn == nil))}
	listeners := []net.Listener{ln}
	if adminLn != nil {
		servers = append(servers, newHTTPServer(a.AdminHandler()))
		listeners = append(listeners, adminLn)
	}
	errc := make(chan error, len(servers))
	for i, srv := range servers {
		go func(srv *http.Server, l net.Listener) {
			errc <- srv.Serve(l)
		}(srv, listeners[i])
	}
	a.log.Info("listening", "addr", ln.Addr().String(), "backends", len(a.cfg.Backends), "models", len(a.cfg.Models))

	var serveErr error
	select {
	case serveErr = <-errc:
	case <-ctx.Done():
	}

	a.log.Info("shutting down", "timeout", a.cfg.ShutdownTimeout.String())
	shutdownCtx, cancel := context.WithTimeout(context.Background(), a.cfg.ShutdownTimeout)
	defer cancel()
	var errs []error
	for _, srv := range servers {
		if err := srv.Shutdown(shutdownCtx); err != nil {
			errs = append(errs, fmt.Errorf("shutdown: %w", err))
		}
	}
	stopBackground()
	wg.Wait()
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		errs = append(errs, serveErr)
	}
	a.log.Info("stopped")
	return errors.Join(errs...)
}

func newHTTPServer(h http.Handler) *http.Server {
	return &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		// No WriteTimeout: streamed completions can legitimately last minutes.
		// Each backend call is bounded by its own request_timeout instead.
	}
}
