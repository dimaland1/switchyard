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

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/dimaland1/switchyard/internal/auth"
	"github.com/dimaland1/switchyard/internal/backend"
	"github.com/dimaland1/switchyard/internal/cache"
	"github.com/dimaland1/switchyard/internal/config"
	"github.com/dimaland1/switchyard/internal/events"
	"github.com/dimaland1/switchyard/internal/health"
	"github.com/dimaland1/switchyard/internal/limits"
	"github.com/dimaland1/switchyard/internal/metrics"
	"github.com/dimaland1/switchyard/internal/record"
	"github.com/dimaland1/switchyard/internal/router"
	"github.com/dimaland1/switchyard/internal/server"
	"github.com/dimaland1/switchyard/internal/store"
	"github.com/dimaland1/switchyard/internal/telemetry"
	"github.com/dimaland1/switchyard/internal/usage"
)

// App is a configured gateway.
type App struct {
	cfg      *config.Config
	log      *slog.Logger
	backends []*backend.Backend
	metrics  *metrics.Metrics
	server   *server.Server
	store    *store.Store  // nil without a database
	usage    *usage.Writer // nil without a database
	nc       *nats.Conn    // nil without events
	relay    *events.Relay // nil without events

	stopTracing func(context.Context) error
}

// New builds the gateway from its configuration. With a database it
// connects, and migrates if migrate_on_start is set.
func New(ctx context.Context, cfg *config.Config, log *slog.Logger) (*App, error) {
	a := &App{cfg: cfg, log: log}
	stopTracing, err := telemetry.Init(ctx, cfg.Tracing)
	if err != nil {
		return nil, fmt.Errorf("tracing: %w", err)
	}
	a.stopTracing = stopTracing
	byName := map[string]*backend.Backend{}
	for _, bc := range cfg.Backends {
		b := backend.New(bc, cfg.HealthCheck.UnhealthyThreshold)
		byName[bc.Name] = b
		a.backends = append(a.backends, b)
	}
	a.metrics = metrics.New(a.backends)
	opts := server.Options{Metrics: a.metrics}

	switch {
	case cfg.Database.URL != "":
		st, err := store.Open(ctx, cfg.Database.URL)
		if err != nil {
			return nil, err
		}
		a.store = st
		if cfg.Database.MigrateOnStart {
			applied, err := st.Migrate(ctx)
			if err != nil {
				st.Close()
				return nil, err
			}
			for _, m := range applied {
				log.Info("migration applied", "name", m)
			}
		}
		if cfg.Events.NATSURL != "" {
			if err := a.connectEvents(); err != nil {
				st.Close()
				return nil, err
			}
		}
		opts.Auth = auth.NewDB(st, cfg.Auth.CacheTTL)
		opts.Quota = limits.NewQuota(st)
		a.usage = usage.NewWriter(st, log, cfg.Usage.QueueSize, cfg.Usage.BatchSize, cfg.Usage.Writers, cfg.Usage.FlushInterval)
		opts.Usage = a.usage
		a.metrics.RegisterUsageWriter(a.usage)
	case len(cfg.Auth.Keys) > 0:
		static, err := auth.NewStatic(cfg.Auth.Keys)
		if err != nil {
			return nil, err
		}
		opts.Auth = static
	default:
		log.Warn("no database and no auth.keys: the gateway accepts requests without an API key")
	}

	if cfg.RecordDir != "" {
		rec, err := record.New(cfg.RecordDir)
		if err != nil {
			return nil, fmt.Errorf("record_dir: %w", err)
		}
		opts.Record = rec
		log.Warn("recording every chat request", "dir", cfg.RecordDir)
	}
	if cfg.Cache.Enabled {
		opts.Cache = cache.New(cfg.Cache.MaxEntries, cfg.Cache.MaxEntryBytes, cfg.Cache.TTL)
	}
	a.server = server.New(cfg, router.New(cfg, byName), log, opts)
	return a, nil
}

// connectEvents enables the outbox and prepares the relay. The connection
// is allowed to start while NATS is down: events wait in the outbox.
func (a *App) connectEvents() error {
	nc, err := nats.Connect(a.cfg.Events.NATSURL,
		nats.Name("switchyard"),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(time.Second),
	)
	if err != nil {
		return fmt.Errorf("nats: %w", err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return err
	}
	a.nc = nc
	a.store.EnableOutbox()
	a.relay = events.NewRelay(a.store.Pool(), js, a.log, a.cfg.Events.BatchSize, a.cfg.Events.RelayInterval)
	a.metrics.RegisterRelay(a.relay)
	return nil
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
	// The usage writer gets its own context: it must keep running until the
	// HTTP servers have finished their last requests, then drain.
	usageCtx, stopUsage := context.WithCancel(context.Background())
	defer stopUsage()
	usageDone := make(chan struct{})
	if a.usage != nil {
		go func() {
			defer close(usageDone)
			a.usage.Run(usageCtx, 10*time.Second)
		}()
	} else {
		close(usageDone)
	}
	relayCtx, stopRelay := context.WithCancel(context.Background())
	defer stopRelay()
	relayDone := make(chan struct{})
	if a.relay != nil {
		go func() {
			defer close(relayDone)
			a.relay.Run(relayCtx)
		}()
	} else {
		close(relayDone)
	}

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
	stopUsage()
	<-usageDone
	// Events not published by now stay in the outbox for the next start.
	stopRelay()
	<-relayDone
	if a.nc != nil {
		_ = a.nc.Drain()
	}
	if a.store != nil {
		a.store.Close()
	}
	if err := a.stopTracing(shutdownCtx); err != nil {
		a.log.Warn("flushing traces", "error", err)
	}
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
