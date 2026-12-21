// Package health probes backends in the background.
package health

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/dimaland1/switchyard/internal/backend"
	"github.com/dimaland1/switchyard/internal/config"
)

// Run probes every backend each interval until ctx is cancelled. Probe
// results feed the same counters as real traffic (passive checks), so a
// backend can be marked down by either.
func Run(ctx context.Context, backends []*backend.Backend, cfg config.HealthCheck, log *slog.Logger) {
	if cfg.Disabled {
		return
	}
	t := time.NewTicker(cfg.Interval)
	defer t.Stop()
	for {
		CheckAll(ctx, backends, cfg.Timeout, log)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// CheckAll probes all backends once, concurrently.
func CheckAll(ctx context.Context, backends []*backend.Backend, timeout time.Duration, log *slog.Logger) {
	var wg sync.WaitGroup
	for _, b := range backends {
		wg.Add(1)
		go func(b *backend.Backend) {
			defer wg.Done()
			pctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			if err := b.Probe(pctx); err != nil {
				if ctx.Err() != nil {
					return // shutting down, not a backend failure
				}
				if b.ReportFailure() {
					log.Warn("backend down", "backend", b.Name(), "error", err)
				}
				return
			}
			if b.ReportSuccess() {
				log.Info("backend up", "backend", b.Name())
			}
		}(b)
	}
	wg.Wait()
}
