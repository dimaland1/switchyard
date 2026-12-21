// Command usage-consumer reads usage and audit events from NATS JetStream and
// maintains daily usage aggregates in PostgreSQL.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/dimaland1/switchyard/internal/consumer"
	"github.com/dimaland1/switchyard/internal/store"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "usage-consumer:", err)
		os.Exit(1)
	}
}

func run() error {
	dbURL := flag.String("database-url", os.Getenv("SWITCHYARD_DATABASE_URL"), "PostgreSQL URL")
	natsURL := flag.String("nats-url", envOr("SWITCHYARD_NATS_URL", nats.DefaultURL), "NATS URL")
	metricsAddr := flag.String("metrics-listen", ":9100", "address for /metrics")
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if *dbURL == "" {
		return errors.New("-database-url or SWITCHYARD_DATABASE_URL is required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st, err := store.Open(ctx, *dbURL)
	if err != nil {
		return err
	}
	defer st.Close()
	// The gateway normally migrates; doing it here too lets either start first.
	if _, err := st.Migrate(ctx); err != nil {
		return err
	}

	nc, err := nats.Connect(*natsURL, nats.Name("usage-consumer"), nats.MaxReconnects(-1))
	if err != nil {
		return err
	}
	defer nc.Drain() //nolint:errcheck // best effort at exit
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	cons, err := consumer.EnsureConsumer(ctx, js)
	if err != nil {
		return err
	}

	stats := &consumer.Stats{}
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector())
	for name, c := range map[string]func() int64{
		"applied": stats.Applied.Load, "duplicate": stats.Duplicates.Load,
		"retried": stats.Retried.Load, "dead_letter": stats.DeadLetter.Load,
	} {
		reg.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "switchyard_consumer_events_total", Help: "Events handled by outcome.",
			ConstLabels: prometheus.Labels{"outcome": name},
		}, func() float64 { return float64(c()) }))
	}
	reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "switchyard_consumer_pending", Help: "Messages not yet delivered to this consumer.",
	}, func() float64 {
		ictx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		info, err := cons.Info(ictx)
		if err != nil {
			return -1
		}
		return float64(info.NumPending)
	}))
	msrv := &http.Server{Addr: *metricsAddr, Handler: promhttp.HandlerFor(reg, promhttp.HandlerOpts{}), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := msrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server", "error", err)
		}
	}()
	defer func() { _ = msrv.Close() }()

	log.Info("consuming", "durable", consumer.Durable, "nats", *natsURL)
	h := &consumer.Handler{Apply: &consumer.PG{Pool: st.Pool()}, DLQ: js, Log: log, Stats: stats}
	err = consumer.Run(ctx, cons, h)
	log.Info("stopped", "applied", stats.Applied.Load(), "duplicates", stats.Duplicates.Load())
	return err
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}
