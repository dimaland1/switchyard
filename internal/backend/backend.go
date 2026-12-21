// Package backend talks to one OpenAI-compatible inference server.
package backend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/dimaland1/switchyard/internal/config"
)

// ErrIdleTimeout is returned by a response body that stayed silent for longer
// than the backend's idle timeout.
var ErrIdleTimeout = errors.New("upstream idle timeout")

// ErrBusy is returned when no concurrency slot freed up in time.
var ErrBusy = errors.New("backend busy")

// Backend is a client for one upstream server. It also carries the backend's
// health state and its concurrency slots.
type Backend struct {
	cfg    config.Backend
	base   string
	apiKey string
	client *http.Client

	sem       chan struct{} // nil when concurrency is not capped
	inFlight  atomic.Int64
	down      atomic.Bool
	fails     atomic.Int32
	threshold int32
}

// New builds a backend client from its configuration. unhealthyThreshold is
// the number of consecutive failures after which the backend is marked down.
func New(cfg config.Backend, unhealthyThreshold int) *Backend {
	dialer := &net.Dialer{Timeout: cfg.ConnectTimeout, KeepAlive: 30 * time.Second}
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		TLSHandshakeTimeout:   cfg.ConnectTimeout,
		ResponseHeaderTimeout: cfg.FirstByteTimeout,
		MaxIdleConns:          512,
		MaxIdleConnsPerHost:   256,
		IdleConnTimeout:       90 * time.Second,
		ForceAttemptHTTP2:     true,
	}
	b := &Backend{
		cfg:    cfg,
		base:   strings.TrimRight(cfg.BaseURL, "/"),
		client: &http.Client{Transport: tr},
	}
	if cfg.APIKeyEnv != "" {
		b.apiKey = os.Getenv(cfg.APIKeyEnv)
	}
	if cfg.MaxConcurrent > 0 {
		b.sem = make(chan struct{}, cfg.MaxConcurrent)
	}
	if unhealthyThreshold < 1 {
		unhealthyThreshold = 1
	}
	b.threshold = int32(unhealthyThreshold)
	return b
}

// TryAcquire takes a concurrency slot without waiting. The returned function
// releases it.
func (b *Backend) TryAcquire() (release func(), ok bool) {
	if b.sem == nil {
		b.inFlight.Add(1)
		return b.release, true
	}
	select {
	case b.sem <- struct{}{}:
		b.inFlight.Add(1)
		return b.release, true
	default:
		return nil, false
	}
}

// Acquire waits up to timeout for a concurrency slot.
func (b *Backend) Acquire(ctx context.Context, timeout time.Duration) (release func(), err error) {
	if b.sem == nil {
		r, _ := b.TryAcquire()
		return r, nil
	}
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case b.sem <- struct{}{}:
		b.inFlight.Add(1)
		return b.release, nil
	case <-t.C:
		return nil, ErrBusy
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (b *Backend) release() {
	b.inFlight.Add(-1)
	if b.sem != nil {
		<-b.sem
	}
}

// InFlight returns the number of requests currently sent to this backend.
func (b *Backend) InFlight() int64 { return b.inFlight.Load() }

// Healthy reports whether the backend is considered up.
func (b *Backend) Healthy() bool { return !b.down.Load() }

// ReportSuccess records a successful call or probe. It returns true when the
// backend went from down to up.
func (b *Backend) ReportSuccess() bool {
	b.fails.Store(0)
	return b.down.CompareAndSwap(true, false)
}

// ReportFailure records a failed call or probe. It returns true when the
// backend went from up to down.
func (b *Backend) ReportFailure() bool {
	if b.fails.Add(1) >= b.threshold {
		return b.down.CompareAndSwap(false, true)
	}
	return false
}

// Name returns the configured backend name.
func (b *Backend) Name() string { return b.cfg.Name }

// Config returns the backend configuration.
func (b *Backend) Config() config.Backend { return b.cfg }

// ChatCompletions posts a chat completions body. The caller must close the
// response body. Once headers have arrived, the body enforces the idle timeout:
// a read that waits longer than IdleTimeout fails with ErrIdleTimeout.
func (b *Backend) ChatCompletions(ctx context.Context, body []byte, hdr http.Header) (*http.Response, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.base+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		cancel(nil)
		return nil, err
	}
	for k, vs := range hdr {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	req.Header.Set("Content-Type", "application/json")
	if b.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+b.apiKey)
	}
	// W3C traceparent, so a backend that traces joins the same trace.
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))
	resp, err := b.client.Do(req)
	if err != nil {
		cancel(nil)
		return nil, &Error{Backend: b.cfg.Name, Kind: classify(err), Err: err}
	}
	resp.Body = newIdleBody(resp.Body, b.cfg.IdleTimeout, ctx, cancel)
	return resp, nil
}

// Probe checks that the backend answers GET /models.
func (b *Backend) Probe(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.base+"/models", nil)
	if err != nil {
		return err
	}
	if b.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+b.apiKey)
	}
	resp, err := b.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("probe: status %d", resp.StatusCode)
	}
	return nil
}

// Kind classifies a backend failure.
type Kind string

// Failure kinds.
const (
	KindConnect   Kind = "connect"
	KindTimeout   Kind = "timeout"
	KindStatus    Kind = "status"
	KindCanceled  Kind = "canceled"
	KindTransport Kind = "transport"
)

// Error is a failed call to a backend.
type Error struct {
	Backend string
	Kind    Kind
	Status  int
	Err     error
}

func (e *Error) Error() string {
	if e.Kind == KindStatus {
		return fmt.Sprintf("backend %s: status %d", e.Backend, e.Status)
	}
	return fmt.Sprintf("backend %s: %s: %v", e.Backend, e.Kind, e.Err)
}

func (e *Error) Unwrap() error { return e.Err }

func classify(err error) Kind {
	if errors.Is(err, context.Canceled) {
		return KindCanceled
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return KindTimeout
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return KindTimeout
	}
	var op *net.OpError
	if errors.As(err, &op) && op.Op == "dial" {
		return KindConnect
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		return KindTransport
	}
	return KindTransport
}

// idleBody cancels the request when no data arrives for d.
type idleBody struct {
	rc     io.ReadCloser
	d      time.Duration
	ctx    context.Context
	cancel context.CancelCauseFunc
	timer  *time.Timer
	once   sync.Once
}

func newIdleBody(rc io.ReadCloser, d time.Duration, ctx context.Context, cancel context.CancelCauseFunc) *idleBody {
	b := &idleBody{rc: rc, d: d, ctx: ctx, cancel: cancel}
	b.timer = time.AfterFunc(d, func() { cancel(ErrIdleTimeout) })
	return b
}

func (b *idleBody) Read(p []byte) (int, error) {
	n, err := b.rc.Read(p)
	if n > 0 {
		b.timer.Reset(b.d)
	}
	if err != nil && !errors.Is(err, io.EOF) {
		if cause := context.Cause(b.ctx); errors.Is(cause, ErrIdleTimeout) {
			return n, ErrIdleTimeout
		}
	}
	return n, err
}

func (b *idleBody) Close() error {
	var err error
	b.once.Do(func() {
		b.timer.Stop()
		err = b.rc.Close()
		b.cancel(nil)
	})
	return err
}
