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
	"time"

	"github.com/dimaland1/switchyard/internal/config"
)

// ErrIdleTimeout is returned by a response body that stayed silent for longer
// than the backend's idle timeout.
var ErrIdleTimeout = errors.New("upstream idle timeout")

// Backend is a client for one upstream server.
type Backend struct {
	cfg    config.Backend
	base   string
	apiKey string
	client *http.Client
}

// New builds a backend client from its configuration.
func New(cfg config.Backend) *Backend {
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
	return b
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
