// Package server is the HTTP front of the gateway.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/dimaland1/switchyard/internal/auth"
	"github.com/dimaland1/switchyard/internal/backend"
	"github.com/dimaland1/switchyard/internal/cache"
	"github.com/dimaland1/switchyard/internal/config"
	"github.com/dimaland1/switchyard/internal/limits"
	"github.com/dimaland1/switchyard/internal/metrics"
	"github.com/dimaland1/switchyard/internal/openai"
	"github.com/dimaland1/switchyard/internal/record"
	"github.com/dimaland1/switchyard/internal/router"
	"github.com/dimaland1/switchyard/internal/sse"
	"github.com/dimaland1/switchyard/internal/telemetry"
	"github.com/dimaland1/switchyard/internal/usage"
)

// maxUpstreamBody bounds a non-streaming upstream response held in memory.
const maxUpstreamBody = 32 << 20

// Options are the optional collaborators of a Server.
type Options struct {
	Metrics *metrics.Metrics   // created if nil
	Cache   *cache.Cache       // nil disables caching
	Auth    auth.Authenticator // nil: no authentication
	Quota   *limits.Quota      // created if nil
	Usage   *usage.Writer      // nil: usage only goes to logs and metrics
	Record  *record.Recorder   // nil: requests are not recorded
}

// Server serves the OpenAI-compatible API.
type Server struct {
	cfg      *config.Config
	router   *router.Router
	log      *slog.Logger
	metrics  *metrics.Metrics
	cache    *cache.Cache
	auth     auth.Authenticator
	limiter  *limits.RateLimiter
	quota    *limits.Quota
	usage    *usage.Writer
	recorder *record.Recorder
}

// New builds a server.
func New(cfg *config.Config, rt *router.Router, log *slog.Logger, opts Options) *Server {
	if opts.Metrics == nil {
		opts.Metrics = metrics.New(nil)
	}
	if opts.Quota == nil {
		opts.Quota = limits.NewQuota(nil)
	}
	return &Server{
		cfg: cfg, router: rt, log: log, metrics: opts.Metrics, cache: opts.Cache,
		auth: opts.Auth, limiter: limits.NewRateLimiter(), quota: opts.Quota, usage: opts.Usage,
		recorder: opts.Record,
	}
}

// Handler returns the HTTP handler with all routes and middleware.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", s.authorize(s.handleChat))
	mux.HandleFunc("GET /v1/models", s.authorize(s.handleModels))
	mux.HandleFunc("GET /healthz", s.HandleHealthz)
	mux.HandleFunc("GET /readyz", s.HandleReadyz)
	return s.observe(mux)
}

// HandleHealthz answers as long as the process serves HTTP (liveness).
func (s *Server) HandleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, `{"status":"ok"}`+"\n")
}

// HandleReadyz answers 200 when at least one backend is healthy (readiness).
func (s *Server) HandleReadyz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if s.router.AnyHealthy() {
		_, _ = io.WriteString(w, `{"status":"ready"}`+"\n")
		return
	}
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = io.WriteString(w, `{"status":"no healthy backend"}`+"\n")
}

func (s *Server) handleModels(w http.ResponseWriter, _ *http.Request) {
	type model struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Created int64  `json:"created"`
		OwnedBy string `json:"owned_by"`
	}
	out := struct {
		Object string  `json:"object"`
		Data   []model `json:"data"`
	}{Object: "list", Data: []model{}}
	for _, name := range s.router.Models() {
		out.Data = append(out.Data, model{ID: name, Object: "model", OwnedBy: "switchyard"})
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func (s *Server) handleChat(w http.ResponseWriter, r *http.Request) {
	info := infoFrom(r.Context())
	info.Chat = true
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			openai.WriteError(w, http.StatusRequestEntityTooLarge, openai.InvalidRequest, "body_too_large",
				fmt.Sprintf("request body exceeds %d bytes", s.cfg.MaxBodyBytes))
			return
		}
		openai.WriteError(w, http.StatusBadRequest, openai.InvalidRequest, "", "could not read body")
		return
	}
	req, err := openai.ParseRequest(body)
	if err != nil {
		openai.WriteError(w, http.StatusBadRequest, openai.InvalidRequest, "", err.Error())
		return
	}
	info.Model, info.Stream = req.Model, req.Stream
	if s.recorder != nil {
		if name, err := s.recorder.Save(info.ID, body); err != nil {
			s.log.Warn("request not recorded", "request_id", info.ID, "error", err)
		} else {
			s.log.Debug("request recorded", "request_id", info.ID, "file", name)
		}
	}

	plan, ok := s.router.Plan(req.Model)
	if !ok {
		openai.WriteError(w, http.StatusNotFound, openai.InvalidRequest, "model_not_found",
			fmt.Sprintf("model %q is not served by this gateway", req.Model))
		return
	}
	info.KnownModel = true

	if info.Key != nil {
		ok, err := s.quota.Check(r.Context(), info.Key)
		if err != nil {
			s.log.Warn("quota check failed, request allowed", "request_id", info.ID, "key", info.Key.Name, "error", err)
		}
		if !ok {
			s.metrics.Rejected.WithLabelValues("quota").Inc()
			w.Header().Set("Retry-After", strconv.Itoa(secondsUntilUTCMidnight(time.Now())))
			openai.WriteError(w, http.StatusTooManyRequests, openai.RateLimit, "insufficient_quota",
				fmt.Sprintf("daily token quota of %d tokens exhausted for key %q", info.Key.DailyTokenQuota, info.Key.Name))
			return
		}
	}

	if s.serveFromCache(w, r, req) {
		return
	}
	s.proxy(w, r, req, plan)
}

// serveFromCache answers from the cache when possible. On a miss it records
// the key so that relayJSON stores the response.
func (s *Server) serveFromCache(w http.ResponseWriter, r *http.Request, req *openai.Request) bool {
	if s.cache == nil {
		return false
	}
	info := infoFrom(r.Context())
	if !cacheable(r, req) {
		info.Cache = "bypass"
		w.Header().Set("X-Switchyard-Cache", "bypass")
		s.metrics.Cache.WithLabelValues("bypass").Inc()
		return false
	}
	key := cache.Key(req.Model, req.Raw)
	if e, ok := s.cache.Get(key); ok {
		info.Cache, info.Backend = "hit", e.Backend
		s.metrics.Cache.WithLabelValues("hit").Inc()
		w.Header().Set("X-Switchyard-Cache", "hit")
		w.Header().Set("X-Switchyard-Backend", e.Backend)
		w.Header().Set("Content-Type", e.ContentType)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(e.Body)
		return true
	}
	info.Cache, info.cacheKey = "miss", key
	s.metrics.Cache.WithLabelValues("miss").Inc()
	w.Header().Set("X-Switchyard-Cache", "miss")
	return false
}

// cacheable: complete (non-streamed) responses to deterministic requests, or
// any non-streamed request that opts in; Cache-Control: no-cache opts out.
func cacheable(r *http.Request, req *openai.Request) bool {
	if req.Stream || r.Header.Get("Cache-Control") == "no-cache" {
		return false
	}
	if r.Header.Get("X-Switchyard-Cache") == "force" {
		return true
	}
	return req.Temperature != nil && *req.Temperature == 0
}

// attemptError is a failure that happened before anything reached the client.
type attemptError struct {
	status    int
	code      string
	kind      string // metric label
	retryable bool
	err       error
}

func (e *attemptError) Error() string { return e.err.Error() }

func (s *Server) proxy(w http.ResponseWriter, r *http.Request, req *openai.Request, plan []router.Target) {
	info := infoFrom(r.Context())
	var last *attemptError

	// try runs one attempt and reports whether the request is finished.
	try := func(t router.Target, release func()) bool {
		defer release()
		if info.Attempts > 0 {
			s.metrics.Fallbacks.WithLabelValues(info.Model).Inc()
		}
		info.Attempts++
		info.Backend = t.Backend.Name()
		ctx, span := telemetry.Tracer().Start(r.Context(), "backend attempt",
			trace.WithSpanKind(trace.SpanKindClient),
			trace.WithAttributes(
				attribute.String("switchyard.backend", t.Backend.Name()),
				attribute.String("switchyard.upstream_model", t.Model),
				attribute.Int("switchyard.attempt", info.Attempts),
			))
		defer span.End()
		err := s.attempt(w, r.WithContext(ctx), req, t)
		if err == nil {
			return true
		}
		var ae *attemptError
		if !errors.As(err, &ae) {
			ae = &attemptError{status: http.StatusBadGateway, code: "upstream_error", kind: "transport", retryable: true, err: err}
		}
		span.RecordError(ae.err)
		span.SetStatus(codes.Error, ae.kind)
		if r.Context().Err() != nil {
			info.Outcome = "client_closed"
			return true
		}
		s.metrics.UpstreamErrors.WithLabelValues(t.Backend.Name(), ae.kind).Inc()
		s.log.Warn("backend attempt failed", "request_id", info.ID, "backend", t.Backend.Name(),
			"attempt", info.Attempts, "error", ae.err)
		last = ae
		if !ae.retryable {
			openai.WriteError(w, ae.status, openai.UpstreamError, ae.code, ae.Error())
			return true
		}
		return false
	}

	// First pass: every target that has a free slot, in plan order.
	var busy []router.Target
	for _, t := range plan {
		release, ok := t.Backend.TryAcquire()
		if !ok {
			busy = append(busy, t)
			continue
		}
		if try(t, release) {
			return
		}
	}
	// Second pass: every target was failing or busy. Wait for a slot on the
	// first busy one, rather than failing a request that only had to queue.
	if len(busy) > 0 {
		t := busy[0]
		release, err := t.Backend.Acquire(r.Context(), t.Backend.Config().QueueTimeout)
		switch {
		case err == nil:
			if try(t, release) {
				return
			}
		case r.Context().Err() != nil:
			info.Outcome = "client_closed"
			return
		default:
			s.metrics.UpstreamErrors.WithLabelValues(t.Backend.Name(), "busy").Inc()
			if last == nil {
				info.Backend = t.Backend.Name()
				last = &attemptError{status: http.StatusServiceUnavailable, code: "backend_busy",
					err: fmt.Errorf("backend %s: no free slot after %s", t.Backend.Name(), t.Backend.Config().QueueTimeout)}
			}
		}
	}
	if last == nil {
		last = &attemptError{status: http.StatusBadGateway, code: "upstream_error", err: errors.New("no backend available")}
	}
	if last.status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "1")
	}
	openai.WriteError(w, last.status, openai.UpstreamError, last.code, last.Error())
}

// attempt sends the request to one target. It returns an *attemptError when
// the failure happened before any byte was written to the client, and nil when
// the response (success, client error or a mid-stream failure) was handled.
func (s *Server) attempt(w http.ResponseWriter, r *http.Request, req *openai.Request, t router.Target) error {
	info := infoFrom(r.Context())
	b := t.Backend
	bcfg := b.Config()
	upBody, err := req.Encode(t.Model, bcfg.WantsStreamUsage())
	if err != nil {
		return &attemptError{status: http.StatusBadRequest, code: "", kind: "encode", err: err}
	}
	ctx, cancel := context.WithTimeout(r.Context(), bcfg.RequestTimeout)
	defer cancel()

	hdr := http.Header{}
	hdr.Set("X-Request-Id", info.ID)
	if req.Stream {
		hdr.Set("Accept", "text/event-stream")
	}
	start := time.Now()
	resp, err := b.ChatCompletions(ctx, upBody, hdr)
	if err != nil {
		if r.Context().Err() == nil {
			b.ReportFailure()
		}
		return upstreamFailure(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		if resp.StatusCode >= 500 {
			b.ReportFailure()
		}
		return &attemptError{
			status: http.StatusBadGateway, code: "upstream_error", kind: "status", retryable: true,
			err: &backend.Error{Backend: b.Name(), Kind: backend.KindStatus, Status: resp.StatusCode},
		}
	}
	b.ReportSuccess()

	if resp.StatusCode != http.StatusOK {
		// A client error (bad parameters, unknown upstream model...): the next
		// backend would most likely refuse it too, so return it as is.
		w.Header().Set("X-Switchyard-Backend", b.Name())
		copyHeader(w, resp, "Content-Type")
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, io.LimitReader(resp.Body, maxUpstreamBody))
		return nil
	}
	if req.Stream && isEventStream(resp) {
		w.Header().Set("X-Switchyard-Backend", b.Name())
		s.relayStream(w, r, req, resp, b, start)
		return nil
	}
	return s.relayJSON(w, r, resp, b, start)
}

func upstreamFailure(err error) *attemptError {
	var be *backend.Error
	if errors.As(err, &be) && be.Kind == backend.KindTimeout {
		return &attemptError{status: http.StatusGatewayTimeout, code: "upstream_timeout", kind: "timeout", retryable: true, err: err}
	}
	return &attemptError{status: http.StatusBadGateway, code: "upstream_unavailable", kind: "connect", retryable: true, err: err}
}

func (s *Server) relayJSON(w http.ResponseWriter, r *http.Request, resp *http.Response, b *backend.Backend, start time.Time) error {
	info := infoFrom(r.Context())
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamBody))
	if err != nil {
		b.ReportFailure()
		if errors.Is(err, backend.ErrIdleTimeout) {
			return &attemptError{status: http.StatusGatewayTimeout, code: "upstream_timeout", kind: "timeout", retryable: true, err: err}
		}
		return &attemptError{status: http.StatusBadGateway, code: "upstream_error", kind: "stream", retryable: true, err: err}
	}
	info.TTFT = time.Since(start)
	info.Usage = openai.UsageFromBody(body)
	ct := resp.Header.Get("Content-Type")
	if info.cacheKey != "" {
		s.cache.Put(info.cacheKey, &cache.Entry{Body: body, ContentType: ct, Backend: b.Name(), Usage: info.Usage})
	}
	w.Header().Set("X-Switchyard-Backend", b.Name())
	if ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
	return nil
}

func (s *Server) relayStream(w http.ResponseWriter, r *http.Request, req *openai.Request, resp *http.Response, b *backend.Backend, start time.Time) {
	info := infoFrom(r.Context())
	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	_ = rc.Flush()

	rd := sse.NewReader(resp.Body)
	for {
		ev, err := rd.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			if r.Context().Err() != nil {
				info.Outcome = "client_closed"
				return
			}
			// Bytes already reached the client: switching backends now would
			// splice two different answers, so the stream ends with an error.
			b.ReportFailure()
			info.Outcome = "stream_error"
			code := "upstream_stream_error"
			if errors.Is(err, backend.ErrIdleTimeout) {
				code = "upstream_idle_timeout"
			}
			s.metrics.UpstreamErrors.WithLabelValues(b.Name(), "stream").Inc()
			s.log.Warn("stream interrupted", "request_id", info.ID, "backend", b.Name(), "error", err)
			writeStreamError(w, code, "the upstream stream was interrupted: "+err.Error())
			_ = rc.Flush()
			return
		}
		if !ev.IsDone() {
			if u := openai.UsageFromBody(ev.Data); u != nil {
				info.Usage = u
				if !req.IncludeUsage && openai.IsUsageOnlyChunk(ev.Data) {
					continue // the client did not ask for it
				}
			}
		}
		if info.TTFT == 0 {
			info.TTFT = time.Since(start)
			trace.SpanFromContext(r.Context()).AddEvent("first chunk")
		}
		if _, err := w.Write(ev.Raw); err != nil {
			info.Outcome = "client_closed"
			return
		}
		if _, err := io.WriteString(w, "\n"); err != nil {
			info.Outcome = "client_closed"
			return
		}
		if err := rc.Flush(); err != nil {
			info.Outcome = "client_closed"
			return
		}
		if ev.IsDone() {
			return
		}
	}
}

func writeStreamError(w io.Writer, code, msg string) {
	b, _ := json.Marshal(openai.NewError(openai.UpstreamError, code, msg))
	_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
}

func isEventStream(resp *http.Response) bool {
	ct := resp.Header.Get("Content-Type")
	return len(ct) >= 17 && ct[:17] == "text/event-stream"
}

func copyHeader(w http.ResponseWriter, resp *http.Response, name string) {
	if v := resp.Header.Get(name); v != "" {
		w.Header().Set(name, v)
	}
}
