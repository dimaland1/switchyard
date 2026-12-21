package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
	"runtime/debug"
	"strconv"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/dimaland1/switchyard/internal/auth"
	"github.com/dimaland1/switchyard/internal/openai"
	"github.com/dimaland1/switchyard/internal/telemetry"
)

// reqInfo collects what the handlers learn about a request, for the access log.
type reqInfo struct {
	ID         string
	Chat       bool // a chat completions request
	KnownModel bool // Model is served by the gateway (safe as a metric label)
	Cache      string
	cacheKey   string
	Key        *auth.Key
	Model      string
	Backend    string
	Stream     bool
	Attempts   int
	TTFT       time.Duration
	Usage      *openai.Usage
	Outcome    string // "", "client_closed", "stream_error", ...
}

type ctxKey struct{}

func infoFrom(ctx context.Context) *reqInfo {
	if v, ok := ctx.Value(ctxKey{}).(*reqInfo); ok {
		return v
	}
	return &reqInfo{}
}

var validRequestID = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

func newID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// recorder captures the status code and keeps streaming working.
type recorder struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (r *recorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *recorder) Write(p []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	n, err := r.ResponseWriter.Write(p)
	r.bytes += int64(n)
	return n, err
}

func (r *recorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// observe assigns a request id, recovers from panics and writes one log line
// per request.
func (s *Server) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		id := r.Header.Get("X-Request-Id")
		if !validRequestID.MatchString(id) {
			id = newID()
		}
		info := &reqInfo{ID: id}
		ctx := otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		ctx, span := telemetry.Tracer().Start(ctx, r.Method+" "+r.URL.Path,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("http.request.method", r.Method),
				attribute.String("url.path", r.URL.Path),
				attribute.String("switchyard.request_id", id),
			))
		ctx = context.WithValue(ctx, ctxKey{}, info)
		w.Header().Set("X-Request-Id", id)
		rec := &recorder{ResponseWriter: w}

		defer func() {
			defer span.End()
			defer func() { annotateSpan(span, info, rec.status) }()
			if p := recover(); p != nil {
				if err, ok := p.(error); ok && errors.Is(err, http.ErrAbortHandler) {
					panic(p)
				}
				s.log.Error("panic", "request_id", id, "panic", p, "stack", string(debug.Stack()))
				if rec.status == 0 {
					openai.WriteError(rec, http.StatusInternalServerError, openai.ServerError, "internal_error", "internal error")
				}
			}
			s.logRequest(r, rec, info, time.Since(start))
		}()
		next.ServeHTTP(rec, r.WithContext(ctx))
	})
}

func (s *Server) logRequest(r *http.Request, rec *recorder, info *reqInfo, d time.Duration) {
	status := rec.status
	if info.Outcome == "client_closed" {
		status = 499
	}
	attrs := []slog.Attr{
		slog.String("request_id", info.ID),
		slog.String("method", r.Method),
		slog.String("path", r.URL.Path),
		slog.Int("status", status),
		slog.Float64("duration_ms", float64(d.Microseconds())/1000),
	}
	if info.Chat && info.Model != "" {
		attrs = append(attrs,
			slog.String("model", info.Model),
			slog.String("backend", info.Backend),
			slog.Bool("stream", info.Stream),
			slog.Int("attempts", info.Attempts),
		)
	}
	if info.TTFT > 0 {
		attrs = append(attrs, slog.Float64("ttft_ms", float64(info.TTFT.Microseconds())/1000))
	}
	if info.Usage != nil {
		attrs = append(attrs,
			slog.Int("prompt_tokens", info.Usage.PromptTokens),
			slog.Int("completion_tokens", info.Usage.CompletionTokens),
		)
	}
	if info.Outcome != "" {
		attrs = append(attrs, slog.String("outcome", info.Outcome))
	}
	if info.Cache != "" {
		attrs = append(attrs, slog.String("cache", info.Cache))
	}
	if info.Key != nil {
		attrs = append(attrs, slog.String("key", info.Key.Name))
	}
	s.record(info, status, d)
	s.account(info, status, d)
	level := slog.LevelInfo
	if status >= 500 {
		level = slog.LevelWarn
	}
	s.log.LogAttrs(r.Context(), level, "request", attrs...)
}

// record updates the request metrics. Only model names the gateway serves are
// used as labels: echoing arbitrary client input would let anyone create
// unbounded label values.
func (s *Server) record(info *reqInfo, status int, d time.Duration) {
	if !info.Chat {
		return
	}
	model := "unknown"
	if info.KnownModel {
		model = info.Model
	}
	backend := info.Backend
	if backend == "" {
		backend = "none"
	}
	s.metrics.Requests.WithLabelValues(model, backend, strconv.Itoa(status)).Inc()
	s.metrics.Duration.WithLabelValues(model, strconv.FormatBool(info.Stream)).Observe(d.Seconds())
	if info.Cache == "hit" {
		return
	}
	if info.TTFT > 0 {
		s.metrics.TTFT.WithLabelValues(model, backend).Observe(info.TTFT.Seconds())
	}
	if info.Usage != nil {
		s.metrics.Tokens.WithLabelValues(model, backend, "prompt").Add(float64(info.Usage.PromptTokens))
		s.metrics.Tokens.WithLabelValues(model, backend, "completion").Add(float64(info.Usage.CompletionTokens))
	}
}

func annotateSpan(span trace.Span, info *reqInfo, status int) {
	if info.Outcome == "client_closed" {
		status = 499
	}
	span.SetAttributes(attribute.Int("http.response.status_code", status))
	if info.Chat {
		span.SetAttributes(
			attribute.String("switchyard.model", info.Model),
			attribute.String("switchyard.backend", info.Backend),
			attribute.Bool("switchyard.stream", info.Stream),
			attribute.Int("switchyard.attempts", info.Attempts),
		)
		if info.Cache != "" {
			span.SetAttributes(attribute.String("switchyard.cache", info.Cache))
		}
		if info.Usage != nil {
			span.SetAttributes(
				attribute.Int("gen_ai.usage.input_tokens", info.Usage.PromptTokens),
				attribute.Int("gen_ai.usage.output_tokens", info.Usage.CompletionTokens),
			)
		}
	}
	if info.Key != nil {
		span.SetAttributes(attribute.String("switchyard.key", info.Key.Name))
	}
	if info.Outcome != "" {
		span.SetAttributes(attribute.String("switchyard.outcome", info.Outcome))
	}
	if status >= 500 {
		span.SetStatus(codes.Error, http.StatusText(status))
	}
}
