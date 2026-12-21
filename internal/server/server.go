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
	"time"

	"github.com/dimaland1/switchyard/internal/backend"
	"github.com/dimaland1/switchyard/internal/config"
	"github.com/dimaland1/switchyard/internal/openai"
	"github.com/dimaland1/switchyard/internal/router"
	"github.com/dimaland1/switchyard/internal/sse"
)

// maxUpstreamBody bounds a non-streaming upstream response held in memory.
const maxUpstreamBody = 32 << 20

// Server serves the OpenAI-compatible API.
type Server struct {
	cfg    *config.Config
	router *router.Router
	log    *slog.Logger
}

// New builds a server.
func New(cfg *config.Config, rt *router.Router, log *slog.Logger) *Server {
	return &Server{cfg: cfg, router: rt, log: log}
}

// Handler returns the HTTP handler with all routes and middleware.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", s.handleChat)
	mux.HandleFunc("GET /v1/models", s.handleModels)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"status":"ok"}`+"\n")
	})
	return s.observe(mux)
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

	targets, ok := s.router.Targets(req.Model)
	if !ok {
		openai.WriteError(w, http.StatusNotFound, openai.InvalidRequest, "model_not_found",
			fmt.Sprintf("model %q is not served by this gateway", req.Model))
		return
	}
	s.proxy(w, r, req, targets)
}

// attemptError is a failure that happened before anything reached the client.
type attemptError struct {
	status int
	code   string
	err    error
}

func (e *attemptError) Error() string { return e.err.Error() }

func (s *Server) proxy(w http.ResponseWriter, r *http.Request, req *openai.Request, targets []router.Target) {
	info := infoFrom(r.Context())
	t := targets[0]
	info.Attempts++
	info.Backend = t.Backend.Name()
	err := s.attempt(w, r, req, t)
	if err == nil {
		return
	}
	var ae *attemptError
	if !errors.As(err, &ae) {
		ae = &attemptError{status: http.StatusBadGateway, code: "upstream_error", err: err}
	}
	if r.Context().Err() != nil {
		info.Outcome = "client_closed"
		return
	}
	s.log.Warn("backend attempt failed", "request_id", info.ID, "backend", t.Backend.Name(), "error", ae.err)
	openai.WriteError(w, ae.status, openai.UpstreamError, ae.code, ae.Error())
}

// attempt sends the request to one target. It returns an *attemptError when
// the failure happened before any byte was written to the client, and nil when
// the response (success, client error or a mid-stream failure) was handled.
func (s *Server) attempt(w http.ResponseWriter, r *http.Request, req *openai.Request, t router.Target) error {
	info := infoFrom(r.Context())
	bcfg := t.Backend.Config()
	upBody, err := req.Encode(t.Model, bcfg.WantsStreamUsage())
	if err != nil {
		return &attemptError{status: http.StatusBadRequest, code: "", err: err}
	}
	ctx, cancel := context.WithTimeout(r.Context(), bcfg.RequestTimeout)
	defer cancel()

	hdr := http.Header{}
	hdr.Set("X-Request-Id", info.ID)
	if req.Stream {
		hdr.Set("Accept", "text/event-stream")
	}
	start := time.Now()
	resp, err := t.Backend.ChatCompletions(ctx, upBody, hdr)
	if err != nil {
		return upstreamFailure(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return &attemptError{
			status: http.StatusBadGateway, code: "upstream_error",
			err: &backend.Error{Backend: t.Backend.Name(), Kind: backend.KindStatus, Status: resp.StatusCode},
		}
	}

	w.Header().Set("X-Switchyard-Backend", t.Backend.Name())
	if resp.StatusCode != http.StatusOK {
		// A client error (bad parameters, unknown upstream model...): the next
		// backend would most likely refuse it too, so return it as is.
		copyHeader(w, resp, "Content-Type")
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, io.LimitReader(resp.Body, maxUpstreamBody))
		return nil
	}
	if req.Stream && isEventStream(resp) {
		s.relayStream(w, r, req, resp, start)
		return nil
	}
	return s.relayJSON(w, r, resp, start)
}

func upstreamFailure(err error) *attemptError {
	var be *backend.Error
	if errors.As(err, &be) && be.Kind == backend.KindTimeout {
		return &attemptError{status: http.StatusGatewayTimeout, code: "upstream_timeout", err: err}
	}
	return &attemptError{status: http.StatusBadGateway, code: "upstream_unavailable", err: err}
}

func (s *Server) relayJSON(w http.ResponseWriter, r *http.Request, resp *http.Response, start time.Time) error {
	info := infoFrom(r.Context())
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamBody))
	if err != nil {
		if errors.Is(err, backend.ErrIdleTimeout) {
			return &attemptError{status: http.StatusGatewayTimeout, code: "upstream_timeout", err: err}
		}
		return &attemptError{status: http.StatusBadGateway, code: "upstream_error", err: err}
	}
	info.TTFT = time.Since(start)
	info.Usage = openai.UsageFromBody(body)
	copyHeader(w, resp, "Content-Type")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
	return nil
}

func (s *Server) relayStream(w http.ResponseWriter, r *http.Request, req *openai.Request, resp *http.Response, start time.Time) {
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
			info.Outcome = "stream_error"
			code := "upstream_stream_error"
			if errors.Is(err, backend.ErrIdleTimeout) {
				code = "upstream_idle_timeout"
			}
			s.log.Warn("stream interrupted", "request_id", info.ID, "backend", info.Backend, "error", err)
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
