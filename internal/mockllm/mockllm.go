// Package mockllm is a fake OpenAI-compatible chat completions server with
// controllable latency and failures. Tests and the load test use it in place
// of a real model, so results measure the gateway and not the model.
package mockllm

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Options control the behaviour of the mock.
type Options struct {
	Name   string   // appears in replies and ids
	Models []string // listed by GET /v1/models

	TTFT       time.Duration // delay before the response headers
	TokenDelay time.Duration // delay between two generated tokens
	Tokens     int           // completion tokens per reply (default 16)

	Status     int // when non-zero, every completion fails with this status
	StallAfter int // streams: stop sending after this many chunks (0: never)
	BreakAfter int // streams: abort the connection after this many chunks (0: never)
}

// Server is the mock. It is safe for concurrent use.
type Server struct {
	opts     Options
	Requests atomic.Int64 // completions received
	Canceled atomic.Int64 // completions abandoned because the client went away

	mu       sync.Mutex
	lastBody []byte
	lastHdr  http.Header
	seq      atomic.Int64
}

// New returns a mock with the given options.
func New(opts Options) *Server {
	if opts.Tokens <= 0 {
		opts.Tokens = 16
	}
	if opts.Name == "" {
		opts.Name = "mock"
	}
	if len(opts.Models) == 0 {
		opts.Models = []string{"mock-model"}
	}
	return &Server{opts: opts}
}

// LastRequest returns the body and headers of the last completion request.
func (s *Server) LastRequest() ([]byte, http.Header) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastBody, s.lastHdr
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/models"):
		s.models(w)
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/chat/completions"):
		s.completions(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (s *Server) models(w http.ResponseWriter) {
	type model struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		OwnedBy string `json:"owned_by"`
	}
	out := struct {
		Object string  `json:"object"`
		Data   []model `json:"data"`
	}{Object: "list"}
	for _, m := range s.opts.Models {
		out.Data = append(out.Data, model{ID: m, Object: "model", OwnedBy: s.opts.Name})
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

type request struct {
	Model    string `json:"model"`
	Stream   bool   `json:"stream"`
	Messages []struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	} `json:"messages"`
	Tools []struct {
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	} `json:"tools"`
	ToolChoice    json.RawMessage `json:"tool_choice"`
	MaxTokens     int             `json:"max_tokens"`
	StreamOptions *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
}

var vocabulary = strings.Fields("The gateway routes this request to a mock backend that streams tokens back one by one.")

func (s *Server) completions(w http.ResponseWriter, r *http.Request) {
	s.Requests.Add(1)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.lastBody, s.lastHdr = body, r.Header.Clone()
	s.mu.Unlock()

	var req request
	if err := json.Unmarshal(body, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	if !s.sleep(r, s.opts.TTFT) {
		return
	}
	if s.opts.Status != 0 {
		writeErr(w, s.opts.Status, fmt.Sprintf("mock %s configured to fail", s.opts.Name))
		return
	}

	n := s.opts.Tokens
	if req.MaxTokens > 0 && req.MaxTokens < n {
		n = req.MaxTokens
	}
	prompt := 0
	for _, m := range req.Messages {
		var text string
		if json.Unmarshal(m.Content, &text) == nil {
			prompt += len(strings.Fields(text))
		}
	}
	tool := ""
	if len(req.Tools) > 0 && string(req.ToolChoice) != `"none"` &&
		len(req.Messages) > 0 && req.Messages[len(req.Messages)-1].Role == "user" {
		tool = req.Tools[0].Function.Name
	}
	id := fmt.Sprintf("chatcmpl-%s-%d", s.opts.Name, s.seq.Add(1))
	usage := map[string]int{"prompt_tokens": prompt, "completion_tokens": n, "total_tokens": prompt + n}
	if tool != "" {
		usage["completion_tokens"], usage["total_tokens"] = 1, prompt+1
	}

	if req.Stream {
		s.stream(w, r, &req, id, n, tool, usage)
		return
	}

	words := make([]string, 0, n)
	for i := 0; i < n && tool == ""; i++ {
		if !s.sleep(r, s.opts.TokenDelay) {
			return
		}
		words = append(words, vocabulary[i%len(vocabulary)])
	}
	msg := map[string]any{"role": "assistant", "content": strings.Join(words, " ")}
	finish := "stop"
	if tool != "" {
		msg["content"] = nil
		msg["tool_calls"] = []any{toolCall(tool, `{"mock":true}`)}
		finish = "tool_calls"
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"id": id, "object": "chat.completion", "created": time.Now().Unix(), "model": req.Model,
		"choices": []any{map[string]any{"index": 0, "message": msg, "finish_reason": finish}},
		"usage":   usage,
	})
}

func toolCall(name, args string) map[string]any {
	return map[string]any{
		"id": "call_mock_1", "type": "function",
		"function": map[string]any{"name": name, "arguments": args},
	}
}

func (s *Server) stream(w http.ResponseWriter, r *http.Request, req *request, id string, n int, tool string, usage map[string]int) {
	fl, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	if fl != nil {
		fl.Flush()
	}
	created := time.Now().Unix()
	sent := 0
	send := func(choices []any, extra map[string]any) bool {
		if s.opts.BreakAfter > 0 && sent >= s.opts.BreakAfter {
			panic(http.ErrAbortHandler) // drop the connection mid-stream
		}
		if s.opts.StallAfter > 0 && sent >= s.opts.StallAfter {
			<-r.Context().Done()
			s.Canceled.Add(1)
			return false
		}
		chunk := map[string]any{"id": id, "object": "chat.completion.chunk", "created": created, "model": req.Model, "choices": choices}
		for k, v := range extra {
			chunk[k] = v
		}
		b, _ := json.Marshal(chunk)
		if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
			return false
		}
		if fl != nil {
			fl.Flush()
		}
		sent++
		return true
	}
	delta := func(d map[string]any, finish any) []any {
		return []any{map[string]any{"index": 0, "delta": d, "finish_reason": finish}}
	}

	finish := "stop"
	if tool != "" {
		finish = "tool_calls"
		call := toolCall(tool, "")
		call["index"] = 0
		if !send(delta(map[string]any{"role": "assistant", "content": nil, "tool_calls": []any{call}}, nil), nil) {
			return
		}
		args := map[string]any{"index": 0, "function": map[string]any{"arguments": `{"mock":true}`}}
		if !send(delta(map[string]any{"tool_calls": []any{args}}, nil), nil) {
			return
		}
	} else {
		for i := 0; i < n; i++ {
			if i > 0 && !s.sleep(r, s.opts.TokenDelay) {
				return
			}
			d := map[string]any{"content": vocabulary[i%len(vocabulary)] + " "}
			if i == 0 {
				d["role"] = "assistant"
			}
			if !send(delta(d, nil), nil) {
				return
			}
		}
	}
	if !send(delta(map[string]any{}, finish), nil) {
		return
	}
	if req.StreamOptions != nil && req.StreamOptions.IncludeUsage {
		if !send([]any{}, map[string]any{"usage": usage}) {
			return
		}
	}
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
	if fl != nil {
		fl.Flush()
	}
}

// sleep waits for d or until the client goes away. It reports whether the
// request is still alive.
func (s *Server) sleep(r *http.Request, d time.Duration) bool {
	if d <= 0 {
		return r.Context().Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-r.Context().Done():
		s.Canceled.Add(1)
		return false
	}
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"message": msg, "type": "mock_error"}})
}
