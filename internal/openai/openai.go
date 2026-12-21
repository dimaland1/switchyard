// Package openai holds the small part of the OpenAI chat completions API that
// the gateway needs to understand. Everything else in a request is kept as raw
// JSON and forwarded untouched.
package openai

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
)

// Request is a chat completions request. Only the fields the gateway acts on
// are decoded; Raw keeps every field, known or not, for forwarding.
type Request struct {
	Model        string
	Stream       bool
	IncludeUsage bool     // client asked for stream_options.include_usage
	Temperature  *float64 // nil when absent
	Raw          map[string]json.RawMessage
}

// ParseRequest decodes a request body.
func ParseRequest(body []byte) (*Request, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("invalid JSON body: %w", err)
	}
	if raw == nil {
		return nil, errors.New("request body must be a JSON object")
	}
	r := &Request{Raw: raw}
	if err := decodeField(raw, "model", &r.Model); err != nil {
		return nil, err
	}
	if r.Model == "" {
		return nil, errors.New("missing required field: model")
	}
	if _, ok := raw["messages"]; !ok {
		return nil, errors.New("missing required field: messages")
	}
	if err := decodeField(raw, "stream", &r.Stream); err != nil {
		return nil, err
	}
	var so struct {
		IncludeUsage bool `json:"include_usage"`
	}
	if err := decodeField(raw, "stream_options", &so); err != nil {
		return nil, err
	}
	r.IncludeUsage = so.IncludeUsage
	if err := decodeField(raw, "temperature", &r.Temperature); err != nil {
		return nil, err
	}
	return r, nil
}

func decodeField(raw map[string]json.RawMessage, name string, dst any) error {
	v, ok := raw[name]
	if !ok || string(v) == "null" {
		return nil
	}
	if err := json.Unmarshal(v, dst); err != nil {
		return fmt.Errorf("invalid field %s: %w", name, err)
	}
	return nil
}

// Encode returns the body to send upstream: the original request with the
// model replaced and, when asked, stream_options.include_usage forced on.
// Other keys inside stream_options are preserved.
func (r *Request) Encode(upstreamModel string, forceUsage bool) ([]byte, error) {
	out := make(map[string]json.RawMessage, len(r.Raw)+1)
	for k, v := range r.Raw {
		out[k] = v
	}
	m, err := json.Marshal(upstreamModel)
	if err != nil {
		return nil, err
	}
	out["model"] = m
	if r.Stream && forceUsage && !r.IncludeUsage {
		so := map[string]json.RawMessage{}
		if v, ok := r.Raw["stream_options"]; ok && string(v) != "null" {
			if err := json.Unmarshal(v, &so); err != nil {
				return nil, err
			}
		}
		so["include_usage"] = json.RawMessage("true")
		b, err := json.Marshal(so)
		if err != nil {
			return nil, err
		}
		out["stream_options"] = b
	}
	return json.Marshal(out)
}

// Usage is the token accounting object returned by OpenAI-compatible servers.
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// UsageFromBody extracts the usage object from a response or a stream chunk.
// It returns nil when the body has none.
func UsageFromBody(body []byte) *Usage {
	if !bytes.Contains(body, []byte(`"usage"`)) {
		return nil
	}
	var v struct {
		Usage *Usage `json:"usage"`
	}
	if json.Unmarshal(body, &v) != nil {
		return nil
	}
	if v.Usage != nil && v.Usage.TotalTokens == 0 {
		v.Usage.TotalTokens = v.Usage.PromptTokens + v.Usage.CompletionTokens
	}
	return v.Usage
}

// IsUsageOnlyChunk reports whether a stream chunk carries usage and no choices,
// which is the shape of the final chunk produced by include_usage.
func IsUsageOnlyChunk(body []byte) bool {
	var v struct {
		Choices []json.RawMessage `json:"choices"`
		Usage   *Usage            `json:"usage"`
	}
	if json.Unmarshal(body, &v) != nil {
		return false
	}
	return v.Usage != nil && len(v.Choices) == 0
}

// ErrorBody is the OpenAI error envelope.
type ErrorBody struct {
	Error ErrorDetail `json:"error"`
}

// ErrorDetail describes one error.
type ErrorDetail struct {
	Message string  `json:"message"`
	Type    string  `json:"type"`
	Code    *string `json:"code"`
}

// Error types used by the gateway.
const (
	InvalidRequest = "invalid_request_error"
	Authentication = "authentication_error"
	RateLimit      = "rate_limit_error"
	ServerError    = "server_error"
	UpstreamError  = "upstream_error"
)

// NewError builds an error envelope.
func NewError(typ, code, msg string) ErrorBody {
	e := ErrorBody{Error: ErrorDetail{Message: msg, Type: typ}}
	if code != "" {
		e.Error.Code = &code
	}
	return e
}

// WriteError writes an OpenAI-style JSON error response.
func WriteError(w http.ResponseWriter, status int, typ, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(NewError(typ, code, msg))
}
