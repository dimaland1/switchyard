package server

import (
	"crypto/rand"
	"errors"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/dimaland1/switchyard/internal/auth"
	"github.com/dimaland1/switchyard/internal/openai"
	"github.com/dimaland1/switchyard/internal/store"
)

// authorize checks the API key and the key's request rate.
func (s *Server) authorize(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.auth == nil {
			next(w, r)
			return
		}
		info := infoFrom(r.Context())
		token := auth.BearerToken(r.Header.Get("Authorization"))
		if token == "" {
			s.metrics.Rejected.WithLabelValues("auth").Inc()
			openai.WriteError(w, http.StatusUnauthorized, openai.Authentication, "missing_api_key",
				"missing API key: send Authorization: Bearer <key>")
			return
		}
		k, err := s.auth.Authenticate(r.Context(), token)
		switch {
		case errors.Is(err, auth.ErrInvalidKey):
			s.metrics.Rejected.WithLabelValues("auth").Inc()
			openai.WriteError(w, http.StatusUnauthorized, openai.Authentication, "invalid_api_key", "invalid API key")
			return
		case err != nil:
			s.log.Error("key lookup failed", "request_id", info.ID, "error", err)
			openai.WriteError(w, http.StatusServiceUnavailable, openai.ServerError, "auth_unavailable",
				"could not verify the API key, retry later")
			return
		}
		info.Key = k
		if ok, wait := s.limiter.Allow(k.Name, k.RPM); !ok {
			s.metrics.Rejected.WithLabelValues("rate_limit").Inc()
			w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(wait.Seconds()))))
			openai.WriteError(w, http.StatusTooManyRequests, openai.RateLimit, "rate_limit_exceeded",
				"rate limit of "+strconv.Itoa(k.RPM)+" requests per minute exceeded")
			return
		}
		next(w, r)
	}
}

func secondsUntilUTCMidnight(now time.Time) int {
	now = now.UTC()
	next := now.Truncate(24 * time.Hour).Add(24 * time.Hour)
	return int(math.Ceil(next.Sub(now).Seconds()))
}

// account runs after a chat request completes: it counts the tokens against
// the key's quota and queues a usage record. Requests that never reached a
// backend or the cache (bad request, unknown model, rejected key) are not
// usage.
func (s *Server) account(info *reqInfo, status int, d time.Duration) {
	if !info.Chat || (info.Attempts == 0 && info.Cache != "hit") {
		return
	}
	cached := info.Cache == "hit"
	var prompt, completion int
	if info.Usage != nil && !cached {
		prompt, completion = info.Usage.PromptTokens, info.Usage.CompletionTokens
	}
	if info.Key != nil {
		s.quota.Add(info.Key, int64(prompt+completion))
	}
	if s.usage == nil {
		return
	}
	rec := store.UsageRecord{
		RequestID:        info.ID,
		Model:            info.Model,
		Backend:          info.Backend,
		Status:           status,
		Stream:           info.Stream,
		Cached:           cached,
		UsageReported:    info.Usage != nil,
		PromptTokens:     prompt,
		CompletionTokens: completion,
		Duration:         d,
		TTFT:             info.TTFT,
		Time:             time.Now().UTC(),
	}
	_, _ = rand.Read(rec.EventID[:])
	rec.EventID[6] = rec.EventID[6]&0x0f | 0x40 // UUID version 4
	rec.EventID[8] = rec.EventID[8]&0x3f | 0x80 // RFC 4122 variant
	if info.Key != nil && info.Key.ID != 0 {
		id := info.Key.ID
		rec.KeyID = &id
	}
	if !s.usage.Submit(rec) {
		s.log.Warn("usage queue full, record dropped", "request_id", info.ID)
	}
}
