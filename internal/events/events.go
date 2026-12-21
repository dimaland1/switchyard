// Package events defines the messages Switchyard publishes to NATS JetStream
// and the stream that holds them.
package events

import (
	"context"
	"crypto/rand"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// Stream and subjects.
const (
	StreamName      = "SWITCHYARD"
	SubjectUsage    = "switchyard.usage"
	SubjectAudit    = "switchyard.audit"
	SubjectDLQUsage = "switchyard.dlq.usage"
	SubjectDLQAudit = "switchyard.dlq.audit"

	// DuplicateWindow is how long JetStream remembers message ids to drop
	// a second publish of the same event.
	DuplicateWindow = 2 * time.Minute
)

// Usage is published once per proxied request.
type Usage struct {
	EventID          string    `json:"event_id"`
	Time             time.Time `json:"time"`
	RequestID        string    `json:"request_id"`
	KeyID            int64     `json:"key_id"` // 0: no database key
	Model            string    `json:"model"`
	Backend          string    `json:"backend"`
	Status           int       `json:"status"`
	Stream           bool      `json:"stream"`
	Cached           bool      `json:"cached"`
	UsageReported    bool      `json:"usage_reported"`
	PromptTokens     int       `json:"prompt_tokens"`
	CompletionTokens int       `json:"completion_tokens"`
	DurationMS       int64     `json:"duration_ms"`
	TTFTMS           int64     `json:"ttft_ms"`
}

// Audit types.
const (
	KeyCreated = "key.created"
	KeyRevoked = "key.revoked"
)

// Audit is published for administrative changes.
type Audit struct {
	EventID string    `json:"event_id"`
	Time    time.Time `json:"time"`
	Type    string    `json:"type"`
	KeyName string    `json:"key_name"`
}

// NewID returns a random UUID (version 4).
func NewID() [16]byte {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return b
}

// FormatID writes a UUID in its canonical text form.
func FormatID(b [16]byte) string {
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// EnsureStream creates the stream or updates its configuration. Both the
// gateway and the consumer call it, so either can start first.
func EnsureStream(ctx context.Context, js jetstream.JetStream) (jetstream.Stream, error) {
	return js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:       StreamName,
		Subjects:   []string{"switchyard.>"},
		Storage:    jetstream.FileStorage,
		Duplicates: DuplicateWindow,
		MaxAge:     7 * 24 * time.Hour,
	})
}
