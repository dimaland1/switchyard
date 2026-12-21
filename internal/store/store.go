// Package store is the PostgreSQL persistence layer: API keys, usage records
// and schema migrations.
package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dimaland1/switchyard/internal/events"
)

// ErrNotFound is returned when a key does not exist.
var ErrNotFound = errors.New("not found")

// KeyPrefix starts every API key issued by Switchyard.
const KeyPrefix = "sk-sy-"

// Store wraps a connection pool.
type Store struct {
	pool   *pgxpool.Pool
	outbox bool
}

// EnableOutbox makes every write that produces an event (usage records, key
// creation and revocation) also insert the event into the outbox table, in
// the same transaction.
func (s *Store) EnableOutbox() { s.outbox = true }

// Open connects and checks the connection.
func Open(ctx context.Context, url string) (*Store, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pool.Ping(pctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("database: %w", err)
	}
	return &Store{pool: pool}, nil
}

// Close closes the pool.
func (s *Store) Close() { s.pool.Close() }

// Pool exposes the pool to other packages of the gateway.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// Key is an API key as stored.
type Key struct {
	ID              int64
	Name            string
	Prefix          string
	RPM             int
	DailyTokenQuota int64
	CreatedAt       time.Time
	RevokedAt       *time.Time
}

// HashKey returns the stored form of a key.
func HashKey(key string) []byte {
	h := sha256.Sum256([]byte(key))
	return h[:]
}

// NewKey returns a random key: the prefix and 32 random bytes in base64url.
func NewKey() string {
	var b [32]byte
	_, _ = rand.Read(b[:])
	return KeyPrefix + base64.RawURLEncoding.EncodeToString(b[:])
}

// CreateKey stores a new key and returns it in clear, which is the only time
// it is available.
func (s *Store) CreateKey(ctx context.Context, name string, rpm int, dailyTokens int64) (string, *Key, error) {
	plain := NewKey()
	k := &Key{Name: name, Prefix: plain[:len(KeyPrefix)+6], RPM: rpm, DailyTokenQuota: dailyTokens}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
			INSERT INTO api_keys (name, prefix, key_hash, rpm_limit, daily_token_quota)
			VALUES ($1, $2, $3, $4, $5) RETURNING id, created_at`,
			name, k.Prefix, HashKey(plain), rpm, dailyTokens).Scan(&k.ID, &k.CreatedAt)
		if err != nil {
			return err
		}
		return s.audit(ctx, tx, events.KeyCreated, name)
	})
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return "", nil, fmt.Errorf("a key named %q already exists", name)
		}
		return "", nil, err
	}
	return plain, k, nil
}

const keyColumns = `id, name, prefix, rpm_limit, daily_token_quota, created_at, revoked_at`

func scanKey(row pgx.Row) (*Key, error) {
	var k Key
	err := row.Scan(&k.ID, &k.Name, &k.Prefix, &k.RPM, &k.DailyTokenQuota, &k.CreatedAt, &k.RevokedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return &k, err
}

// KeyByHash finds a key, revoked or not.
func (s *Store) KeyByHash(ctx context.Context, hash []byte) (*Key, error) {
	return scanKey(s.pool.QueryRow(ctx, `SELECT `+keyColumns+` FROM api_keys WHERE key_hash = $1`, hash))
}

// ListKeys returns every key, oldest first.
func (s *Store) ListKeys(ctx context.Context) ([]*Key, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+keyColumns+` FROM api_keys ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Key
	for rows.Next() {
		k, err := scanKey(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

// RevokeKey marks a key revoked. Revoking twice keeps the first date.
func (s *Store) RevokeKey(ctx context.Context, name string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE api_keys SET revoked_at = COALESCE(revoked_at, now()) WHERE name = $1`, name)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		return s.audit(ctx, tx, events.KeyRevoked, name)
	})
}

func (s *Store) audit(ctx context.Context, tx pgx.Tx, typ, keyName string) error {
	if !s.outbox {
		return nil
	}
	id := events.NewID()
	payload, err := json.Marshal(events.Audit{EventID: events.FormatID(id), Time: time.Now().UTC(), Type: typ, KeyName: keyName})
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox (event_id, subject, payload) VALUES ($1, $2, $3)`, id, events.SubjectAudit, payload)
	return err
}

// TokensUsedSince sums prompt and completion tokens of a key since t.
func (s *Store) TokensUsedSince(ctx context.Context, keyID int64, t time.Time) (int64, error) {
	var n int64
	err := s.pool.QueryRow(ctx, `
		SELECT COALESCE(SUM(prompt_tokens + completion_tokens), 0)
		FROM usage_records WHERE key_id = $1 AND created_at >= $2 AND NOT cached`, keyID, t).Scan(&n)
	return n, err
}

// UsageRecord is one proxied request.
type UsageRecord struct {
	EventID          [16]byte
	RequestID        string
	KeyID            *int64
	Model            string
	Backend          string
	Status           int
	Stream           bool
	Cached           bool
	UsageReported    bool
	PromptTokens     int
	CompletionTokens int
	Duration         time.Duration
	TTFT             time.Duration
	Time             time.Time
}

// InsertUsage writes records in one transaction. A record whose event id is
// already stored is skipped, so retrying a batch is safe.
func (s *Store) InsertUsage(ctx context.Context, recs []UsageRecord) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		return s.insertUsageTx(ctx, tx, recs)
	})
}

// insertUsageTx writes a whole batch with one statement per table: each
// column travels as an array and unnest turns the arrays back into rows.
// One round trip per table instead of one per record.
func (s *Store) insertUsageTx(ctx context.Context, tx pgx.Tx, recs []UsageRecord) error {
	n := len(recs)
	var (
		ids        = make([][16]byte, n)
		requestIDs = make([]string, n)
		keyIDs     = make([]*int64, n)
		models     = make([]string, n)
		backends   = make([]string, n)
		statuses   = make([]int32, n)
		streams    = make([]bool, n)
		cached     = make([]bool, n)
		reported   = make([]bool, n)
		prompts    = make([]int32, n)
		completes  = make([]int32, n)
		durations  = make([]int64, n)
		ttfts      = make([]*int64, n)
		times      = make([]time.Time, n)
	)
	for i, r := range recs {
		ids[i], requestIDs[i], keyIDs[i] = r.EventID, r.RequestID, r.KeyID
		models[i], backends[i], statuses[i] = r.Model, r.Backend, int32(r.Status)
		streams[i], cached[i], reported[i] = r.Stream, r.Cached, r.UsageReported
		prompts[i], completes[i] = int32(r.PromptTokens), int32(r.CompletionTokens)
		durations[i], times[i] = r.Duration.Milliseconds(), r.Time
		if r.TTFT > 0 {
			v := r.TTFT.Milliseconds()
			ttfts[i] = &v
		}
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO usage_records (event_id, request_id, key_id, model, backend, status, stream, cached,
			usage_reported, prompt_tokens, completion_tokens, duration_ms, ttft_ms, created_at)
		SELECT * FROM unnest($1::uuid[], $2::text[], $3::bigint[], $4::text[], $5::text[], $6::int[],
			$7::bool[], $8::bool[], $9::bool[], $10::int[], $11::int[], $12::int[], $13::int[], $14::timestamptz[])
		ON CONFLICT (event_id) DO NOTHING`,
		ids, requestIDs, keyIDs, models, backends, statuses, streams, cached, reported,
		prompts, completes, durations, ttfts, times)
	if err != nil || !s.outbox {
		return err
	}
	subjects := make([]string, n)
	payloads := make([]string, n)
	for i, r := range recs {
		b, err := json.Marshal(usageEvent(r))
		if err != nil {
			return err
		}
		subjects[i], payloads[i] = events.SubjectUsage, string(b)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO outbox (event_id, subject, payload)
		SELECT e, s, p::jsonb FROM unnest($1::uuid[], $2::text[], $3::text[]) AS t(e, s, p)
		ON CONFLICT (event_id) DO NOTHING`, ids, subjects, payloads)
	return err
}

func usageEvent(r UsageRecord) events.Usage {
	e := events.Usage{
		EventID: events.FormatID(r.EventID), Time: r.Time, RequestID: r.RequestID,
		Model: r.Model, Backend: r.Backend, Status: r.Status, Stream: r.Stream, Cached: r.Cached,
		UsageReported: r.UsageReported, PromptTokens: r.PromptTokens, CompletionTokens: r.CompletionTokens,
		DurationMS: r.Duration.Milliseconds(), TTFTMS: r.TTFT.Milliseconds(),
	}
	if r.KeyID != nil {
		e.KeyID = *r.KeyID
	}
	return e
}
