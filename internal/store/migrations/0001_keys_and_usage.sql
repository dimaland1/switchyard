CREATE TABLE api_keys (
    id                BIGSERIAL PRIMARY KEY,
    name              TEXT        NOT NULL UNIQUE,
    -- First characters of the key, to recognise it in listings.
    prefix            TEXT        NOT NULL,
    -- SHA-256 of the full key. The key itself is never stored.
    key_hash          BYTEA       NOT NULL UNIQUE,
    rpm_limit         INTEGER     NOT NULL CHECK (rpm_limit >= 0),
    -- 0 means no daily limit.
    daily_token_quota BIGINT      NOT NULL CHECK (daily_token_quota >= 0),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at        TIMESTAMPTZ
);

CREATE TABLE usage_records (
    id                BIGSERIAL PRIMARY KEY,
    event_id          UUID        NOT NULL UNIQUE,
    request_id        TEXT        NOT NULL,
    key_id            BIGINT      REFERENCES api_keys (id),
    model             TEXT        NOT NULL,
    backend           TEXT        NOT NULL,
    status            INTEGER     NOT NULL,
    stream            BOOLEAN     NOT NULL,
    cached            BOOLEAN     NOT NULL,
    -- false when the backend sent no usage object: tokens are then 0, not guessed.
    usage_reported    BOOLEAN     NOT NULL,
    prompt_tokens     INTEGER     NOT NULL,
    completion_tokens INTEGER     NOT NULL,
    duration_ms       INTEGER     NOT NULL,
    ttft_ms           INTEGER,
    created_at        TIMESTAMPTZ NOT NULL
);

-- Serves the daily quota query: tokens of one key since midnight.
CREATE INDEX usage_records_key_time ON usage_records (key_id, created_at);
