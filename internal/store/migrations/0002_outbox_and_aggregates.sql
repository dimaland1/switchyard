-- Events waiting to be published to NATS. Rows are written in the same
-- transaction as the change they describe, and published by the relay.
CREATE TABLE outbox (
    id           BIGSERIAL PRIMARY KEY,
    event_id     UUID        NOT NULL UNIQUE,
    subject      TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);

-- The relay only ever looks for unpublished rows.
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- Written by the usage consumer: one row per day, key, model and backend.
CREATE TABLE usage_daily (
    day               DATE   NOT NULL,
    key_id            BIGINT NOT NULL, -- 0: request without a database key
    model             TEXT   NOT NULL,
    backend           TEXT   NOT NULL,
    requests          BIGINT NOT NULL,
    errors            BIGINT NOT NULL,
    cached            BIGINT NOT NULL,
    prompt_tokens     BIGINT NOT NULL,
    completion_tokens BIGINT NOT NULL,
    duration_ms_sum   BIGINT NOT NULL,
    PRIMARY KEY (day, key_id, model, backend)
);

-- Event ids the consumer has applied, to make redelivery harmless.
CREATE TABLE processed_events (
    event_id     UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Administrative events received by the consumer.
CREATE TABLE audit_log (
    event_id   UUID PRIMARY KEY,
    type       TEXT        NOT NULL,
    key_name   TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);
