# Switchyard

An OpenAI-compatible gateway for LLM inference servers, written in Go.

Applications send standard chat completion requests to Switchyard. Switchyard
forwards them to the inference server that serves the requested model (a local
engine such as [qk](https://github.com/dimaland1/qk), llama.cpp or Ollama, or a
cloud provider), streams the answer back, and records what happened.

The design and every trade-off are explained in [DESIGN.md](DESIGN.md); the
phases and their completion criteria are in [ROADMAP.md](ROADMAP.md).

## Status

| Phase | Content | State |
|---|---|---|
| 1 | Proxy to one backend: streaming, tool calls, timeouts, graceful shutdown, tests, CI | done |
| 2 | Several backends: routing, health checks, fallback, concurrency limits, cache, metrics | done |
| 3 | API keys, rate limits, quotas, usage in PostgreSQL, docker compose | done |
| 4 | Usage and audit events: outbox, NATS JetStream, idempotent consumer | done |
| 5 | OpenTelemetry traces, Prometheus, Grafana dashboard, Jaeger | done |
| 6 | Load test with measured numbers | done |

## What it does today

- `POST /v1/chat/completions`, with or without `stream: true` (server-sent
  events relayed chunk by chunk, flushed as they arrive).
- The request body is forwarded as is, except `model`, which is replaced by the
  backend's own model name. Tools, `tool_choice` and any field the gateway does
  not know pass through untouched, and tool calls come back unchanged.
- Token usage is read from each response. On streams, the gateway asks the
  backend for a final usage chunk and hides it from clients that did not ask
  for it.
- Timeouts per backend: connection, first byte, silence between two stream
  chunks, and total. A client that disconnects cancels the upstream request, so
  the backend stops generating.
- Errors in the OpenAI format: 404 `model_not_found`, 502
  `upstream_unavailable` / `upstream_error`, 504 `upstream_timeout`; a backend's
  own 4xx is returned unchanged. A failure in the middle of a stream ends it
  with an error event.
- Several backends per model, tried in order. A backend that refuses the
  connection, times out before answering, or returns 429 or 5xx is skipped and
  the next one is tried. Once a stream has started, there is no switching: the
  stream ends with an error event instead of splicing two answers.
- Health: each backend is probed (`GET /models`) every 10 s, and failures on
  real traffic count too. Unhealthy backends move to the end of the list.
- Concurrency limit per backend (`max_concurrent`). With qk, which serves one
  request at a time, a second request overflows to the next backend of its
  model, or waits for a slot up to `queue_timeout`, then gets 503 with
  `Retry-After`.
- Response cache for non-streamed requests with `temperature: 0` (or
  `X-Switchyard-Cache: force`), LRU with TTL, `Cache-Control: no-cache` to skip
  it. The `X-Switchyard-Cache` response header says hit, miss or bypass.
- Prometheus metrics on `/metrics` (or a separate `admin_listen` port):
  requests by model, backend and status, latency and time-to-first-token
  histograms, tokens, fallbacks, upstream errors by kind, cache results,
  backend up and in-flight gauges.
- API keys: `switchyard keys create|list|revoke`. Only a SHA-256 of each key
  is stored. Lookups are cached for 30 s, so a revoked key stops working within
  30 s. Without a database, keys can be declared in the config file (read from
  environment variables).
- Per-key rate limit (token bucket, requests per minute) and daily token
  quota (UTC day), both answered with 429 and `Retry-After` in the OpenAI error
  format (`rate_limit_exceeded`, `insufficient_quota`). The quota counter is
  reloaded from PostgreSQL after a restart.
- One usage record per proxied request in PostgreSQL (key, model, backend,
  status, tokens, duration, time to first token, cached or not), written in
  batches off the request path. If the database is slow the batch is retried;
  if the queue fills up, records are dropped and counted rather than slowing
  requests down.
- Usage and audit events (key created, key revoked) go to NATS JetStream
  through a transactional outbox: the event row is written in the same
  transaction as the usage record or the key change, and a relay publishes it
  with its event id as `Nats-Msg-Id`, so JetStream drops a re-publish.
  If NATS is down, events wait in the outbox and the gateway keeps serving.
- `usage-consumer`, a separate process, reads the events with a durable pull
  consumer and keeps daily aggregates per key, model and backend. Each event id
  is recorded in the same transaction as its effect, so a redelivered event
  counts once. Failures are retried with a growing delay; after five attempts,
  or for a message that does not decode, it goes to a dead-letter subject.
- SQL migrations embedded in the binary (`switchyard migrate`, or on start),
  serialized with a PostgreSQL advisory lock.
- OpenTelemetry traces (OTLP/HTTP): one server span per request, joined to
  the caller's trace if it sent `traceparent`, and one child span per backend
  attempt, so a fallback shows as a failed attempt followed by a successful
  one. The trace context is forwarded to the backend.
- A Grafana dashboard ([`deploy/grafana/dashboards/switchyard.json`](deploy/grafana/dashboards/switchyard.json)),
  provisioned in the compose stack with Prometheus and Jaeger: traffic,
  errors, latency and time-to-first-token percentiles, tokens, cache hit
  ratio, rejections, backend health and in-flight requests, fallbacks, usage
  writer, outbox backlog, consumer outcomes.
- `GET /v1/models`, `GET /healthz` (liveness), `GET /readyz` (at least one
  backend healthy).
- One JSON log line per request: request id, model, backend, status, duration,
  time to first token, tokens.
- Graceful shutdown on SIGINT/SIGTERM: in-flight requests, streams included,
  are allowed to finish.

## Quick start

Requirements: Go 1.26 or later.

```sh
# a fake OpenAI-compatible backend on :9000
go run ./cmd/mockllm -listen :9000 -token-delay 50ms

# the gateway on :4000, in another terminal
cat > switchyard.yaml <<'EOF'
backends:
  - name: mock
    base_url: http://127.0.0.1:9000/v1
models:
  - name: chat
    targets:
      - {backend: mock, model: mock-model}
EOF
go run ./cmd/switchyard serve -config switchyard.yaml

# a streamed completion
curl -N localhost:4000/v1/chat/completions \
  -d '{"model":"chat","stream":true,"messages":[{"role":"user","content":"hi"}]}'
```

To put it in front of real engines, start from
[`switchyard.example.yaml`](switchyard.example.yaml) (qk, llama.cpp, Ollama).

### The whole stack with docker compose

Two fake backends, PostgreSQL, NATS JetStream, the gateway and the usage
consumer (configuration in
[`deploy/switchyard.compose.yaml`](deploy/switchyard.compose.yaml)):

```sh
docker compose up -d --build
KEY=$(docker compose exec -T switchyard /usr/local/bin/switchyard keys create \
  -config /etc/switchyard/switchyard.yaml -name demo)
curl localhost:4000/v1/chat/completions -H "Authorization: Bearer $KEY" \
  -d '{"model":"chat","messages":[{"role":"user","content":"hi"}]}'
docker compose exec postgres psql -U switchyard -c 'select * from usage_records'
docker compose exec postgres psql -U switchyard -c 'select * from usage_daily'
curl -s localhost:4001/metrics | grep ^switchyard_      # gateway
curl -s localhost:9100/metrics | grep ^switchyard_      # consumer
docker compose stop mock-a   # requests now go to mock-b
```

Grafana: http://localhost:3000 (anonymous read access, the Switchyard
dashboard is the home page). Jaeger: http://localhost:16686, service
`switchyard`. Prometheus: http://localhost:9090.

## Tests

```sh
go test -race ./...

# integration tests against PostgreSQL and NATS (each test creates its own
# database and resets the stream)
docker compose up -d postgres nats
SWITCHYARD_TEST_DATABASE_URL='postgres://switchyard:switchyard@localhost:5432/switchyard?sslmode=disable' \
SWITCHYARD_TEST_NATS_URL=nats://localhost:4222 \
  go test -tags=integration -race ./...
```

The tests start the gateway and `mockllm` in-process and cover: non-streaming
and streaming relay, tool calls in both modes, request id propagation, usage
chunk filtering, client errors passed through, upstream 5xx, a backend that is
down, first-byte timeout, idle timeout in a stream, a connection dropped in the
middle of a stream, a client disconnect cancelling the upstream generation;
fallback on connection refused, 429, 5xx and first-byte timeout (streamed and
not), no fallback on a 400 or once a stream has started, unhealthy backends
skipped, overflow to the next backend when one is busy, queueing then 503 when
all are busy, cache hits and bypasses, metric values, and a graceful shutdown
that lets an in-flight stream finish; missing, invalid and rate-limited keys,
the daily quota, cached key lookups and revocation, the usage writer's
batching, retries and drops.

A tracing test checks that a request that falls back produces one server span
joined to the caller's trace and two attempt spans (the first marked as an
error), and that the backend receives a `traceparent` under the right span.

The integration tests run against a real PostgreSQL and NATS: concurrent
migrations apply once; a key's lifecycle (accepted, usage row with the right
token counts, revoked and refused); a quota that survives a gateway restart;
a usage batch with NULL columns, retried without duplicates; events from the
gateway to the daily aggregates; a duplicate delivery counted once (both
JetStream deduplication and the consumer's own check); a message that does not
decode sent to the dead-letter subject; and events kept in the outbox while
NATS is unreachable, then delivered.

CI (GitHub Actions) runs gofmt, go vet, golangci-lint, the unit tests and the
PostgreSQL and NATS integration tests with the race detector, and builds the
binaries and the Docker image.

## Measured numbers

`scripts/loadtest.sh` runs the same load straight against `mockllm` and then
through the gateway, so the difference is the gateway's own cost. Everything
ran on one machine (Ryzen 5 7600, 32 GB, Windows 11; PostgreSQL and NATS in
Docker), load generator included, on 2026-12-21. Full table, setup and caveats
in [docs/benchmarks.md](docs/benchmarks.md).

| | direct to backend | through Switchyard |
|---|---|---|
| mean time per request, 1 worker, instant backend | 0.06 ms | 0.17 ms |
| throughput, 64 workers, instant backend | 83,679 req/s | 41,693 req/s |
| p99 latency, 64 workers, instant backend | 3.29 ms | 4.86 ms |
| same, with key checks, usage records and events | | 38,398 req/s, p99 5.70 ms |
| time to first chunk p50, 64 streams, backend with 50 ms to first token | 50.36 ms | 50.55 ms (50.57 ms with the full stack) |

The instant backend shows the gateway's ceiling; the paced backend shows what
a client of a real model sees: a fraction of a millisecond. The usage writer
has its own ceiling, about 12,000 records/s here; above it, records are dropped
and counted rather than slowing requests. The first load test found a lower
ceiling (about 5,000 records/s, 88 % dropped at 40,000 req/s), which is why
usage batches are now inserted with one statement per table.

## In front of qk

Switchyard is now being shaped around [qk](https://github.com/dimaland1/qk):
making an agent's requests reuse what qk has already read. The first step is
measurement. [docs/qk.md](docs/qk.md) records a real OpenCode session through
Switchyard and replays it against qk: cold, qk reads 287.7 s of prompts;
with its saved reads on disk, 37.8 s; from a new working folder, 163.3 s,
because the folder and the date sit early in OpenCode's instructions.

`record_dir` saves requests as received; `cmd/qkreplay` and `scripts/qk/`
replay them and report what qk read for each.

## Layout

```
cmd/switchyard     the gateway
cmd/usage-consumer reads events, maintains daily aggregates
cmd/mockllm        fake OpenAI-compatible backend for tests and load tests
cmd/loadgen        load generator: throughput, latency, time to first chunk
cmd/qkreplay       replays a recorded session, reports what qk read
internal/config    YAML configuration, defaults, validation
internal/openai    the parts of the OpenAI API the gateway reads or rewrites
internal/sse       server-sent events reader that keeps raw bytes for relaying
internal/backend   HTTP client for one backend: timeouts, health state, concurrency slots
internal/router    model name to backend targets, healthy ones first
internal/health    background probes
internal/cache     LRU response cache with TTL
internal/metrics   Prometheus collectors
internal/server    HTTP handlers, middleware, fallback, relaying
internal/auth      API keys: configuration keys, database keys with a lookup cache
internal/limits    per-key token bucket and daily token quota
internal/store     PostgreSQL: keys, usage records, embedded migrations
internal/usage     batched usage writer
internal/record    request recording (record_dir)
internal/replay    replay and measurement of recorded sessions
internal/events    event types, JetStream stream, outbox relay
internal/consumer  idempotent event handling, retries, dead letters
internal/telemetry OpenTelemetry setup
internal/app       wiring, listeners, graceful shutdown
deploy/            configuration for docker compose, Prometheus, Grafana
scripts/           load test; scripts/qk: record and replay sessions against qk
docs/              measured results
```

## Authorship

This project was imagined and directed by Jalal Azouzout, and coded with Claude Code.

## License

MIT
