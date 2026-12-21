# Switchyard design

Switchyard is an OpenAI-compatible gateway that sits between applications and
LLM inference servers. Applications talk to one endpoint with one API key;
Switchyard decides which backend serves each request, enforces limits, records
usage, and makes the whole thing observable.

This document explains what it does, how, and why each choice was made, including
the options that were rejected.

## 1. Problem

A team that runs language models ends up with several inference servers: a local
engine on a workstation (here, [`qk`](https://github.com/dimaland1/qk), a Rust
engine with an OpenAI-compatible API), a llama.cpp server, Ollama, and one or two
cloud providers. Each application then has to know every URL, hold every
credential, retry on its own, and nobody can say who used how many tokens.

A gateway gives one place for:

- **routing**: the client asks for a model name; the gateway knows which backends
  can serve it and in which order to try them;
- **resilience**: health checks, timeouts, fallback to the next backend;
- **control**: per-client API keys, request rate limits, daily token quotas;
- **accounting**: every request produces a usage record and an event;
- **visibility**: logs, metrics and traces that explain latency and failures.

## 2. Components

```
            ┌───────────────────────── switchyard (gateway) ─────────────────────────┐
 client ──► │ middleware: request id, recover, log, auth, rate limit, quota          │
  HTTP      │      │                                                                 │
            │      ▼                                                                 │
            │ /v1/chat/completions ─► cache ─► router ─► backend A (qk)              │
            │                                     │  └──► backend B (llama.cpp)      │
            │                                     │       (fallback, health)         │
            │      usage writer (batched) ──► PostgreSQL: usage_records + outbox     │
            │      outbox relay ────────────► NATS JetStream (switchyard.usage, .audit)│
            └────────────────────────────────────────────────────────────────────────┘
                                                              │
                         usage-consumer (separate process) ◄──┘
                         idempotent aggregation into usage_daily
```

| Process | Role |
|---|---|
| `switchyard serve` | The gateway. Stateless apart from in-memory caches and counters. |
| `switchyard migrate`, `switchyard keys ...` | Admin commands: schema migrations, API key management. |
| `usage-consumer` | Reads usage events from JetStream and maintains daily aggregates. |
| `mockllm` | A fake OpenAI-compatible server with controlled latency and token rate, used by tests and the load test. |
| `loadgen` | A small load generator that reports throughput and latency percentiles. |

## 3. Request path

1. **Request id.** Taken from `X-Request-Id` if the client sent a sane one,
   otherwise generated. Returned in the response and attached to every log line.
2. **Auth.** `Authorization: Bearer sk-sy-...`. The key is hashed with SHA-256 and
   looked up. Only the hash is stored, like a password, but SHA-256 is enough here
   because keys are 32 random bytes, not human-chosen: there is nothing to brute
   force. Lookups are cached in memory for 30 s, so a revocation takes effect within
   30 s. That bound is a deliberate trade-off against one database round trip per
   request.
3. **Rate limit.** A token bucket per key, in memory (`rpm` requests per minute,
   burst equal to the per-minute limit). Rejections return HTTP 429 with
   `Retry-After`, in the OpenAI error format so client libraries handle them.
4. **Quota.** A daily token budget per key. The counter lives in memory and is
   seeded from PostgreSQL the first time a key is seen each day. The check happens
   before the request (is the key already over budget?) and the counter is
   incremented after the response, when the real token count is known. A single
   request can therefore overshoot the budget by its own size; the next one is
   refused. Reserving tokens up front would need a guess of the completion length,
   which is worse.
5. **Cache.** Only for non-streaming requests with `temperature: 0` (or a request
   that sets `X-Switchyard-Cache: force`). Key: SHA-256 of the model and the
   canonical request body. In-memory LRU with a TTL. `Cache-Control: no-cache`
   skips it. Response header `X-Switchyard-Cache: hit|miss|bypass`.
6. **Routing.** The public model name maps to an ordered list of targets
   (backend + upstream model name). Unhealthy backends move to the end of the
   list: they are tried only after every healthy one has failed, since a backend
   marked down may have recovered since the last probe (better a probable error
   than a certain one).
7. **Proxying.** The body is decoded as `map[string]json.RawMessage`, only `model`
   (and `stream_options` for streaming) are rewritten, and the rest goes upstream
   untouched. Tools, `tool_choice`, `response_format` and any vendor field pass
   through without the gateway having to know about them.
8. **Fallback.** If a backend fails *before any byte has been sent to the client*
   (connection refused, timeout before headers, HTTP 429 or 5xx), the next target
   is tried. Once a streamed response has started, the gateway cannot switch
   backends without the client seeing two different answers spliced together, so
   it sends an SSE error event and closes the stream. HTTP 4xx other than 429 are
   client errors and are returned as is, without fallback.
9. **Usage.** Token counts come from the upstream `usage` object. For streams the
   gateway sets `stream_options.include_usage = true` upstream, reads the final
   usage chunk, and removes that chunk from what the client receives if the client
   did not ask for it (some clients index `choices[0]` on every chunk). If a
   backend reports no usage, the record is flagged `usage_reported = false` rather
   than inventing numbers.

## 4. Streaming

Server-sent events are relayed event by event: read upstream lines until a blank
line, inspect the `data:` payload, write the event, flush. There is no buffering
of the whole response, so time to first token at the client is the upstream time
plus the gateway overhead.

Three timeouts protect the gateway, each per backend:

- `connect_timeout`: TCP and TLS setup;
- `first_byte_timeout`: until the upstream response headers arrive (models can
  spend seconds on prompt processing; this is where a stuck backend is detected);
- `idle_timeout`: maximum silence between two stream chunks once streaming.

A total `request_timeout` bounds everything. If the client disconnects, its
context is cancelled and the upstream request is cancelled with it, so the
backend stops generating tokens nobody will read.

## 5. Health checks

Two signals, combined:

- **active**: every `interval`, `GET {base_url}/models` (every OpenAI-compatible
  server has it). `unhealthy_threshold` consecutive failures mark the backend down,
  one success marks it up;
- **passive**: connection errors and 5xx on real traffic count as failures too, so
  a backend that dies between two probes is skipped after a few requests instead
  of waiting for the next probe.

State is exported as the `switchyard_backend_up` gauge.

## 6. Concurrency limits per backend

Local engines often serve one request at a time (qk does; llama.cpp has a fixed
number of slots). Sending them more only builds a queue inside the engine,
where the gateway can neither see it nor route around it. So each backend can
declare `max_concurrent`, enforced with a semaphore in the gateway:

1. targets are tried in plan order, skipping those with no free slot, so an
   overflow request goes to the next backend of its model (qk busy, llama.cpp
   takes it);
2. if every target was busy (or the free ones failed), the request waits for a
   slot on the first busy target, up to `queue_timeout`;
3. after that it gets HTTP 503 `backend_busy` with `Retry-After`.

A slot is held for the whole response, streams included. The in-flight count
per backend is exported as `switchyard_backend_in_flight`.

## 7. Storage

PostgreSQL holds API keys, usage records, the outbox and the daily aggregates.
Migrations are plain SQL files embedded in the binary and applied in order by a
small migrator (`schema_migrations` table, one transaction per file, an advisory
lock so two instances starting together do not race). A library such as
golang-migrate would work too; a 60-line migrator is easier to read and has no
surprises.

Usage records are not written on the request path. The handler pushes a record
into a bounded channel (10,000 by default); two writer goroutines take batches
of up to 500 records (or whatever arrived within a second) and insert each
batch with one statement per table: every column travels as an array and
`unnest` turns the arrays back into rows. A failed batch is retried with
backoff; `ON CONFLICT (event_id) DO NOTHING` makes the retry safe. If the
channel is full the record is dropped and `switchyard_usage_dropped_total` goes
up: losing accounting under extreme load is preferable to blocking user
requests.

That ceiling was measured, not assumed (see
[docs/benchmarks.md](docs/benchmarks.md)). The first version inserted one row
per record and topped out near 5,000 records/s: at 40,000 req/s it dropped 88 %
of records. The array insert raised it to about 12,000 records/s with the
default settings on the test machine. Real LLM traffic is orders of magnitude
below either figure; at 169 req/s nothing was dropped. `usage.writers` and
`usage.batch_size` raise the ceiling further at the cost of more database load.

Without a database URL, Switchyard runs in "static" mode: API keys come from the
config file, and usage only goes to logs and metrics. This keeps the quick start
to one binary and one backend.

## 8. Events: outbox and idempotent consumer

Usage and audit events go to NATS JetStream, consumed by `usage-consumer`.

**Why an outbox.** Writing to PostgreSQL and publishing to NATS are two systems;
doing both from the handler can leave one without the other (crash between the
two, NATS down). Instead the usage writer inserts the usage record *and* an
`outbox` row in the same transaction. A relay goroutine reads unpublished outbox
rows (`FOR UPDATE SKIP LOCKED`, so several gateway instances can share the work),
publishes the batch asynchronously, waits for JetStream's acks, and marks the
acknowledged rows published. If NATS is down, rows wait; nothing is
lost, and the outbox backlog is a metric.

**Delivery is at least once.** The relay can publish a row and crash before
marking it. Two layers make duplicates harmless:

1. each message carries `Nats-Msg-Id = event id`; JetStream drops a second
   publish with the same id inside its duplicate window (2 minutes);
2. the consumer inserts the event id into `processed_events` in the same
   transaction as the aggregate update; a conflict on that primary key means the
   event was already applied and the message is just acknowledged.

**Retries.** The consumer uses a durable pull consumer with explicit acks.
A failed database write is `Nak`ed with a growing delay (1 s, 2 s, 4 s...,
capped at 30 s). On the fifth delivery, or at once for a message that cannot
be decoded, the message is copied to a dead-letter subject
(`switchyard.dlq.usage` or `switchyard.dlq.audit`, with the error and the
attempt count in headers) and terminated, so one poison message cannot block
the stream. If even the dead-letter publish fails, the message is left for
redelivery rather than dropped.

**Audit events.** Creating or revoking a key writes a `key.created` /
`key.revoked` event to the outbox in the same transaction as the key change.
The consumer stores them in `audit_log`.

**NATS down.** The gateway starts and serves even if NATS is unreachable:
events accumulate in the outbox (`switchyard_outbox_backlog`) and are
published when the connection comes back. An integration test covers it: five
requests with NATS unreachable leave five rows waiting; a gateway started
with NATS then publishes them and the consumer aggregates all five.

**Why NATS JetStream rather than Kafka/Redpanda.** One small binary, persistent
streams, per-message acks and server-side deduplication are all that this load
needs. Kafka gives partitioned ordering and huge throughput, at the cost of a much
heavier deployment; the consumer code would look the same (consume, apply
idempotently, commit). Choosing the lighter tool and knowing what would justify
the heavier one is the point.

## 9. Observability

- **Logs**: `log/slog` JSON, one line per request with request id, key name,
  model, backend, status, duration, time to first token, tokens.
- **Metrics** (Prometheus, `/metrics`): request count and duration by model,
  backend and status; time to first token; tokens by model and kind; backend up;
  fallbacks; cache hits; rate-limit and quota rejections; usage writer queue and
  drops; outbox backlog.
- **Traces** (OpenTelemetry, OTLP over HTTP): one server span per request, one
  child span per backend attempt, so a fallback is visible as two attempts. The
  W3C `traceparent` header is propagated upstream. With no OTLP endpoint
  configured, the tracer is a no-op.
- **Dashboard**: a Grafana dashboard JSON, provisioned automatically in the
  compose stack.

## 10. Shutdown

On SIGINT/SIGTERM: stop accepting connections, let in-flight requests (streams
included) finish within `shutdown_timeout`, then drain the usage writer, stop the
outbox relay, close NATS and the database pool. Kubernetes and Docker both send
SIGTERM and wait before SIGKILL; this is what lets a rolling deploy finish the
requests in flight instead of cutting them.

## 11. Testing

- **Unit tests**: request rewriting, SSE parsing, router order and fallback rules,
  token bucket, cache, quota arithmetic.
- **In-process integration tests**: the real HTTP server against `mockllm`
  started with `httptest`, covering streaming, tool calls, fallback and timeouts.
  These run everywhere, including CI, without Docker.
- **Stack tests** (`-tags=integration`): against the docker compose stack
  (PostgreSQL, NATS): migrations, key lifecycle, usage records, outbox to consumer
  to aggregates, duplicate delivery.
- **Load test**: `loadgen` against the gateway in front of `mockllm` with a fixed
  simulated latency. This measures the overhead the gateway adds, not model speed.

## 12. What is deliberately left out

- **Multi-instance quotas.** Rate-limit buckets and quota counters are per
  process. Running several gateways would need a shared store (Redis, or the
  aggregates in PostgreSQL with a short lag). The interface is small so that
  swap is contained.
- **Request body limits beyond a fixed maximum** (4 MiB), and no prompt
  inspection or filtering.
- **Provider-specific APIs** (Anthropic's native format, embeddings, audio).
  Backends must speak the OpenAI chat completions API.
