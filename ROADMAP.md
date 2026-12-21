# Roadmap

Each phase ends with something that runs and tests that pass. The "done when"
lines are checked before moving on.

Phases 1 to 6 were completed on 2026-12-21. Two plans changed on the way:
phase 2 gained per-backend concurrency limits (qk serves one request at a
time), and phase 6 found a bottleneck in the usage writer, fixed with batch
inserts (see docs/benchmarks.md).

## Phase 1: a working gateway with one backend

- `POST /v1/chat/completions`, non-streaming and streaming (SSE), body passed
  through except `model`; tool calls pass through untouched.
- `GET /v1/models`, `GET /healthz`.
- YAML configuration; one OpenAI-compatible backend (qk, llama.cpp, Ollama, ...).
- Timeouts (connect, first byte, idle between chunks, total), client disconnect
  cancels the upstream request, graceful shutdown.
- Structured JSON logs with request id.
- `mockllm`, a fake backend for tests.
- Unit and in-process integration tests, Dockerfile, GitHub Actions CI (vet,
  lint, test with race detector, build).

**Done when:** `go test -race ./...` passes, a streamed completion and a tool call
go through the gateway to `mockllm`, CI is green.

## Phase 2: several backends, routing, health, fallback, cache

- Several backends; public model names map to ordered targets.
- Active health checks and passive failure counting.
- Fallback on errors before the first byte; clean SSE error after.
- In-memory response cache for deterministic requests.
- Prometheus `/metrics`.

**Done when:** tests show fallback on connection refused, 5xx and first-byte
timeout, no fallback after streaming started, cache hit on a repeated request.

## Phase 3: API keys, rate limits, quotas, PostgreSQL

- Embedded SQL migrations, `switchyard migrate`.
- `switchyard keys create|list|revoke`; hashed keys; cached lookups.
- Token-bucket rate limit per key; daily token quota per key.
- Batched usage writer to PostgreSQL.
- docker compose with PostgreSQL; integration tests behind a build tag.

**Done when:** a revoked key is refused within the cache TTL, a key over its
rate limit gets 429 with `Retry-After`, usage rows match the token counts.

## Phase 4: events

- Transactional outbox and relay to NATS JetStream with message-id dedup.
- `usage-consumer`: durable pull consumer, idempotent aggregation into
  `usage_daily`, retries with backoff, dead-letter subject.

**Done when:** an integration test publishes the same event twice and the
aggregate counts it once; stopping NATS loses nothing (backlog drains on restart).

## Phase 5: observability

- OpenTelemetry traces (server span, one span per backend attempt, propagation).
- Full metric set, Grafana dashboard JSON provisioned in compose, Jaeger for traces.

**Done when:** a request through the compose stack appears in Jaeger with its
backend attempt spans, and the dashboard shows traffic.

## Phase 6: load test and numbers

- `loadgen`; measured gateway overhead against `mockllm` written into the README
  with the exact command and machine.

## Next

- Run it in front of qk and a llama.cpp server on the same machine and record
  real numbers (time to first token, fallback when qk is busy).
- Terraform for a small cloud deployment (one VM or a container service,
  managed PostgreSQL).
- Shared rate-limit and quota state for several gateway instances.
- Latency-aware routing (prefer the backend with the lowest recent time to
  first token).
- Faster usage accounting if ever needed: COPY into a staging table.
