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
| 2 | Several backends: routing, health checks, fallback, cache, metrics | planned |
| 3 | API keys, rate limits, quotas, usage in PostgreSQL | planned |
| 4 | Usage events: outbox, NATS JetStream, idempotent consumer | planned |
| 5 | OpenTelemetry traces, Grafana dashboard | planned |
| 6 | Load test with measured numbers | planned |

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
- `GET /v1/models`, `GET /healthz`.
- One JSON log line per request: request id, model, backend, status, duration,
  time to first token, tokens.
- Graceful shutdown on SIGINT/SIGTERM: in-flight requests, streams included,
  are allowed to finish.

## Quick start

Requirements: Go 1.23 or later.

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

With Docker:

```sh
docker build -t switchyard .
docker run -p 4000:4000 -v $PWD/switchyard.yaml:/etc/switchyard/switchyard.yaml switchyard
```

## Tests

```sh
go test -race ./...
```

The tests start the gateway and `mockllm` in-process and cover: non-streaming
and streaming relay, tool calls in both modes, request id propagation, usage
chunk filtering, client errors passed through, upstream 5xx, a backend that is
down, first-byte timeout, idle timeout in a stream, a connection dropped in the
middle of a stream, and a client disconnect cancelling the upstream generation.

CI (GitHub Actions) runs gofmt, go vet, golangci-lint, the tests with the race
detector, and builds the binaries and the Docker image.

## Layout

```
cmd/switchyard     the gateway
cmd/mockllm        fake OpenAI-compatible backend for tests and load tests
internal/config    YAML configuration, defaults, validation
internal/openai    the parts of the OpenAI API the gateway reads or rewrites
internal/sse       server-sent events reader that keeps raw bytes for relaying
internal/backend   HTTP client for one backend, timeouts, error classification
internal/router    model name to backend targets
internal/server    HTTP handlers, middleware, relaying
```

## Authorship

This project was imagined and directed by Jalal Azouzout, and coded with Claude Code.

## License

MIT
