# Load test results

Measured on 2026-12-21 with `scripts/loadtest.sh 20s`.

## Setup

- One machine: AMD Ryzen 5 7600 (6 cores, 12 threads), 32 GB, Windows 11 Home.
- Go 1.26.0. PostgreSQL 17 and NATS 2 (JetStream) in Docker Desktop 27.2.
- The load generator, the gateway and `mockllm` run natively on the same
  machine and talk over loopback. They compete for the same CPU, so the
  throughput ceilings below are lower bounds for the gateway, not its limit.
- Each run: 2 s of warm-up, then 20 s measured, a fixed number of workers each
  sending one request after another.
- Backends:
  - *instant*: `mockllm -tokens 16`, answers at once;
  - *paced*: `mockllm -tokens 32 -ttft 50ms -token-delay 10ms`, roughly a small
    model on a fast GPU.
- *direct* sends the load straight to `mockllm`; *gateway* sends it through
  Switchyard without database (no key check, logs at warn level); *gateway +
  keys, usage, events* uses a database key, records usage in PostgreSQL and
  publishes events to NATS through the outbox.
- Windows' clock advances in steps of about 0.5 ms, so single-worker
  percentiles below that read as 0.00 or 0.51. The mean (total time divided by
  requests) is not affected the same way.

## Results

| run | workers | requests | req/s | mean ms | p50 ms | p90 ms | p99 ms | first chunk p50 ms | first chunk p99 ms | failed |
|---|---|---|---|---|---|---|---|---|---|---|
| direct, instant backend | 1 | 313333 | 15666 | 0.06 | 0.00 | 0.51 | 0.52 | - | - | 0 |
| gateway, instant backend | 1 | 113674 | 5684 | 0.17 | 0.00 | 0.52 | 0.53 | - | - | 0 |
| direct, instant backend | 64 | 1675922 | 83679 | 0.76 | 0.54 | 1.78 | 3.29 | - | - | 0 |
| gateway, instant backend | 64 | 834601 | 41693 | 1.53 | 1.20 | 3.00 | 4.86 | - | - | 0 |
| gateway + keys, usage, events | 64 | 768602 | 38398 | 1.66 | 1.31 | 3.28 | 5.70 | - | - | 0 |
| direct, instant, stream | 64 | 414470 | 20713 | 3.06 | 1.86 | 7.39 | 10.69 | 1.78 | 10.43 | 0 |
| gateway, instant, stream | 64 | 236664 | 11828 | 5.37 | 4.86 | 9.39 | 14.42 | 4.26 | 13.73 | 0 |
| direct, paced, stream | 64 | 3456 | 170 | 369.63 | 369.48 | 371.04 | 374.15 | 50.36 | 51.53 | 0 |
| gateway, paced, stream | 64 | 3392 | 169 | 370.64 | 370.73 | 372.19 | 373.32 | 50.55 | 51.70 | 0 |
| gateway + keys, usage, events, paced, stream | 64 | 3392 | 169 | 370.99 | 371.23 | 372.27 | 373.19 | 50.57 | 51.79 | 0 |

usage records, instant backend run (includes warm-up): written 263543, dropped 580490
usage records, paced run (includes warm-up): written 3840, dropped 0
outbox backlog after both runs: 0

## What the numbers say

- **Per-request cost, one worker:** 0.06 ms mean direct, 0.17 ms through the
  gateway. The gateway adds about 0.11 ms per request, which includes the
  extra loopback hop.
- **64 workers, instant backend:** 83,679 req/s direct, 41,693 req/s through
  the gateway (p50 0.54 → 1.20 ms, p99 3.29 → 4.86 ms). With key checks, usage
  records and events: 38,398 req/s, p99 5.70 ms.
- **Streams, instant backend:** 20,713 → 11,828 streams/s. Every chunk is
  parsed (for usage) and flushed one by one.
- **Paced backend, the realistic case:** time to first chunk p50 50.36 ms direct,
  50.55 ms through the gateway, 50.57 ms with the full stack; total stream time
  369.6 → 370.6 ms. Against a model, the gateway's cost is a fraction of a
  millisecond.
- **Usage accounting has a ceiling.** At 38,398 req/s the usage writer (2 flush
  loops, batches of 500) wrote 263,543 records and dropped 580,490: about
  12,000 records/s on this machine. Drops are counted in
  `switchyard_usage_dropped_total` and never slow requests down. At 169 req/s
  (paced run) nothing was dropped and the outbox was empty after the run.

## Before the batch-insert change

The first run of the same script, with one `INSERT` per usage record, is kept
here because it is why the writer changed (commit "Write usage batches in one
statement per table..."). Usage records in that run: 102,816 written, 772,125
dropped.

| run | workers | requests | req/s | p50 ms | p90 ms | p99 ms | first chunk p50 ms | first chunk p99 ms | failed |
|---|---|---|---|---|---|---|---|---|---|
| direct, instant backend | 1 | 315692 | 15784 | 0.00 | 0.51 | 0.52 | - | - | 0 |
| gateway, instant backend | 1 | 114314 | 5715 | 0.00 | 0.52 | 0.53 | - | - | 0 |
| direct, instant backend | 64 | 1705322 | 85146 | 0.54 | 1.75 | 3.25 | - | - | 0 |
| gateway, instant backend | 64 | 837513 | 41843 | 1.21 | 2.98 | 4.85 | - | - | 0 |
| gateway + keys, usage, events | 64 | 797962 | 39864 | 1.28 | 3.14 | 5.20 | - | - | 0 |
| direct, instant, stream | 64 | 400035 | 19993 | 1.92 | 7.89 | 11.03 | 1.79 | 10.71 | 0 |
| gateway, instant, stream | 64 | 216667 | 10829 | 5.35 | 10.22 | 15.55 | 4.70 | 14.73 | 0 |
| direct, paced, stream | 64 | 3392 | 168 | 372.93 | 373.98 | 374.73 | 50.24 | 51.29 | 0 |
| gateway, paced, stream | 64 | 3392 | 169 | 372.22 | 374.19 | 376.01 | 50.70 | 52.85 | 0 |

full gateway after the run:
switchyard_outbox_backlog 0
switchyard_outbox_published_total 102817
switchyard_usage_dropped_total 772125
switchyard_usage_written_total 102816
