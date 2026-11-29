# pingboard

A small uptime checker written in Go, standard library only. It is one binary with two modes:

- **`pingboard check`** runs every HTTP/TCP target once and exits `0` if all pass, `1` if any fail, `2` if the config is bad. You can use it as a post-deploy gate in CI or a shell script.
- **`pingboard serve`** checks targets continuously and serves a status page, a JSON API, Prometheus metrics, and signed webhook alerts when a target changes state.

```
$ pingboard check -config examples/local.json
TARGET        RESULT  LATENCY  DETAIL
self-health   ok      2ms      HTTP 200
missing-page  FAIL    1ms      status 404 not in 200-299
closed-port   FAIL    0s       connect: connection refused

1/3 passed
```

(The output above uses the local example config. Nothing in this repo has monitored a real production system.)

## Quick start

```bash
go run ./cmd/pingboard serve -config examples/local.json   # http://127.0.0.1:8090
go run ./cmd/pingboard check -config examples/local.json -json
go run ./cmd/pingboard validate -config examples/production.example.json
```

`examples/local.json` points pingboard at itself, plus a missing page and a closed port, so you see both states without any network access.

## Config

```json
{
  "listen": "0.0.0.0:8080",
  "concurrency": 8,
  "history": 120,
  "webhook": { "url": "https://hooks.example.com/pingboard", "secret_env": "PINGBOARD_WEBHOOK_SECRET" },
  "targets": [
    { "name": "api", "url": "https://api.example.com/healthz", "interval": "15s", "timeout": "3s",
      "expect_status": "200-299", "body_contains": "\"status\":\"ok\"", "fail_after": 3, "recover_after": 2 },
    { "name": "postgres", "kind": "tcp", "addr": "db.internal:5432", "interval": "10s", "timeout": "2s" }
  ]
}
```

| field | default | notes |
|---|---|---|
| `kind` | `http` | `http` or `tcp` |
| `method` | `GET` | only `GET`/`HEAD`; a probe should never change state on the server |
| `interval` / `timeout` | `30s` / `5s` | interval ≥ 1s, timeout must be shorter than interval |
| `expect_status` | `200-299` | ranges and codes, e.g. `200-204,304` |
| `body_contains` | none | substring match within the first 64 KiB |
| `fail_after` / `recover_after` | `2` / `1` | consecutive results needed to go DOWN / UP |

## Endpoints (`serve`)

| path | |
|---|---|
| `/` | status page: auto-refresh, light/dark, works at phone width, strict CSP, no JavaScript |
| `/api/status`, `/api/targets/{name}` | JSON; the detail view includes recent results |
| `/metrics` | Prometheus text format: `pingboard_up`, `_checks_total`, `_check_failures_total`, `_transitions_total`, `_last_latency_seconds`, webhook counters |
| `/healthz` | liveness |

## Design decisions

- **Stdlib only.** No dependencies besides Go itself. The Prometheus output is written by hand (it is a plain text format), and config is JSON so no YAML library is needed. Unknown config fields cause an error, so a typo like `"intervall"` fails instead of silently using the default.
- **Flap damping in a small state machine.** A target starts as `unknown`. It turns `down` only after `fail_after` consecutive failures and back `up` only after `recover_after` consecutive successes. Alerts fire on transitions, not on every failed check.
- **Scheduling.** Each target gets a stable start offset (FNV hash of its name modulo its interval), so 50 targets on `30s` don't all fire in the same millisecond, and restarts keep the same spread. Checks run at a fixed rate. A target never overlaps with itself. If a check overruns, the missed ticks are skipped instead of firing in a burst. A shared semaphore caps concurrency across all targets.
- **Honest probes.** Redirects are not followed (a 302 to a login page is not "up" unless you say `expect_status: "302"`). Keep-alives are off so every check measures a fresh connection. Errors are short, stable messages (`timeout`, `dns: no such host`, `connect: connection refused`) so they work in alerts and on the page.
- **Latency stats exclude failures.** p50/p95 use nearest-rank over successful checks only, so a timeout doesn't show up as a "slow" request. Uptime counts every result in the kept history.
- **Alerting never blocks monitoring.** Webhook delivery runs on its own goroutine with a bounded queue. When the queue is full, events are dropped and counted in `pingboard_webhook_dropped_total`. Retries use exponential backoff on network errors, 429, and 5xx, but not on other 4xx. Every attempt carries the same `X-Pingboard-Event-Id` so receivers can deduplicate. With `secret_env` set, the body is signed: `X-Pingboard-Signature: sha256=<hmac>`. The secret is read from an environment variable and never stored in the config file.
- **Clean shutdown.** SIGINT/SIGTERM stops the scheduler, waits for in-flight checks, and shuts the HTTP server down. A check that shutdown cuts short is not recorded as a failure.

## How it was tested

`go test -race ./...` runs 37 test functions (79 with subtests) across 7 packages:

- **Scheduler timing with `testing/synctest`** (Go 1.25+). Tests run on a virtual clock, so "100 seconds of checks" finishes instantly and produces the same result every run. They assert exact 10 s gaps at a fixed rate, 6 s gaps when a 5 s check overruns a 2 s interval (skip, no burst), no self-overlap, a concurrency cap of exactly 3, and that a check cut short by shutdown is not recorded.
- **Probes against real local servers** (`httptest`, a TCP listener): status sets, body match, the 64 KiB body cap, redirects not followed, timeouts, refused connections, DNS failure (`.invalid`), and parent-context cancellation.
- **State machine:** a 13-step failure/success sequence with expected states and transitions, ring-buffer wrap order, uptime and quantile math, and concurrent writers under `-race`.
- **Webhook:** signature checked against the RFC 4231 HMAC-SHA256 test vector; retry on 503→429→200 with one stable event id; no retry on 400; gives up after 4 attempts; a full queue drops events instead of blocking.
- **HTTP layer:** HTML escaping of error text, CSP header, 404/405, and a check that every metric sample line belongs to a declared `# TYPE`.
- **CLI end to end:** exit codes 0/1/2, `-json`, `-target`, and a real `serve` run that sees a target go DOWN, receives the webhook, reads `/metrics`, and shuts down cleanly.
- **Fuzzing:** `FuzzParseStatusSet` (about 2M executions locally, 30 s in CI). Anything the parser accepts must be valid, ordered ranges.
- **Mutation check:** 14 deliberate bugs (off-by-one thresholds, a removed streak reset, counting failed latencies, burst catch-up, a leaked semaphore slot, recording cancelled checks, following redirects, an unbounded body read, no 429 retry, an HMAC without the body, backwards ranges, unknown config fields, missing label escaping, a wrong exit code). Each was applied, the tests were run, and the code was restored. The first pass caught 13. The signature test was comparing `Sign` with itself, so the known-vector test was added, and then all 14 were caught.

CI (GitHub Actions) runs gofmt, vet, race tests, a 30 s fuzz, the build, and a smoke test where `check` runs against a live `serve`. It runs on Go 1.25 and 1.27.

## Limits

- **Not run against real production services.** All test traffic is local. The production example uses `example.com` placeholders.
- **The status page was not checked visually in a browser during this build.** Its HTML is covered by handler tests (content, escaping, CSP), but the layout at phone width has not been looked at yet.
- State lives in memory: a restart resets history and counters, and there is no persistence or multi-instance coordination. One pingboard watching from one place cannot tell "the target is down" from "my network is down".
- There is no TLS certificate-expiry check, no ICMP, no auth headers on probes, and no config hot reload.
- The status page is unauthenticated. It listens on `127.0.0.1` by default, so put it behind your own proxy or auth if you expose it.
- Webhook delivery is at-least-once while the process is running. The queue is in memory, so events still queued are lost on shutdown.
