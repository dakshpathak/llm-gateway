# llm-gateway

An OpenAI-compatible gateway in Go that sits between your apps and several LLM providers (Groq, OpenRouter, a local Ollama, or any OpenAI-compatible API). Apps call one endpoint with a model alias such as `fast`. The gateway picks a healthy provider, rewrites the model name for it, and keeps traffic flowing when a provider fails or rate-limits.

Standard library only: no third-party Go modules.

```
client ──> auth (constant-time key check) ──> token-bucket rate limit per client
       ──> cache (temperature 0, non-streamed only; LRU + TTL)
       ──> providers in order, skipping any with an open circuit breaker
              429 / 5xx / timeout / connect error ──> mark failure, try the next provider
              streamed response ──> fallback allowed only before the first byte reaches the client
       ──> /metrics (Prometheus), /healthz, /readyz (503 when every provider is cooling down)
```

## Measured

On a 2-core machine, against a mock upstream with a fixed 50 ms latency, 50 concurrent clients:

| Scenario | Requests | Throughput | p50 | p95 | p99 | Client errors |
|---|---|---|---|---|---|---|
| Mock upstream called directly | 4,000 | 970 req/s | 51.2 ms | 52.7 ms | 54.1 ms | 0 |
| Through the gateway | 4,000 | 965 req/s | 51.4 ms | 53.4 ms | 56.1 ms | 0 |
| Primary returns 503 on every 3rd request, backup healthy | 3,000 | 932 req/s | 51.2 ms | 53.5 ms | 114 ms | **0** |
| Cache hits (temperature 0) | 20,000 | 38,655 req/s | 0.87 ms | 3.3 ms | 5.4 ms | 0 |

- The gateway adds about 0.2 ms at the median and under 1 ms at p95.
- With the flaky primary, 100 requests hit a 503 and were retried on the backup. The breaker then opened and skipped the primary 2,880 times, so no client saw an error. The cost shows in p99: those 100 requests paid for two upstream calls.

Reproduce with `make mock`, `make run` and `make bench` (see `cmd/mockllm` and `cmd/loadtest`).

## Behaviour

| Upstream answer | Gateway does |
|---|---|
| 2xx | returns it, closes the breaker, caches it if deterministic |
| 4xx other than 429 | returns it unchanged. The request is wrong, and another provider would reject it too |
| 429 with `Retry-After` | opens the breaker for at least that long, then tries the next provider |
| 5xx, timeout, connection error | counts a failure (opens after `breaker_threshold` in a row), then tries the next provider |
| every provider failed | 502. If every breaker is open: 503, and `/readyz` reports not ready |

After the cooldown, a half-open breaker lets exactly one probe request through. Success closes it; failure reopens it.

## Configuration

`config.example.json` holds no secrets. Each provider names the environment variable that holds its key, and client keys come from `GATEWAY_CLIENT_KEYS` (comma-separated; leave it empty to disable auth locally).

```bash
export GROQ_API_KEY=... OPENROUTER_API_KEY=... GATEWAY_CLIENT_KEYS=dev-key-1
go run ./cmd/gateway -config config.example.json

curl localhost:8080/v1/chat/completions -H 'Authorization: Bearer dev-key-1' \
  -d '{"model":"fast","messages":[{"role":"user","content":"Say hi"}]}'
```

Any OpenAI SDK works by pointing `base_url` at `http://localhost:8080/v1`.

## Metrics

`gateway_requests_total{status}`, `gateway_upstream_attempts_total{provider,outcome}`, `gateway_request_seconds{provider}` (histogram), `gateway_breaker_open{provider}`, `gateway_cache_total{result}`, `gateway_rate_limited_total`.

## Tests

`make test` runs `go vet` and the tests with the race detector. The tests start fake OpenAI-compatible upstreams with `httptest` and cover:

- model rewriting and per-provider keys
- fallback on 500/503/429
- `Retry-After` handling
- breaker threshold and half-open recovery
- timeout fallback
- all providers down, and 4xx pass-through
- unknown model, auth, per-client rate limits
- caching only deterministic requests
- streaming pass-through with fallback before the first byte
- the Prometheus output

Coverage: gateway 83%, breaker 86%, cache 84%, rate limiter 100%.

## Deploy

- `Dockerfile`: static binary on distroless, runs as non-root.
- `deploy/k8s/gateway.yaml`: Deployment with readiness on `/readyz`, liveness on `/healthz`, Prometheus scrape annotations, a 40 s grace period so streams can drain, plus a Service and a CPU-based HPA. **Status:** the manifests parse but have not been applied to a cluster yet.

## Next

- Terraform for AWS (ECS Fargate behind an ALB).
- Shared rate-limit and cache state in Redis, so several replicas enforce one limit.
- Token-based budgets per client, using the `usage` field providers return.

License: MIT
