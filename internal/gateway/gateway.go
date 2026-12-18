// Package gateway is an OpenAI-compatible reverse proxy in front of several LLM providers.
//
// For each POST /v1/chat/completions it authenticates the client, applies a per-client token bucket,
// serves deterministic requests (temperature 0, not streamed) from an LRU cache, and otherwise tries the
// configured providers in order, skipping any whose circuit breaker is open. A provider that times out,
// returns 429 or 5xx, or fails to connect is marked failed and the next one is tried. For streamed
// responses, fallback is only possible before the first byte has been sent to the client.
package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/dakshpathak/llm-gateway/internal/breaker"
	"github.com/dakshpathak/llm-gateway/internal/cache"
	"github.com/dakshpathak/llm-gateway/internal/config"
	"github.com/dakshpathak/llm-gateway/internal/metrics"
	"github.com/dakshpathak/llm-gateway/internal/ratelimit"
)

type upstream struct {
	cfg     config.Provider
	apiKey  string
	breaker *breaker.Breaker
}

type Gateway struct {
	cfg       *config.Config
	upstreams []*upstream
	limiter   *ratelimit.Limiter
	cache     *cache.Cache
	client    *http.Client
	log       *slog.Logger

	Metrics      *metrics.Registry
	mRequests    *metrics.Vec
	mUpstream    *metrics.Vec
	mLatency     *metrics.Vec
	mBreaker     *metrics.Vec
	mCache       *metrics.Vec
	mRateLimited *metrics.Vec
}

func New(cfg *config.Config, getenv func(string) string, log *slog.Logger) *Gateway {
	reg := metrics.NewRegistry()
	g := &Gateway{
		cfg:     cfg,
		limiter: ratelimit.New(cfg.RatePerMinute, cfg.RateBurst),
		cache:   cache.New(cfg.CacheEntries, cfg.CacheTTL.Duration),
		// Per-request timeouts come from each provider's context; the transport only bounds connection setup.
		client: &http.Client{Transport: &http.Transport{
			Proxy: http.ProxyFromEnvironment, MaxIdleConnsPerHost: 32, IdleConnTimeout: 90 * time.Second,
			TLSHandshakeTimeout: 5 * time.Second, ResponseHeaderTimeout: 0,
		}},
		log:          log,
		Metrics:      reg,
		mRequests:    reg.Counter("gateway_requests_total", "Client requests by final HTTP status.", "status"),
		mUpstream:    reg.Counter("gateway_upstream_attempts_total", "Upstream attempts by provider and outcome.", "provider", "outcome"),
		mLatency:     reg.Histogram("gateway_request_seconds", "End-to-end request latency.", []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30}, "provider"),
		mBreaker:     reg.Gauge("gateway_breaker_open", "1 if the provider's circuit breaker is open.", "provider"),
		mCache:       reg.Counter("gateway_cache_total", "Cache lookups by result.", "result"),
		mRateLimited: reg.Counter("gateway_rate_limited_total", "Requests refused by the rate limiter."),
	}
	for _, p := range cfg.Providers {
		key := ""
		if p.APIKeyEnv != "" {
			key = getenv(p.APIKeyEnv)
		}
		g.upstreams = append(g.upstreams, &upstream{cfg: p, apiKey: key,
			breaker: breaker.New(cfg.BreakerThreshold, cfg.BreakerCooldown.Duration)})
		g.mBreaker.Set(0, p.Name)
	}
	return g
}

// Breaker exposes a provider's breaker (tests and the readiness probe).
func (g *Gateway) Breaker(name string) *breaker.Breaker {
	for _, u := range g.upstreams {
		if u.cfg.Name == name {
			return u.breaker
		}
	}
	return nil
}

func (g *Gateway) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", g.chat)
	mux.HandleFunc("GET /v1/models", g.models)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.HandleFunc("GET /readyz", g.ready)
	mux.Handle("GET /metrics", g.Metrics.Handler())
	return mux
}

type apiError struct {
	Error struct {
		Message string `json:"message"`
		Type    string `json:"type"`
	} `json:"error"`
}

func writeErr(w http.ResponseWriter, status int, typ, msg string) {
	var e apiError
	e.Error.Message, e.Error.Type = msg, typ
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(e)
}

func (g *Gateway) clientKey(r *http.Request) (string, bool) {
	tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if len(g.cfg.ClientKeys) == 0 {
		return "anonymous", true // auth disabled (local development)
	}
	for _, k := range g.cfg.ClientKeys {
		if subtle.ConstantTimeCompare([]byte(tok), []byte(k)) == 1 {
			return k, true
		}
	}
	return "", false
}

// chatRequest holds the fields the gateway needs; the full body is forwarded untouched apart from "model".
type chatRequest struct {
	Model       string   `json:"model"`
	Stream      bool     `json:"stream"`
	Temperature *float64 `json:"temperature"`
}

func (g *Gateway) chat(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	status, provider := http.StatusOK, "none"
	defer func() {
		g.mRequests.Inc(strconv.Itoa(status))
		g.mLatency.Observe(time.Since(start).Seconds(), provider)
	}()

	key, ok := g.clientKey(r)
	if !ok {
		status = http.StatusUnauthorized
		writeErr(w, status, "authentication_error", "invalid API key")
		return
	}
	if allowed, wait := g.limiter.Allow(key); !allowed {
		status = http.StatusTooManyRequests
		g.mRateLimited.Inc()
		w.Header().Set("Retry-After", strconv.Itoa(int(wait.Seconds())+1))
		writeErr(w, status, "rate_limit_error", "rate limit exceeded")
		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, g.cfg.MaxBodyBytes))
	if err != nil {
		status = http.StatusRequestEntityTooLarge
		writeErr(w, status, "invalid_request_error", "request body too large")
		return
	}
	var req chatRequest
	if err := json.Unmarshal(body, &req); err != nil || req.Model == "" {
		status = http.StatusBadRequest
		writeErr(w, status, "invalid_request_error", "body must be JSON with a model field")
		return
	}

	cacheable := !req.Stream && req.Temperature != nil && *req.Temperature == 0
	var cacheKey string
	if cacheable {
		sum := sha256.Sum256(body)
		cacheKey = hex.EncodeToString(sum[:])
		if v, hdr, hit := g.cache.Get(cacheKey); hit {
			g.mCache.Inc("hit")
			provider = hdr["provider"]
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Gateway-Provider", provider)
			w.Header().Set("X-Gateway-Cache", "hit")
			w.Write(v)
			return
		}
		g.mCache.Inc("miss")
	}

	var lastErr error
	tried := 0
	for _, u := range g.upstreams {
		model, served := u.cfg.Models[req.Model]
		if !served {
			continue
		}
		if !u.breaker.Allow() {
			g.mUpstream.Inc(u.cfg.Name, "skipped_open")
			continue
		}
		tried++
		res, err := g.attempt(r.Context(), u, body, model, w, req.Stream)
		if errors.Is(err, errCommitted) { // stream started: the client already has bytes, no fallback possible
			provider, status = u.cfg.Name, res.status
			return
		}
		if err != nil {
			lastErr = err
			retryAfter := time.Duration(0)
			if res.retryAfter > 0 {
				retryAfter = res.retryAfter
			}
			u.breaker.Failure(retryAfter)
			g.mUpstream.Inc(u.cfg.Name, res.outcome)
			g.syncBreaker(u)
			g.log.Warn("upstream failed", "provider", u.cfg.Name, "outcome", res.outcome, "err", err)
			if r.Context().Err() != nil {
				status = 499
				return
			}
			continue
		}
		u.breaker.Success()
		g.syncBreaker(u)
		g.mUpstream.Inc(u.cfg.Name, "ok")
		provider, status = u.cfg.Name, res.status
		if cacheable && res.status == http.StatusOK {
			g.cache.Put(cacheKey, res.body, map[string]string{"provider": u.cfg.Name})
		}
		return
	}

	if tried == 0 && lastErr == nil {
		if !g.modelKnown(req.Model) {
			status = http.StatusNotFound
			writeErr(w, status, "invalid_request_error", fmt.Sprintf("model %q is not served", req.Model))
			return
		}
		status = http.StatusServiceUnavailable
		writeErr(w, status, "api_error", "all providers for this model are cooling down")
		return
	}
	status = http.StatusBadGateway
	writeErr(w, status, "api_error", "all providers failed")
}

func (g *Gateway) syncBreaker(u *upstream) {
	open := 0.0
	if u.breaker.State() == breaker.Open {
		open = 1
	}
	g.mBreaker.Set(open, u.cfg.Name)
}

func (g *Gateway) modelKnown(m string) bool {
	for _, u := range g.upstreams {
		if _, ok := u.cfg.Models[m]; ok {
			return true
		}
	}
	return false
}

var errCommitted = errors.New("response already started")

type attemptResult struct {
	status     int
	outcome    string
	retryAfter time.Duration
	body       []byte
}

// attempt sends one request upstream. Non-retryable upstream answers (2xx, 4xx other than 429) are written
// to the client and returned with a nil error. Retryable failures return an error and write nothing.
func (g *Gateway) attempt(ctx context.Context, u *upstream, body []byte, model string, w http.ResponseWriter,
	stream bool) (attemptResult, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err != nil {
		return attemptResult{outcome: "bad_request"}, err
	}
	m["model"], _ = json.Marshal(model)
	out, _ := json.Marshal(m)

	ctx, cancel := context.WithTimeout(ctx, u.cfg.Timeout.Duration)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, u.cfg.BaseURL+"/chat/completions", bytes.NewReader(out))
	req.Header.Set("Content-Type", "application/json")
	if u.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+u.apiKey)
	}
	resp, err := g.client.Do(req)
	if err != nil {
		outcome := "connect_error"
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			outcome = "timeout"
		}
		return attemptResult{outcome: outcome}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		res := attemptResult{status: resp.StatusCode, outcome: "http_" + strconv.Itoa(resp.StatusCode)}
		if s, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && s > 0 {
			res.retryAfter = time.Duration(s) * time.Second
		}
		return res, fmt.Errorf("upstream status %d", resp.StatusCode)
	}

	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.Header().Set("X-Gateway-Provider", u.cfg.Name)

	if stream && resp.StatusCode == http.StatusOK {
		flusher, _ := w.(http.Flusher)
		buf := make([]byte, 4096)
		n, err := resp.Body.Read(buf)
		if n == 0 && err != nil { // died before the first byte: still safe to fall back
			return attemptResult{outcome: "stream_error"}, err
		}
		w.WriteHeader(resp.StatusCode)
		w.Write(buf[:n])
		if flusher != nil {
			flusher.Flush()
		}
		for {
			n, err := resp.Body.Read(buf)
			if n > 0 {
				w.Write(buf[:n])
				if flusher != nil {
					flusher.Flush()
				}
			}
			if err != nil {
				break
			}
		}
		u.breaker.Success()
		g.syncBreaker(u)
		g.mUpstream.Inc(u.cfg.Name, "ok")
		return attemptResult{status: resp.StatusCode, outcome: "ok"}, errCommitted
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return attemptResult{outcome: "read_error"}, err
	}
	w.WriteHeader(resp.StatusCode)
	w.Write(data)
	return attemptResult{status: resp.StatusCode, outcome: "ok", body: data}, nil
}

func (g *Gateway) models(w http.ResponseWriter, _ *http.Request) {
	seen := map[string]bool{}
	type model struct {
		ID     string `json:"id"`
		Object string `json:"object"`
	}
	var list []model
	for _, u := range g.upstreams {
		for alias := range u.cfg.Models {
			if !seen[alias] {
				seen[alias] = true
				list = append(list, model{ID: alias, Object: "model"})
			}
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": list})
}

// ready is 200 while at least one provider can take traffic.
func (g *Gateway) ready(w http.ResponseWriter, _ *http.Request) {
	for _, u := range g.upstreams {
		if u.breaker.State() != breaker.Open {
			w.Write([]byte("ready"))
			return
		}
	}
	http.Error(w, "all providers cooling down", http.StatusServiceUnavailable)
}

// EvictIdle runs until ctx ends, dropping idle rate-limit buckets.
func (g *Gateway) EvictIdle(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			g.limiter.Evict(10 * time.Minute)
		}
	}
}
