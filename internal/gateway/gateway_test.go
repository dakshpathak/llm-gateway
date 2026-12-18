package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dakshpathak/llm-gateway/internal/breaker"
	"github.com/dakshpathak/llm-gateway/internal/config"
)

// fakeLLM is an OpenAI-compatible upstream whose behaviour the test controls.
type fakeLLM struct {
	srv       *httptest.Server
	calls     atomic.Int32
	status    atomic.Int32
	delay     time.Duration
	lastModel atomic.Value
	lastAuth  atomic.Value
}

func newFake(t *testing.T, name string) *fakeLLM {
	f := &fakeLLM{}
	f.status.Store(200)
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.calls.Add(1)
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		f.lastModel.Store(body["model"])
		f.lastAuth.Store(r.Header.Get("Authorization"))
		if f.delay > 0 {
			select {
			case <-time.After(f.delay):
			case <-r.Context().Done():
				return
			}
		}
		st := int(f.status.Load())
		if st != 200 {
			if st == 429 {
				w.Header().Set("Retry-After", "7")
			}
			w.WriteHeader(st)
			return
		}
		if body["stream"] == true {
			w.Header().Set("Content-Type", "text/event-stream")
			for i := 0; i < 3; i++ {
				fmt.Fprintf(w, "data: {\"chunk\":%d,\"from\":\"%s\"}\n\n", i, name)
				w.(http.Flusher).Flush()
			}
			fmt.Fprint(w, "data: [DONE]\n\n")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"id":"x","from":%q,"choices":[{"message":{"role":"assistant","content":"hi"}}]}`, name)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func setup(t *testing.T, mutate func(*config.Config), fakes ...*fakeLLM) *httptest.Server {
	cfg := &config.Config{RatePerMinute: 6000, RateBurst: 100, BreakerThreshold: 2, CacheEntries: 100, MaxBodyBytes: 1 << 20}
	cfg.BreakerCooldown.Duration = time.Minute
	cfg.CacheTTL.Duration = time.Minute
	for i, f := range fakes {
		p := config.Provider{Name: fmt.Sprintf("p%d", i), BaseURL: f.srv.URL, APIKeyEnv: fmt.Sprintf("KEY_%d", i),
			Models: map[string]string{"fast": fmt.Sprintf("model-%d", i)}}
		p.Timeout.Duration = 2 * time.Second
		cfg.Providers = append(cfg.Providers, p)
	}
	if mutate != nil {
		mutate(cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	env := func(k string) string { return "secret-" + k }
	g := New(cfg, env, slog.New(slog.NewTextHandler(io.Discard, nil)))
	srv := httptest.NewServer(g.Routes())
	t.Cleanup(srv.Close)
	gateways[srv.URL] = g
	return srv
}

var gateways = map[string]*Gateway{}

func post(t *testing.T, srv *httptest.Server, body string, key string) *http.Response {
	req, _ := http.NewRequest("POST", srv.URL+"/v1/chat/completions", strings.NewReader(body))
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

const chat = `{"model":"fast","messages":[{"role":"user","content":"hi"}]}`

func TestRoutesToFirstProviderAndRewritesModel(t *testing.T) {
	a, b := newFake(t, "a"), newFake(t, "b")
	srv := setup(t, nil, a, b)
	resp := post(t, srv, chat, "")
	if resp.StatusCode != 200 || resp.Header.Get("X-Gateway-Provider") != "p0" {
		t.Fatalf("status %d provider %q", resp.StatusCode, resp.Header.Get("X-Gateway-Provider"))
	}
	if a.lastModel.Load() != "model-0" || a.lastAuth.Load() != "Bearer secret-KEY_0" || b.calls.Load() != 0 {
		t.Fatalf("model %v auth %v b calls %d", a.lastModel.Load(), a.lastAuth.Load(), b.calls.Load())
	}
}

func TestFallsBackOn5xxAnd429(t *testing.T) {
	for _, st := range []int{500, 503, 429} {
		a, b := newFake(t, "a"), newFake(t, "b")
		a.status.Store(int32(st))
		srv := setup(t, nil, a, b)
		resp := post(t, srv, chat, "")
		if resp.StatusCode != 200 || resp.Header.Get("X-Gateway-Provider") != "p1" {
			t.Fatalf("upstream %d: got status %d from %q", st, resp.StatusCode, resp.Header.Get("X-Gateway-Provider"))
		}
	}
}

func TestRetryAfterOpensBreakerImmediately(t *testing.T) {
	a, b := newFake(t, "a"), newFake(t, "b")
	a.status.Store(429)
	srv := setup(t, nil, a, b)
	post(t, srv, chat, "")
	if got := gateways[srv.URL].Breaker("p0").State(); got != breaker.Open {
		t.Fatalf("breaker %v after 429 with Retry-After", got)
	}
	post(t, srv, chat, "")
	if a.calls.Load() != 1 {
		t.Fatalf("open provider was called again: %d calls", a.calls.Load())
	}
}

func TestBreakerOpensAfterThresholdAndSkipsProvider(t *testing.T) {
	a, b := newFake(t, "a"), newFake(t, "b")
	a.status.Store(500)
	srv := setup(t, nil, a, b)
	for i := 0; i < 5; i++ {
		if resp := post(t, srv, chat, ""); resp.StatusCode != 200 {
			t.Fatalf("request %d: %d", i, resp.StatusCode)
		}
	}
	if a.calls.Load() != 2 { // threshold 2, then skipped
		t.Fatalf("failing provider called %d times, want 2", a.calls.Load())
	}
}

func TestHalfOpenProbeRecovers(t *testing.T) {
	a, b := newFake(t, "a"), newFake(t, "b")
	a.status.Store(500)
	srv := setup(t, nil, a, b)
	g := gateways[srv.URL]
	now := time.Now()
	g.Breaker("p0").SetClock(func() time.Time { return now })
	post(t, srv, chat, "")
	post(t, srv, chat, "")
	a.status.Store(200)
	now = now.Add(2 * time.Minute) // past the cooldown
	resp := post(t, srv, chat, "")
	if resp.Header.Get("X-Gateway-Provider") != "p0" || g.Breaker("p0").State() != breaker.Closed {
		t.Fatalf("probe went to %q, breaker %v", resp.Header.Get("X-Gateway-Provider"), g.Breaker("p0").State())
	}
}

func TestTimeoutFallsBack(t *testing.T) {
	a, b := newFake(t, "a"), newFake(t, "b")
	a.delay = time.Second
	srv := setup(t, func(c *config.Config) { c.Providers[0].Timeout.Duration = 100 * time.Millisecond }, a, b)
	start := time.Now()
	resp := post(t, srv, chat, "")
	if resp.Header.Get("X-Gateway-Provider") != "p1" || time.Since(start) > 800*time.Millisecond {
		t.Fatalf("provider %q after %v", resp.Header.Get("X-Gateway-Provider"), time.Since(start))
	}
}

func TestAllProvidersDown(t *testing.T) {
	a, b := newFake(t, "a"), newFake(t, "b")
	a.status.Store(500)
	b.status.Store(502)
	srv := setup(t, nil, a, b)
	if resp := post(t, srv, chat, ""); resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("got %d", resp.StatusCode)
	}
	post(t, srv, chat, "")
	if resp := post(t, srv, chat, ""); resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("with all breakers open got %d, want 503", resp.StatusCode)
	}
	r, _ := http.Get(srv.URL + "/readyz")
	if r.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("readyz %d", r.StatusCode)
	}
}

func TestClientErrorsPassThroughWithoutFallback(t *testing.T) {
	a, b := newFake(t, "a"), newFake(t, "b")
	a.status.Store(400)
	srv := setup(t, nil, a, b)
	if resp := post(t, srv, chat, ""); resp.StatusCode != 400 || b.calls.Load() != 0 {
		t.Fatalf("status %d, fallback calls %d", resp.StatusCode, b.calls.Load())
	}
}

func TestUnknownModel(t *testing.T) {
	srv := setup(t, nil, newFake(t, "a"))
	if resp := post(t, srv, `{"model":"nope","messages":[]}`, ""); resp.StatusCode != 404 {
		t.Fatalf("got %d", resp.StatusCode)
	}
}

func TestAuth(t *testing.T) {
	srv := setup(t, func(c *config.Config) { c.ClientKeys = []string{"k1"} }, newFake(t, "a"))
	if resp := post(t, srv, chat, "wrong"); resp.StatusCode != 401 {
		t.Fatalf("bad key: %d", resp.StatusCode)
	}
	if resp := post(t, srv, chat, "k1"); resp.StatusCode != 200 {
		t.Fatalf("good key: %d", resp.StatusCode)
	}
}

func TestRateLimitPerClient(t *testing.T) {
	srv := setup(t, func(c *config.Config) {
		c.RatePerMinute, c.RateBurst = 1, 2
		c.ClientKeys = []string{"k1", "k2"}
	}, newFake(t, "a"))
	post(t, srv, chat, "k1")
	post(t, srv, chat, "k1")
	resp := post(t, srv, chat, "k1")
	if resp.StatusCode != 429 || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("third request: %d retry-after %q", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	if resp := post(t, srv, chat, "k2"); resp.StatusCode != 200 {
		t.Fatalf("other client limited too: %d", resp.StatusCode)
	}
}

func TestCachesOnlyDeterministicRequests(t *testing.T) {
	a := newFake(t, "a")
	srv := setup(t, nil, a)
	det := `{"model":"fast","temperature":0,"messages":[{"role":"user","content":"hi"}]}`
	post(t, srv, det, "")
	resp := post(t, srv, det, "")
	if resp.Header.Get("X-Gateway-Cache") != "hit" || a.calls.Load() != 1 {
		t.Fatalf("cache %q calls %d", resp.Header.Get("X-Gateway-Cache"), a.calls.Load())
	}
	post(t, srv, chat, "")
	post(t, srv, chat, "")
	if a.calls.Load() != 3 {
		t.Fatalf("non-deterministic request was cached: %d calls", a.calls.Load())
	}
}

func TestStreamingPassThroughAndFallbackBeforeFirstByte(t *testing.T) {
	a, b := newFake(t, "a"), newFake(t, "b")
	a.status.Store(503)
	srv := setup(t, nil, a, b)
	resp := post(t, srv, `{"model":"fast","stream":true,"messages":[]}`, "")
	data, _ := io.ReadAll(resp.Body)
	if resp.Header.Get("X-Gateway-Provider") != "p1" || bytes.Count(data, []byte("data:")) != 4 ||
		!bytes.Contains(data, []byte(`"from":"b"`)) {
		t.Fatalf("provider %q body %s", resp.Header.Get("X-Gateway-Provider"), data)
	}
}

func TestMetricsExposed(t *testing.T) {
	a := newFake(t, "a")
	srv := setup(t, nil, a)
	post(t, srv, chat, "")
	r, _ := http.Get(srv.URL + "/metrics")
	body, _ := io.ReadAll(r.Body)
	for _, want := range []string{
		`gateway_requests_total{status="200"} 1`,
		`gateway_upstream_attempts_total{provider="p0",outcome="ok"} 1`,
		`gateway_request_seconds_count{provider="p0"} 1`,
		`gateway_breaker_open{provider="p0"} 0`,
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("metrics missing %q\n%s", want, body)
		}
	}
}
