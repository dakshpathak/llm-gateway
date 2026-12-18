// mockllm is an OpenAI-compatible fake upstream with a fixed delay, for load tests and local demos.
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"time"
)

func main() {
	addr := flag.String("addr", ":9001", "listen address")
	delay := flag.Duration("delay", 50*time.Millisecond, "simulated model latency")
	failEvery := flag.Int("fail-every", 0, "return 503 on every Nth request (0 = never)")
	flag.Parse()
	n := 0
	http.HandleFunc("POST /chat/completions", func(w http.ResponseWriter, r *http.Request) {
		n++
		time.Sleep(*delay)
		if *failEvery > 0 && n%*failEvery == 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"mock","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}]}`)
	})
	log.Printf("mockllm on %s, delay %v", *addr, *delay)
	log.Fatal(http.ListenAndServe(*addr, nil))
}
