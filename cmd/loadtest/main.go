// loadtest sends chat requests at a fixed concurrency and reports throughput and latency percentiles.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"net/http"
	"sort"
	"sync"
	"time"
)

func main() {
	url := flag.String("url", "http://localhost:8080/v1/chat/completions", "endpoint")
	n := flag.Int("n", 2000, "total requests")
	c := flag.Int("c", 50, "concurrency")
	key := flag.String("key", "", "bearer token")
	body := flag.String("body", `{"model":"fast","messages":[{"role":"user","content":"hi"}]}`, "request body")
	flag.Parse()

	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: *c}}
	lat := make([]time.Duration, 0, *n)
	codes := map[int]int{}
	var mu sync.Mutex
	jobs := make(chan struct{}, *n)
	for i := 0; i < *n; i++ {
		jobs <- struct{}{}
	}
	close(jobs)
	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < *c; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				req, _ := http.NewRequest("POST", *url, bytes.NewBufferString(*body))
				req.Header.Set("Content-Type", "application/json")
				if *key != "" {
					req.Header.Set("Authorization", "Bearer "+*key)
				}
				t0 := time.Now()
				resp, err := client.Do(req)
				d := time.Since(t0)
				code := 0
				if err == nil {
					io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					code = resp.StatusCode
				}
				mu.Lock()
				lat = append(lat, d)
				codes[code]++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	total := time.Since(start)
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p := func(q float64) time.Duration { return lat[int(q*float64(len(lat)-1))] }
	fmt.Printf("requests=%d concurrency=%d time=%.2fs rps=%.0f p50=%v p95=%v p99=%v codes=%v\n",
		*n, *c, total.Seconds(), float64(*n)/total.Seconds(),
		p(.5).Round(10*time.Microsecond), p(.95).Round(10*time.Microsecond), p(.99).Round(10*time.Microsecond), codes)
}
