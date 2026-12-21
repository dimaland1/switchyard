// Command loadgen sends chat completion requests with a fixed number of
// concurrent workers for a fixed time and reports throughput and latency
// percentiles. For streams it also reports the time to the first chunk.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

type result struct {
	status  int
	latency time.Duration
	ttft    time.Duration
	err     bool
}

func main() {
	base := flag.String("url", "http://127.0.0.1:4000/v1", "API base URL")
	key := flag.String("key", "", "API key (Bearer)")
	model := flag.String("model", "chat", "model name")
	conc := flag.Int("c", 32, "concurrent workers")
	dur := flag.Duration("d", 20*time.Second, "measured duration")
	warmup := flag.Duration("warmup", 2*time.Second, "unmeasured warm-up before the measured run")
	stream := flag.Bool("stream", false, "request streamed responses")
	label := flag.String("label", "", "label printed with -markdown")
	markdown := flag.Bool("markdown", false, "print one markdown table row")
	flag.Parse()

	body, _ := json.Marshal(map[string]any{
		"model":       *model,
		"stream":      *stream,
		"temperature": 0.7,
		"messages":    []map[string]string{{"role": "user", "content": "Say hello to the load test."}},
	})
	client := &http.Client{Transport: &http.Transport{
		MaxIdleConns: *conc * 2, MaxIdleConnsPerHost: *conc * 2, IdleConnTimeout: 90 * time.Second,
	}}
	url := strings.TrimRight(*base, "/") + "/chat/completions"

	run := func(d time.Duration, collect bool) []result {
		ctx, cancel := context.WithTimeout(context.Background(), d)
		defer cancel()
		var mu sync.Mutex
		var all []result
		var wg sync.WaitGroup
		for i := 0; i < *conc; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var local []result
				for ctx.Err() == nil {
					r := once(client, url, *key, body, *stream)
					if ctx.Err() != nil {
						break // finished after the deadline: not counted
					}
					local = append(local, r)
				}
				if collect {
					mu.Lock()
					all = append(all, local...)
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		return all
	}

	if *warmup > 0 {
		run(*warmup, false)
	}
	start := time.Now()
	res := run(*dur, true)
	elapsed := time.Since(start)
	report(res, elapsed, *conc, *stream, *label, *markdown)
}

func once(c *http.Client, url, key string, body []byte, stream bool) result {
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	start := time.Now()
	resp, err := c.Do(req)
	if err != nil {
		return result{err: true, latency: time.Since(start)}
	}
	defer resp.Body.Close()
	r := result{status: resp.StatusCode}
	if stream && resp.StatusCode == http.StatusOK {
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(make([]byte, 64<<10), 1<<20)
		for sc.Scan() {
			line := sc.Text()
			if !strings.HasPrefix(line, "data:") {
				continue
			}
			if r.ttft == 0 {
				r.ttft = time.Since(start)
			}
			if strings.TrimSpace(strings.TrimPrefix(line, "data:")) == "[DONE]" {
				break
			}
		}
		if sc.Err() != nil {
			r.err = true
		}
	} else if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		r.err = true
	}
	r.latency = time.Since(start)
	return r
}

func pct(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(p*float64(len(sorted))+0.5) - 1
	i = max(0, min(i, len(sorted)-1))
	return sorted[i]
}

func ms(d time.Duration) string { return fmt.Sprintf("%.2f", float64(d.Microseconds())/1000) }

func report(res []result, elapsed time.Duration, conc int, stream bool, label string, markdown bool) {
	var lat, ttft []time.Duration
	var sum time.Duration
	statuses := map[int]int{}
	failed := 0
	for _, r := range res {
		if r.err || r.status != http.StatusOK {
			failed++
			statuses[r.status]++
			continue
		}
		lat = append(lat, r.latency)
		sum += r.latency
		if r.ttft > 0 {
			ttft = append(ttft, r.ttft)
		}
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	sort.Slice(ttft, func(i, j int) bool { return ttft[i] < ttft[j] })
	rps := float64(len(lat)) / elapsed.Seconds()
	mean := time.Duration(0)
	if len(lat) > 0 {
		mean = sum / time.Duration(len(lat))
	}

	if markdown {
		ttftCols := "| - | -"
		if stream {
			ttftCols = "| " + ms(pct(ttft, .5)) + " | " + ms(pct(ttft, .99))
		}
		fmt.Printf("| %s | %d | %d | %.0f | %s | %s | %s | %s %s | %d |\n",
			label, conc, len(lat), rps, ms(mean), ms(pct(lat, .5)), ms(pct(lat, .9)), ms(pct(lat, .99)), ttftCols, failed)
		return
	}
	fmt.Printf("requests ok %d, failed %d %v, %.1f s, %d workers\n", len(lat), failed, statuses, elapsed.Seconds(), conc)
	fmt.Printf("throughput %.0f req/s\n", rps)
	fmt.Printf("latency ms  mean %s  p50 %s  p90 %s  p99 %s  max %s\n", ms(mean), ms(pct(lat, .5)), ms(pct(lat, .9)), ms(pct(lat, .99)), ms(pct(lat, 1)))
	if stream {
		fmt.Printf("first chunk ms  p50 %s  p99 %s\n", ms(pct(ttft, .5)), ms(pct(ttft, .99)))
	}
	if failed > 0 {
		os.Exit(1)
	}
}
