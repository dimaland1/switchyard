// Command mockllm serves a fake OpenAI-compatible API with fixed latency.
// It exists to test the gateway and to measure its overhead without a model.
package main

import (
	"flag"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/dimaland1/switchyard/internal/mockllm"
)

func main() {
	listen := flag.String("listen", ":9000", "listen address")
	name := flag.String("name", "mock", "name used in replies")
	models := flag.String("models", "mock-model", "comma-separated model names")
	ttft := flag.Duration("ttft", 0, "delay before the response headers")
	tokenDelay := flag.Duration("token-delay", 0, "delay between tokens")
	tokens := flag.Int("tokens", 16, "completion tokens per reply")
	status := flag.Int("fail-status", 0, "answer every completion with this HTTP status")
	flag.Parse()

	m := mockllm.New(mockllm.Options{
		Name:       *name,
		Models:     strings.Split(*models, ","),
		TTFT:       *ttft,
		TokenDelay: *tokenDelay,
		Tokens:     *tokens,
		Status:     *status,
	})
	srv := &http.Server{Addr: *listen, Handler: m, ReadHeaderTimeout: 10 * time.Second}
	log.Printf("mockllm %s listening on %s", *name, *listen)
	log.Fatal(srv.ListenAndServe())
}
