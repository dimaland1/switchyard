// Command qkreplay replays a session recorded by the gateway (record_dir)
// against qk, directly or through the gateway, and reports per request the
// prompt tokens, the tokens qk actually read, the tokens resumed from its
// saved reads, and the time to the first real token.
//
//	qkreplay -dir recordings/session1 -url http://127.0.0.1:8090/v1 -qk-log qk.log -label "direct, cold"
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/dimaland1/switchyard/internal/replay"
)

type pairs [][2]string

func (p *pairs) String() string { return fmt.Sprint(*p) }
func (p *pairs) Set(v string) error {
	old, repl, ok := strings.Cut(v, "=>")
	if !ok {
		return fmt.Errorf("expected old=>new, got %q", v)
	}
	*p = append(*p, [2]string{old, repl})
	return nil
}

func main() {
	var o replay.Options
	var repl pairs
	dir := flag.String("dir", "", "directory of recorded requests (one JSON file each)")
	label := flag.String("label", "replay", "title of the result table")
	flag.StringVar(&o.URL, "url", "http://127.0.0.1:8080/v1", "API base URL (qk or the gateway)")
	flag.StringVar(&o.Key, "key", "", "API key, if the target needs one")
	flag.StringVar(&o.Model, "model", "", "replace the model of every request")
	flag.IntVar(&o.MaxTokens, "max-tokens", 1, "replace max_tokens (1: measure reading only; 0: keep the recorded value)")
	flag.StringVar(&o.QKLog, "qk-log", "", "qk's standard error redirected to this file")
	flag.DurationVar(&o.Timeout, "timeout", 30*time.Minute, "limit per request")
	flag.Var(&repl, "replace", "rewrite text in every request, old=>new (repeatable)")
	flag.Parse()
	o.Replace = repl
	if *dir == "" {
		fmt.Fprintln(os.Stderr, "qkreplay: -dir is required")
		os.Exit(2)
	}
	files, err := replay.Files(*dir)
	if err != nil || len(files) == 0 {
		fmt.Fprintln(os.Stderr, "qkreplay: no recorded requests in", *dir, err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	results, err := replay.Run(ctx, files, o, func(r replay.Result) {
		read := ""
		if r.QK != nil {
			read = fmt.Sprintf(", read %d of %d", r.QK.Read, r.QK.Prompt)
		}
		fmt.Fprintf(os.Stderr, "%s: status %d%s, first token %.1f s %s\n", r.File, r.Status, read, r.FirstToken.Seconds(), r.Err)
	})
	replay.Markdown(os.Stdout, *label, results)
	if err != nil {
		fmt.Fprintln(os.Stderr, "qkreplay:", err)
		os.Exit(1)
	}
}
