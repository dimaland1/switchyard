package replay

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPrepare(t *testing.T) {
	rec := `{"model":"qwen4","stream":false,"max_completion_tokens":4096,
		"messages":[{"role":"system","content":"Working directory: C:\\Users\\a\\projet_a\nToday's date: Sat Dec 19 2026"},
		{"role":"user","content":"hi"}],"tools":[{"type":"function"}]}`
	out, nmsg, ntools, err := Prepare([]byte(rec), Options{
		Model: "other", MaxTokens: 1,
		Replace: [][2]string{{`C:\Users\a\projet_a`, `C:\Users\a\projet_b`}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	_ = json.Unmarshal(out, &got)
	if nmsg != 2 || ntools != 1 || got["model"] != "other" || got["max_tokens"] != float64(1) || got["stream"] != true {
		t.Fatalf("got %s", out)
	}
	if _, ok := got["max_completion_tokens"]; ok {
		t.Fatal("max_completion_tokens must go when max_tokens is replaced")
	}
	sys := got["messages"].([]any)[0].(map[string]any)["content"].(string)
	if !strings.Contains(sys, `C:\Users\a\projet_b`) {
		t.Fatalf("a Windows path given as typed must match its escaped JSON form: %q", sys)
	}
}

func TestParseChunk(t *testing.T) {
	cases := map[string]bool{
		`{"choices":[{"delta":{"role":"assistant","content":""}}]}`: false, // qk's opening chunk
		`{"choices":[{"delta":{"content":"Hi"}}]}`:                  true,
		`{"choices":[{"delta":{"reasoning_content":"so"}}]}`:        true,
		`{"choices":[{"delta":{"tool_calls":[{"index":0}]}}]}`:      true,
		`{"choices":[],"usage":{"prompt_tokens":12}}`:               false,
	}
	for in, want := range cases {
		if got := ParseChunk([]byte(in)).HasOutput; got != want {
			t.Errorf("%s: %v", in, got)
		}
	}
	if ParseChunk([]byte(`{"choices":[],"usage":{"prompt_tokens":12}}`)).PromptTokens != 12 {
		t.Fatal("usage not read")
	}
}

// Lines in the form qk 0.7.0 writes them (engine/src/server.rs, dialogue.rs).
func TestParseQKLog(t *testing.T) {
	lines := []string{
		"request 3: received, 4 messages, 10 tools, 11210 prompt tokens",
		"read resumed from disk: 9216 tokens already read (0.4 s)",
		"read saved to disk: 11210 tokens, 3 checkpoints, 512 MB",
		"request 3: 11210 prompt tokens, 1994 read in 21.7 s (fingerprint 00ff00ff00ff00ff); 1 tokens written in 0.2 s (5.00 tokens/s)",
	}
	r := ParseQKLog(lines)
	if r == nil || r.Prompt != 11210 || r.Read != 1994 || r.ReadSeconds != 21.7 || r.FromDisk != 9216 {
		t.Fatalf("got %+v", r)
	}
	if ParseQKLog([]string{"request 4: received"}) != nil {
		t.Fatal("no summary line: nil expected")
	}
}

// A fake qk: streams the way qk does (empty opening chunk, an SSE comment
// while "reading", then text and usage) and logs its summary line.
func TestRunAgainstFakeQK(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "qk.log")
	n := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !bytes.Contains(body, []byte(`"max_tokens":1`)) || !bytes.Contains(body, []byte(`"include_usage":true`)) {
			http.Error(w, "replay did not prepare the request", 400)
			return
		}
		n++
		f, _ := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o600)
		fmt.Fprintf(f, "request %d: %d prompt tokens, %d read in 0.5 s (fingerprint 0); 1 tokens written in 0.0 s (1.00 tokens/s)\n", n, 1000*n, 100*n)
		_ = f.Close()
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n")
		w.(http.Flusher).Flush()
		fmt.Fprint(w, ": reading\n\n")
		time.Sleep(30 * time.Millisecond)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"x\"}}]}\n\n")
		fmt.Fprintf(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":%d}}\n\ndata: [DONE]\n\n", 1000*n)
	}))
	defer ts.Close()

	for i, body := range []string{`{"model":"m","messages":[{"role":"user","content":"a"}]}`, `{"model":"m","messages":[{"role":"user","content":"b"}]}`} {
		_ = os.WriteFile(filepath.Join(dir, fmt.Sprintf("%05d-x.json", i+1)), []byte(body), 0o600)
	}
	files, _ := Files(dir)
	rs, err := Run(context.Background(), files, Options{URL: ts.URL + "/v1", MaxTokens: 1, QKLog: logPath}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs) != 2 || rs[1].QK == nil || rs[1].QK.Read != 200 || rs[0].QK.Read != 100 {
		t.Fatalf("each request must get its own log line: %+v %+v", rs[0].QK, rs[1].QK)
	}
	if rs[0].FirstToken < 25*time.Millisecond {
		t.Fatalf("the empty opening chunk was taken for the first token: %v", rs[0].FirstToken)
	}
	s := Summarize(rs)
	if s.Prompt != 3000 || s.Read != 300 || s.Reused() < 0.89 || s.Reused() > 0.91 {
		t.Fatalf("summary %+v reused %.2f", s, s.Reused())
	}
	rs = append(rs, Result{File: "held", Status: 200, Total: time.Second})
	if s := Summarize(rs); s.NoOutput != 1 || s.FirstTokenS > 1 {
		t.Fatalf("a request without visible output must not count as a 0 s first token: %+v", s)
	}
	var md bytes.Buffer
	Markdown(&md, "fake", rs)
	if !strings.Contains(md.String(), "| held | 0 | 0 | 0 | - | - | - | - |") {
		t.Fatalf("missing first token must print as -: %s", md.String())
	}
	if !strings.Contains(md.String(), "% reused") {
		t.Fatalf("markdown: %s", md.String())
	}
}
