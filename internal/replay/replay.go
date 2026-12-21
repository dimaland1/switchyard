// Package replay sends a recorded session again, request by request, and
// measures what qk had to read for each one.
//
// The point is to compare runs of the same session: straight to qk or
// through the gateway, cold or with qk's saved reads on disk, before and
// after a change to how requests are shaped.
package replay

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Options control a replay.
type Options struct {
	URL   string // API base, for example http://127.0.0.1:8080/v1
	Key   string // bearer key, if the target needs one
	Model string // replaces the model of every request, if set
	// MaxTokens replaces max_tokens when > 0. With 1, qk reads the prompt and
	// writes a single token: the replay measures reading, not writing.
	MaxTokens int
	// Replace rewrites text inside the requests (old -> new), for example a
	// working folder, to replay the same session as if it ran elsewhere.
	Replace [][2]string
	// QKLog is qk's standard error, redirected to a file. When set, the
	// replay reads what qk logged for each request: tokens in the prompt,
	// tokens it actually read, and tokens resumed from a saved read.
	QKLog   string
	Timeout time.Duration
}

// Result is the measurement of one request.
type Result struct {
	File         string
	Messages     int
	Tools        int
	Status       int
	PromptTokens int // from the usage object of the response
	// FirstToken is the time to the first chunk with content, reasoning or a
	// tool call; 0 when none came. With max_tokens 1 that happens: qk holds
	// back a token that may start a tool call or a stop sequence, and a single
	// held-back token is never shown.
	FirstToken time.Duration
	Total      time.Duration
	QK         *QKRead // nil without a qk log, or if no line was found
	Err        string
}

// QKRead is what qk logged about one request.
type QKRead struct {
	Prompt      int     // prompt tokens
	Read        int     // tokens actually read (the rest came from memory or disk)
	ReadSeconds float64 // time spent reading
	FromDisk    int     // tokens resumed from a saved read, 0 if none
}

// Files lists the recorded requests of a directory in recording order.
func Files(dir string) ([]string, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return nil, err
	}
	sort.Strings(files)
	return files, nil
}

// Prepare applies the options to a recorded body and forces streaming with
// usage, which is what the measurements need.
func Prepare(body []byte, o Options) ([]byte, int, int, error) {
	text := string(body)
	for _, r := range o.Replace {
		text = strings.ReplaceAll(text, jsonInner(r[0]), jsonInner(r[1]))
	}
	var req map[string]json.RawMessage
	if err := json.Unmarshal([]byte(text), &req); err != nil {
		return nil, 0, 0, err
	}
	var msgs, tools []json.RawMessage
	_ = json.Unmarshal(req["messages"], &msgs)
	_ = json.Unmarshal(req["tools"], &tools)
	if o.Model != "" {
		req["model"], _ = json.Marshal(o.Model)
	}
	if o.MaxTokens > 0 {
		req["max_tokens"], _ = json.Marshal(o.MaxTokens)
		delete(req, "max_completion_tokens")
	}
	req["stream"] = json.RawMessage("true")
	req["stream_options"] = json.RawMessage(`{"include_usage":true}`)
	out, err := json.Marshal(req)
	return out, len(msgs), len(tools), err
}

// jsonInner is s as it appears inside a JSON string (backslashes and quotes
// escaped), so that a Windows path given on the command line matches.
func jsonInner(s string) string {
	b, _ := json.Marshal(s)
	return string(b[1 : len(b)-1])
}

// Run replays every file in order and returns one result per file.
func Run(ctx context.Context, files []string, o Options, progress func(Result)) ([]Result, error) {
	client := &http.Client{}
	var logOffset int64
	if o.QKLog != "" {
		if st, err := os.Stat(o.QKLog); err == nil {
			logOffset = st.Size() // only what this replay causes
		}
	}
	var out []Result
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			return out, err
		}
		body, nmsg, ntools, err := Prepare(raw, o)
		res := Result{File: filepath.Base(f), Messages: nmsg, Tools: ntools}
		if err != nil {
			res.Err = err.Error()
		} else {
			send(ctx, client, body, o, &res)
		}
		if o.QKLog != "" {
			var lines []string
			lines, logOffset = newLines(o.QKLog, logOffset)
			res.QK = ParseQKLog(lines)
		}
		out = append(out, res)
		if progress != nil {
			progress(res)
		}
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
	}
	return out, nil
}

func send(ctx context.Context, client *http.Client, body []byte, o Options, res *Result) {
	if o.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, o.Timeout)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(o.URL, "/")+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		res.Err = err.Error()
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if o.Key != "" {
		req.Header.Set("Authorization", "Bearer "+o.Key)
	}
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		res.Err = err.Error()
		res.Total = time.Since(start)
		return
	}
	defer resp.Body.Close()
	res.Status = resp.StatusCode
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		res.Err = strings.TrimSpace(string(b))
		res.Total = time.Since(start)
		return
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 64<<10), 8<<20)
	for sc.Scan() {
		data, ok := strings.CutPrefix(sc.Text(), "data:")
		if !ok {
			continue // SSE comments: qk sends them while it reads a long prompt
		}
		data = strings.TrimSpace(data)
		if data == "[DONE]" {
			break
		}
		c := ParseChunk([]byte(data))
		if res.FirstToken == 0 && c.HasOutput {
			res.FirstToken = time.Since(start)
		}
		if c.PromptTokens > 0 {
			res.PromptTokens = c.PromptTokens
		}
	}
	if err := sc.Err(); err != nil {
		res.Err = err.Error()
	}
	res.Total = time.Since(start)
}

// Chunk is what the replay needs from one stream chunk.
type Chunk struct {
	HasOutput    bool // content, reasoning or a tool call
	PromptTokens int
}

// ParseChunk reads one SSE data payload. An empty first chunk (qk sends
// role "assistant" and empty content at once, before reading the prompt)
// does not count as output.
func ParseChunk(data []byte) Chunk {
	var v struct {
		Choices []struct {
			Delta struct {
				Content          string            `json:"content"`
				ReasoningContent string            `json:"reasoning_content"`
				Reasoning        string            `json:"reasoning"`
				ToolCalls        []json.RawMessage `json:"tool_calls"`
			} `json:"delta"`
		} `json:"choices"`
		Usage *struct {
			PromptTokens int `json:"prompt_tokens"`
		} `json:"usage"`
	}
	if json.Unmarshal(data, &v) != nil {
		return Chunk{}
	}
	var c Chunk
	for _, ch := range v.Choices {
		d := ch.Delta
		if d.Content != "" || d.ReasoningContent != "" || d.Reasoning != "" || len(d.ToolCalls) > 0 {
			c.HasOutput = true
		}
	}
	if v.Usage != nil {
		c.PromptTokens = v.Usage.PromptTokens
	}
	return c
}

func newLines(path string, offset int64) ([]string, int64) {
	// qk logs the request's summary before it sends the end of the stream,
	// but give the file a moment in case the write lands just after.
	time.Sleep(100 * time.Millisecond)
	f, err := os.Open(path)
	if err != nil {
		return nil, offset
	}
	defer func() { _ = f.Close() }() // opened read-only
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return nil, offset
	}
	b, err := io.ReadAll(f)
	if err != nil {
		return nil, offset
	}
	return strings.Split(strings.ReplaceAll(string(b), "\r\n", "\n"), "\n"), offset + int64(len(b))
}

var (
	reSummary = regexp.MustCompile(`request \d+: (\d+) prompt tokens, (\d+) read in ([\d.]+) s`)
	reDisk    = regexp.MustCompile(`read resumed from disk: (\d+) tokens already read`)
)

// ParseQKLog extracts qk's report for one request from the log lines it
// wrote while serving it. It returns nil if there is no summary line.
func ParseQKLog(lines []string) *QKRead {
	var r *QKRead
	disk := 0
	for _, l := range lines {
		if m := reDisk.FindStringSubmatch(l); m != nil {
			disk, _ = strconv.Atoi(m[1])
		}
		if m := reSummary.FindStringSubmatch(l); m != nil {
			p, _ := strconv.Atoi(m[1])
			rd, _ := strconv.Atoi(m[2])
			s, _ := strconv.ParseFloat(m[3], 64)
			r = &QKRead{Prompt: p, Read: rd, ReadSeconds: s, FromDisk: disk}
		}
	}
	return r
}

// Summary totals a replay.
type Summary struct {
	Requests     int
	Failed       int
	Prompt       int // prompt tokens (qk's count, or usage when no log)
	Read         int // tokens qk actually read (with a log)
	FromDisk     int
	ReadSeconds  float64
	FirstTokenS  float64 // sum of time to first token, over requests that had one
	NoOutput     int     // requests where no content, reasoning or tool call came
	TotalSeconds float64
	WithLog      bool
}

// Summarize totals results.
func Summarize(rs []Result) Summary {
	var s Summary
	for _, r := range rs {
		s.Requests++
		if r.Err != "" || r.Status != http.StatusOK {
			s.Failed++
		}
		if r.FirstToken > 0 {
			s.FirstTokenS += r.FirstToken.Seconds()
		} else if r.Err == "" {
			s.NoOutput++
		}
		s.TotalSeconds += r.Total.Seconds()
		if r.QK != nil {
			s.WithLog = true
			s.Prompt += r.QK.Prompt
			s.Read += r.QK.Read
			s.FromDisk += r.QK.FromDisk
			s.ReadSeconds += r.QK.ReadSeconds
		} else {
			s.Prompt += r.PromptTokens
		}
	}
	return s
}

// Reused is the share of prompt tokens qk did not have to read.
func (s Summary) Reused() float64 {
	if s.Prompt == 0 {
		return 0
	}
	return 1 - float64(s.Read)/float64(s.Prompt)
}

// Markdown writes the results as a table followed by the totals.
func Markdown(w io.Writer, label string, rs []Result) {
	fmt.Fprintf(w, "### %s\n\n", label)
	fmt.Fprintln(w, "| request | messages | tools | prompt tokens | read by qk | from disk | read s | first token s | total s | status |")
	fmt.Fprintln(w, "|---|---|---|---|---|---|---|---|---|---|")
	for _, r := range rs {
		prompt, read, disk, rs := strconv.Itoa(r.PromptTokens), "-", "-", "-"
		if r.QK != nil {
			prompt, read, disk = strconv.Itoa(r.QK.Prompt), strconv.Itoa(r.QK.Read), strconv.Itoa(r.QK.FromDisk)
			rs = fmt.Sprintf("%.1f", r.QK.ReadSeconds)
		}
		first := "-"
		if r.FirstToken > 0 {
			first = fmt.Sprintf("%.1f", r.FirstToken.Seconds())
		}
		status := strconv.Itoa(r.Status)
		if r.Err != "" {
			status += " " + truncate(r.Err, 60)
		}
		fmt.Fprintf(w, "| %s | %d | %d | %s | %s | %s | %s | %s | %.1f | %s |\n",
			r.File, r.Messages, r.Tools, prompt, read, disk, rs, first, r.Total.Seconds(), status)
	}
	s := Summarize(rs)
	fmt.Fprintln(w)
	if s.NoOutput > 0 {
		fmt.Fprintf(w, "%d request(s) produced no visible token (\"-\"), left out of the first-token sum.\n", s.NoOutput)
	}
	if s.WithLog {
		fmt.Fprintf(w, "Totals: %d requests (%d failed), %d prompt tokens, %d read by qk (%.1f %% reused), %d resumed from disk, %.1f s reading, %.1f s to first tokens, %.1f s in all.\n\n",
			s.Requests, s.Failed, s.Prompt, s.Read, 100*s.Reused(), s.FromDisk, s.ReadSeconds, s.FirstTokenS, s.TotalSeconds)
	} else {
		fmt.Fprintf(w, "Totals: %d requests (%d failed), %d prompt tokens, %.1f s to first tokens, %.1f s in all.\n\n",
			s.Requests, s.Failed, s.Prompt, s.FirstTokenS, s.TotalSeconds)
	}
}

func truncate(s string, n int) string {
	s = strings.ReplaceAll(s, "|", "/")
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
