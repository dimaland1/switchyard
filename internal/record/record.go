// Package record writes chat completion requests to disk, as clients sent
// them, so that a real session can be replayed later (cmd/qkreplay).
//
// Recordings contain everything the client sent: prompts, file contents,
// paths. They are meant for local measurement and must not be published.
package record

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Recorder writes one JSON file per request, numbered in arrival order.
type Recorder struct {
	dir string
	mu  sync.Mutex
	seq int
}

// New creates the directory if needed. Numbering continues after the files
// already there, so a restarted gateway appends to the same recording.
func New(dir string) (*Recorder, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	existing, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return nil, err
	}
	return &Recorder{dir: dir, seq: len(existing)}, nil
}

// Save writes the body under the next number. The file is written under a
// temporary name and renamed, so a reader never sees half a request.
func (r *Recorder) Save(requestID string, body []byte) (string, error) {
	r.mu.Lock()
	r.seq++
	n := r.seq
	r.mu.Unlock()
	name := fmt.Sprintf("%05d-%s.json", n, time.Now().UTC().Format("150405.000"))
	path := filepath.Join(r.dir, name)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, body, 0o600); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, path); err != nil {
		return "", err
	}
	_ = requestID // kept in the gateway's log line, which names the file
	return name, nil
}
