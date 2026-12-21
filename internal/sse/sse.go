// Package sse reads server-sent events one event at a time, keeping the raw
// bytes so they can be relayed exactly as received.
package sse

import (
	"bufio"
	"bytes"
	"errors"
	"io"
)

// Event is one server-sent event.
type Event struct {
	// Raw holds the event lines as received, including line endings, without
	// the blank line that terminates the event.
	Raw []byte
	// Data is the concatenation of the event's data fields, joined by "\n".
	Data []byte
}

// Reader splits a stream into events.
type Reader struct {
	r *bufio.Reader
}

// NewReader wraps r.
func NewReader(r io.Reader) *Reader {
	return &Reader{r: bufio.NewReaderSize(r, 32<<10)}
}

// Next returns the next event. It returns io.EOF when the stream ends cleanly
// between events, and io.ErrUnexpectedEOF when it ends inside an event.
func (r *Reader) Next() (*Event, error) {
	var raw, data []byte
	hasData := false
	for {
		line, err := r.r.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := bytes.TrimRight(line, "\r\n")
			if len(trimmed) == 0 {
				if len(raw) == 0 {
					continue // extra blank lines between events
				}
				return &Event{Raw: raw, Data: data}, nil
			}
			raw = append(raw, line...)
			if v, ok := field(trimmed, "data"); ok {
				if hasData {
					data = append(data, '\n')
				}
				data = append(data, v...)
				hasData = true
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				if len(raw) == 0 {
					return nil, io.EOF
				}
				if bytes.HasSuffix(raw, []byte("\n")) {
					// Stream ended after a complete line but without the blank
					// line; accept the event rather than lose the last chunk.
					return &Event{Raw: raw, Data: data}, nil
				}
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
	}
}

func field(line []byte, name string) ([]byte, bool) {
	if !bytes.HasPrefix(line, []byte(name)) {
		return nil, false
	}
	rest := line[len(name):]
	if len(rest) == 0 {
		return nil, true
	}
	if rest[0] != ':' {
		return nil, false
	}
	rest = rest[1:]
	if len(rest) > 0 && rest[0] == ' ' {
		rest = rest[1:]
	}
	return rest, true
}

// IsDone reports whether the event is the OpenAI end-of-stream marker.
func (e *Event) IsDone() bool {
	return bytes.Equal(bytes.TrimSpace(e.Data), []byte("[DONE]"))
}
