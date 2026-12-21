package sse

import (
	"errors"
	"io"
	"strings"
	"testing"
)

func TestReader(t *testing.T) {
	stream := "data: {\"a\":1}\n\n" +
		": comment\r\nevent: x\r\ndata: line1\r\ndata: line2\r\n\r\n" +
		"\n\n" +
		"data: [DONE]\n\n"
	r := NewReader(strings.NewReader(stream))

	ev, err := r.Next()
	if err != nil || string(ev.Data) != `{"a":1}` || string(ev.Raw) != "data: {\"a\":1}\n" {
		t.Fatalf("event 1: %q %v", ev, err)
	}
	ev, err = r.Next()
	if err != nil || string(ev.Data) != "line1\nline2" {
		t.Fatalf("event 2: %q %v", ev.Data, err)
	}
	if !strings.HasPrefix(string(ev.Raw), ": comment\r\n") {
		t.Fatalf("raw lines not preserved: %q", ev.Raw)
	}
	ev, err = r.Next()
	if err != nil || !ev.IsDone() {
		t.Fatalf("event 3: %v %v", ev, err)
	}
	if _, err = r.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("want EOF, got %v", err)
	}
}

func TestReaderTruncated(t *testing.T) {
	r := NewReader(strings.NewReader("data: {\"a\""))
	if _, err := r.Next(); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("want ErrUnexpectedEOF, got %v", err)
	}
	// A last event without its blank line is still delivered.
	r = NewReader(strings.NewReader("data: x\n"))
	if ev, err := r.Next(); err != nil || string(ev.Data) != "x" {
		t.Fatalf("got %v %v", ev, err)
	}
}

func TestLongLine(t *testing.T) {
	long := strings.Repeat("y", 200_000)
	r := NewReader(strings.NewReader("data: " + long + "\n\n"))
	ev, err := r.Next()
	if err != nil || len(ev.Data) != len(long) {
		t.Fatalf("long line: %v len=%d", err, len(ev.Data))
	}
}
