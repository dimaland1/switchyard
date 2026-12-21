package record

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSaveNumbersInOrderAndContinues(t *testing.T) {
	dir := t.TempDir()
	r, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{`{"a":1}`, `{"a":2}`} {
		if _, err := r.Save("id", []byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	// A new recorder on the same directory continues the numbering.
	r2, _ := New(dir)
	name, _ := r2.Save("id", []byte(`{"a":3}`))
	files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	if len(files) != 3 || name[:5] != "00003" {
		t.Fatalf("files %v, last %s", files, name)
	}
	b, _ := os.ReadFile(filepath.Join(dir, name))
	if string(b) != `{"a":3}` {
		t.Fatalf("content %s", b)
	}
	if tmp, _ := filepath.Glob(filepath.Join(dir, "*.tmp")); len(tmp) != 0 {
		t.Fatal("temporary files left behind")
	}
}
