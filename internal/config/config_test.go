package config

import (
	"strings"
	"testing"
	"time"
)

func TestParseDefaults(t *testing.T) {
	c, err := Parse([]byte(`
backends:
  - name: qk
    base_url: http://localhost:8081/v1
    first_byte_timeout: 3m
models:
  - name: qwen
    targets:
      - {backend: qk, model: qwen4-35b-a3b}
`))
	if err != nil {
		t.Fatal(err)
	}
	if c.Listen != ":4000" || c.MaxBodyBytes != 4<<20 {
		t.Fatalf("defaults not applied: %+v", c)
	}
	b := c.Backends[0]
	if b.FirstByteTimeout != 3*time.Minute || b.ConnectTimeout != 5*time.Second || !b.WantsStreamUsage() {
		t.Fatalf("backend defaults: %+v", b)
	}
}

func TestValidate(t *testing.T) {
	_, err := Parse([]byte(`
backends:
  - name: a
    base_url: http://a/v1
  - name: a
    base_url: http://b/v1
models:
  - name: m
    targets:
      - {backend: missing, model: x}
  - name: empty
`))
	if err == nil {
		t.Fatal("expected errors")
	}
	for _, want := range []string{`duplicate backend "a"`, `unknown backend "missing"`, `model "empty" has no targets`} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("missing %q in %v", want, err)
		}
	}
}

func TestUnknownField(t *testing.T) {
	if _, err := Parse([]byte("listen: :1\nbakends: []\n")); err == nil {
		t.Fatal("a misspelled key must be rejected")
	}
}

func TestExampleConfigIsValid(t *testing.T) {
	if _, err := Load("../../switchyard.example.yaml"); err != nil {
		t.Fatal(err)
	}
}

func TestEnvExpansion(t *testing.T) {
	t.Setenv("SY_TEST_DB", "postgres://u:p@db/sy")
	c, err := Parse([]byte(`
database: {url: "${SY_TEST_DB}"}
backends: [{name: a, base_url: "http://a/v1?x=$notexpanded"}]
models: [{name: m, targets: [{backend: a, model: x}]}]
`))
	if err != nil {
		t.Fatal(err)
	}
	if c.Database.URL != "postgres://u:p@db/sy" || c.Backends[0].BaseURL != "http://a/v1?x=$notexpanded" {
		t.Fatalf("got %q %q", c.Database.URL, c.Backends[0].BaseURL)
	}
}
