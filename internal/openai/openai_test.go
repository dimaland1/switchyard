package openai

import (
	"encoding/json"
	"testing"
)

func TestParseRequest(t *testing.T) {
	r, err := ParseRequest([]byte(`{"model":"m","messages":[],"stream":true,"temperature":0,
		"stream_options":{"include_usage":true}}`))
	if err != nil {
		t.Fatal(err)
	}
	if r.Model != "m" || !r.Stream || !r.IncludeUsage || r.Temperature == nil || *r.Temperature != 0 {
		t.Fatalf("unexpected parse: %+v", r)
	}
}

func TestParseRequestErrors(t *testing.T) {
	for name, body := range map[string]string{
		"not json":       `{`,
		"array":          `[]`,
		"null":           `null`,
		"no model":       `{"messages":[]}`,
		"no messages":    `{"model":"m"}`,
		"bad stream":     `{"model":"m","messages":[],"stream":"yes"}`,
		"bad model type": `{"model":3,"messages":[]}`,
	} {
		if _, err := ParseRequest([]byte(body)); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestEncodeKeepsUnknownFieldsAndRewritesModel(t *testing.T) {
	in := `{"model":"public","messages":[{"role":"user","content":"hi"}],
		"tools":[{"type":"function","function":{"name":"get_weather","parameters":{"type":"object"}}}],
		"tool_choice":"auto","vendor_field":{"x":[1,2]}}`
	r, err := ParseRequest([]byte(in))
	if err != nil {
		t.Fatal(err)
	}
	out, err := r.Encode("upstream-7b", true)
	if err != nil {
		t.Fatal(err)
	}
	var got, want map[string]any
	_ = json.Unmarshal(out, &got)
	_ = json.Unmarshal([]byte(in), &want)
	want["model"] = "upstream-7b"
	if !jsonEqual(got, want) {
		t.Fatalf("got %s", out)
	}
	if _, ok := got["stream_options"]; ok {
		t.Fatal("stream_options must not be added to a non-streaming request")
	}
}

func TestEncodeForcesUsageOnStreams(t *testing.T) {
	r, _ := ParseRequest([]byte(`{"model":"m","messages":[],"stream":true,"stream_options":{"other":1}}`))
	out, _ := r.Encode("u", true)
	var got struct {
		StreamOptions map[string]any `json:"stream_options"`
	}
	_ = json.Unmarshal(out, &got)
	if got.StreamOptions["include_usage"] != true || got.StreamOptions["other"] != float64(1) {
		t.Fatalf("got %s", out)
	}
	out, _ = r.Encode("u", false)
	var off struct {
		StreamOptions map[string]any `json:"stream_options"`
	}
	_ = json.Unmarshal(out, &off)
	if _, ok := off.StreamOptions["include_usage"]; ok {
		t.Fatalf("include_usage forced although disabled: %s", out)
	}
}

func TestUsage(t *testing.T) {
	u := UsageFromBody([]byte(`{"choices":[],"usage":{"prompt_tokens":3,"completion_tokens":4}}`))
	if u == nil || u.TotalTokens != 7 {
		t.Fatalf("got %+v", u)
	}
	if UsageFromBody([]byte(`{"choices":[{"delta":{"content":"x"}}]}`)) != nil {
		t.Fatal("no usage expected")
	}
	if !IsUsageOnlyChunk([]byte(`{"choices":[],"usage":{"prompt_tokens":1}}`)) {
		t.Fatal("usage-only chunk not detected")
	}
	if IsUsageOnlyChunk([]byte(`{"choices":[{"index":0}],"usage":{"prompt_tokens":1}}`)) {
		t.Fatal("chunk with choices is not usage-only")
	}
}

func jsonEqual(a, b any) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return string(x) == string(y)
}
