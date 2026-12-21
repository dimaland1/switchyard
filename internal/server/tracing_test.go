package server

import (
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/dimaland1/switchyard/internal/mockllm"
)

// A request that falls back produces one server span with two attempt spans,
// joins the caller's trace, and passes the trace on to the backend.
func TestTracing(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	prevTP, prevProp := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTracerProvider(prevTP); otel.SetTextMapPropagator(prevProp) })

	sec, surl := startMock(t, mockllm.Options{Name: "secondary"})
	gw := startGateway(t, twoBackends(deadURL(t), "", surl))

	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	resp := post(t, gw, simple, "traceparent", "00-"+traceID+"-00f067aa0ba902b7-01")
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	resp.Body.Close()

	var server trace.SpanContext
	var attempts []sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		switch s.Name() {
		case "POST /v1/chat/completions":
			server = s.SpanContext()
			if s.Parent().TraceID().String() != traceID {
				t.Fatalf("server span did not join the caller's trace: %s", s.Parent().TraceID())
			}
		case "backend attempt":
			attempts = append(attempts, s)
		}
	}
	if !server.IsValid() || len(attempts) != 2 {
		t.Fatalf("server span %v, %d attempt spans", server.IsValid(), len(attempts))
	}
	backends := []string{}
	for _, a := range attempts {
		if a.Parent().SpanID() != server.SpanID() {
			t.Fatal("attempt span is not a child of the server span")
		}
		for _, kv := range a.Attributes() {
			if kv.Key == "switchyard.backend" {
				backends = append(backends, kv.Value.AsString())
			}
		}
	}
	if strings.Join(backends, ",") != "primary,secondary" {
		t.Fatalf("attempts on %v", backends)
	}
	if attempts[0].Status().Code != codes.Error || attempts[1].Status().Code == codes.Error {
		t.Fatalf("statuses %v %v", attempts[0].Status(), attempts[1].Status())
	}

	_, hdr := sec.LastRequest()
	if tp := hdr.Get("Traceparent"); !strings.Contains(tp, traceID) || !strings.Contains(tp, attempts[1].SpanContext().SpanID().String()) {
		t.Fatalf("backend got traceparent %q, want trace %s under the attempt span", tp, traceID)
	}
}
