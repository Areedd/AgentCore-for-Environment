package kernel

import (
	"context"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

type scopeObservingRecorder struct {
	*tracetest.SpanRecorder
	t *testing.T
}

func (r *scopeObservingRecorder) OnStart(parent context.Context, span sdktrace.ReadWriteSpan) {
	if scope, ok := FromContext(parent); ok && (scope.StdCtx() == nil || scope.Budget == nil) {
		r.t.Error("tracer observed a partially initialized scope")
	}
	r.SpanRecorder.OnStart(parent, span)
}

func TestOTelSpanParentageAttributesAndEndAfterCleanup(t *testing.T) {
	recorder := &scopeObservingRecorder{SpanRecorder: tracetest.NewSpanRecorder(), t: t}
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder), sdktrace.WithSampler(sdktrace.AlwaysSample()))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	root, err := NewRoot(context.Background(), scopeOptions(ScopeRoot), provider.Tracer("kernel-test"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Dispose(nil) })
	child := root.Fork(ScopeOptions{Metadata: ScopeMetadata{Kind: ScopeTurn, SessionID: "s-1", TurnID: 42}})
	leaf := child.Fork(ScopeOptions{Metadata: ScopeMetadata{Kind: ScopeToolCall, CallID: "c-1"}})
	rootTrace, childTrace, leafTrace := root.TraceContext(), child.TraceContext(), leaf.TraceContext()
	if rootTrace.TraceID == "" || rootTrace.TraceID != childTrace.TraceID || rootTrace.TraceID != leafTrace.TraceID || rootTrace.SpanID == childTrace.SpanID {
		t.Fatal("trace identity was not propagated with distinct child spans")
	}
	if trace.SpanContextFromContext(leaf.StdCtx()).SpanID().String() != leafTrace.SpanID {
		t.Fatal("standard context lacks current span")
	}
	var cleaned bool
	root.Effect(func() {
		if len(recorder.Ended()) != 2 {
			t.Error("descendant spans must end before parent cleanup")
		}
		cleaned = true
	})
	root.Cancel(ErrUserInterrupt)
	if len(recorder.Ended()) != 0 {
		t.Fatal("Cancel ended spans before cleanup")
	}
	root.Dispose(ErrShutdown)
	ended := recorder.Ended()
	if !cleaned || len(ended) != 3 {
		t.Fatalf("ended spans = %d, cleaned = %v", len(ended), cleaned)
	}
	if ended[0].SpanContext().SpanID().String() != leafTrace.SpanID || ended[0].Parent().SpanID().String() != childTrace.SpanID || ended[1].Parent().SpanID().String() != rootTrace.SpanID {
		t.Fatal("wrong span parentage or ending order")
	}
	for _, span := range ended {
		attrs := map[string]string{}
		for _, attr := range span.Attributes() {
			attrs[string(attr.Key)] = attr.Value.AsString()
		}
		if attrs["scope"] == "" || attrs["id"] == "" || attrs["cancel.cause"] != ErrUserInterrupt.Error() || len(span.Events()) == 0 {
			t.Fatalf("missing scope attributes or original cancellation cause: %v", attrs)
		}
	}
	root.Dispose(nil)
	if len(recorder.Ended()) != 3 {
		t.Fatal("span ended more than once")
	}
}
