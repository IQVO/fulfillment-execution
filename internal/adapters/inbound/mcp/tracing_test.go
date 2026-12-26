package mcp_test

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	inboundmcp "github.com/claudioed/fulfillment-execution/internal/adapters/inbound/mcp"
)

// recordToolSpans installs an in-memory recorder and the W3C propagator, and
// leaves no-op globals behind.
func recordToolSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(noop.NewTracerProvider())
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	})
	return rec
}

// An unknown tool never reaches a handler: it still gets a span, and the
// client-chosen name stays out of it.
func TestToolCallSpans_CoverRefusedCallsWithBoundedNames(t *testing.T) {
	rec := recordToolSpans(t)
	srv := httptest.NewServer(inboundmcp.Handler(inboundmcp.NewServer(inboundmcp.Deps{})))
	defer srv.Close()
	ctx := context.Background()
	session, err := sdk.NewClient(&sdk.Implementation{Name: "t", Version: "1"}, nil).
		Connect(ctx, &sdk.StreamableClientTransport{Endpoint: srv.URL}, nil)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = session.Close() }()

	res, err := session.CallTool(ctx, &sdk.CallToolParams{Name: "jane@example.com"})
	if err == nil && !res.IsError {
		t.Fatal("want the unknown tool refused")
	}
	var found bool
	for _, s := range rec.Ended() {
		if strings.Contains(s.Name()+s.Status().Description, "jane") {
			t.Fatalf("client text in span %q %q", s.Name(), s.Status().Description)
		}
		if s.Name() == "mcp.tool unknown" {
			found = s.Status().Code == codes.Error
		}
	}
	if !found {
		t.Fatal("no failed span for the refused call")
	}
}
