package mcp

import (
	"context"
	"sync"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

// registeredTools bounds span names: a tool name is client-chosen.
var registeredTools sync.Map

// traceToolCalls opens one span per tools/call, including calls the SDK
// refuses before a handler runs. Error text is never recorded: it can quote
// the arguments.
func traceToolCalls(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		if method != "tools/call" {
			return next(ctx, method, req)
		}
		name := "unknown"
		if p, ok := req.GetParams().(*mcp.CallToolParamsRaw); ok && p != nil {
			if _, known := registeredTools.Load(p.Name); known {
				name = p.Name
			}
		}
		ctx, span := otel.Tracer(tracerName).Start(ctx, "mcp.tool "+name)
		span.SetAttributes(attribute.String("mcp.tool.name", name))
		defer span.End()

		res, err := next(ctx, method, req)
		refused, ok := res.(*mcp.CallToolResult)
		if err != nil || (ok && refused != nil && refused.IsError) {
			span.SetStatus(codes.Error, "tool call failed")
		}
		return res, err
	}
}
