package memory

import (
	"context"
	"fmt"
	"sync"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
)

// scriptedAnswer is one queued answer of EquipmentCommands.RequestTransport.
type scriptedAnswer struct {
	answer ports.TransportAnswer
	err    error
}

// CancelCall is one recorded CancelTransport call.
type CancelCall struct {
	RequestID string
	Key       string
}

// EquipmentCommands is a recording ports.EquipmentCommandPort double with
// scripted answers: Script queues one answer per RequestTransport call in
// order; an exhausted script accepts with a generated order id. Every call
// is recorded, and OnCall (when set) runs at the start of each call with
// the caller's ctx — the hook a test uses to prove the port is never
// called inside a unit of work.
type EquipmentCommands struct {
	mu      sync.Mutex
	script  []scriptedAnswer
	cancels []error
	reqs    []ports.TransportRequest
	cancel  []CancelCall
	// OnCall, when non-nil, runs at the start of every port call.
	OnCall func(ctx context.Context)
}

// NewEquipmentCommands constructs an empty double that accepts everything.
func NewEquipmentCommands() *EquipmentCommands { return &EquipmentCommands{} }

// Script queues the answer of the next not-yet-scripted RequestTransport call.
func (e *EquipmentCommands) Script(answer ports.TransportAnswer, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.script = append(e.script, scriptedAnswer{answer: answer, err: err})
}

// ScriptCancel queues the result of the next CancelTransport call.
func (e *EquipmentCommands) ScriptCancel(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.cancels = append(e.cancels, err)
}

// RequestTransport records the request and returns the next scripted answer.
func (e *EquipmentCommands) RequestTransport(ctx context.Context, r ports.TransportRequest) (ports.TransportAnswer, error) {
	if e.OnCall != nil {
		e.OnCall(ctx)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.reqs = append(e.reqs, r)
	if len(e.script) == 0 {
		return ports.TransportAnswer{OrderID: fmt.Sprintf("to-%d", len(e.reqs))}, nil
	}
	next := e.script[0]
	e.script = e.script[1:]
	return next.answer, next.err
}

// CancelTransport records the cancellation and returns the next scripted result.
func (e *EquipmentCommands) CancelTransport(ctx context.Context, transportRequestID, idempotencyKey string) error {
	if e.OnCall != nil {
		e.OnCall(ctx)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.cancel = append(e.cancel, CancelCall{RequestID: transportRequestID, Key: idempotencyKey})
	if len(e.cancels) == 0 {
		return nil
	}
	next := e.cancels[0]
	e.cancels = e.cancels[1:]
	return next
}

// Requests returns a copy of every RequestTransport call, in order.
func (e *EquipmentCommands) Requests() []ports.TransportRequest {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]ports.TransportRequest(nil), e.reqs...)
}

// Cancels returns a copy of every CancelTransport call, in order.
func (e *EquipmentCommands) Cancels() []CancelCall {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]CancelCall(nil), e.cancel...)
}
