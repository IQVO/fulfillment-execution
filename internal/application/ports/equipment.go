package ports

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// EquipmentCommandPort is the anti-corruption-layer seam toward the WCS
// tier. The only door is material-flow-control (WCS context map
// relationship 1): this port speaks in transports of containers between
// locations, and none of the equipment vocabulary behind that door (chutes,
// diverts, shuttles, drive-unit ids) is permitted to leak into Task,
// Package or Station.
//
// Plan 05b is the scoping ADR-0012 waited for: the port gains its first
// two methods, and the outbound REST adapter (internal/adapters/outbound/
// materialflow, Task 4) implements them. Neither method is ever called
// inside a unit of work: use cases enqueue transport commands and only the
// dispatcher calls the port (plan 05b, D10).
type EquipmentCommandPort interface {
	// RequestTransport asks MFC to move a container. The request id and the
	// idempotency key are the caller's: a transient failure retries the
	// SAME ones, a refusal never does (P4-R21/P4-R22).
	RequestTransport(ctx context.Context, r TransportRequest) (TransportAnswer, error)
	// CancelTransport asks MFC to cancel the transport of a request id
	// under the given idempotency key.
	CancelTransport(ctx context.Context, transportRequestID string, idempotencyKey string) error
}

// Transport purposes of MFC's relationship-1 contract this service uses.
const (
	TransportPurposePick      = "PICK"
	TransportPurposeReplenish = "REPLENISH"
	TransportPurposeReturn    = "RETURN"
)

// Transport priorities of the contract.
const (
	TransportPriorityNormal = "NORMAL"
	TransportPriorityUrgent = "URGENT"
)

// TransportRequest is one transport request on the wire: the container,
// where it comes from and goes to, why, how urgent and by when. RequestID
// is <taskId>-attempt-<n>; IdempotencyKey is one key per attempt.
type TransportRequest struct {
	RequestID      string
	ContainerID    string
	Source         string
	Destination    string
	Purpose        string
	Priority       string
	DueBy          time.Time
	IdempotencyKey string
}

// TransportAnswer is MFC's acceptance of a request: the transport order id.
type TransportAnswer struct {
	OrderID string
}

var (
	// ErrTransportRefusedFinal matches (errors.Is) every FINAL refusal:
	// 400, 409 and 410 — the request or the wiring is wrong, nothing is
	// retried. The concrete value is a TransportRefusedFinalError.
	ErrTransportRefusedFinal = errors.New("transport refused: final")
	// ErrTransportRefusedOutcome matches (errors.Is) every OUTCOME
	// refusal (422): the answer to that request id is final, only a NEW
	// id may be tried. The concrete value is a TransportRefusedOutcomeError.
	ErrTransportRefusedOutcome = errors.New("transport refused: outcome")
	// ErrTransportUnavailable is the transient class (RETRYABLE: 5xx, 503,
	// 408/429, timeout, refused connection): retry the SAME request id and
	// the SAME key until the attempt deadline.
	ErrTransportUnavailable = errors.New("transport unavailable")
)

// TransportRefusedFinalError is a FINAL refusal carrying the problem code
// (bad-request, invalid-parameter, transport-request-conflict,
// transport-request-expired, idempotency-key-*, ...).
type TransportRefusedFinalError struct {
	Code   string
	Detail string
}

func (e TransportRefusedFinalError) Error() string {
	return fmt.Sprintf("transport refused: final: %s", e.Code)
}

// Is makes errors.Is(err, ErrTransportRefusedFinal) true for the class.
func (e TransportRefusedFinalError) Is(target error) bool { return target == ErrTransportRefusedFinal }

// TransportRefusedOutcomeError is an OUTCOME refusal (422) carrying MFC's reason
// (UNKNOWN_CONTAINER, CONTAINER_BUSY, DESTINATION_UNREACHABLE,
// SUBSYSTEM_UNAVAILABLE).
type TransportRefusedOutcomeError struct {
	Reason string
	Detail string
}

func (e TransportRefusedOutcomeError) Error() string {
	return fmt.Sprintf("transport refused: outcome: %s", e.Reason)
}

// Is makes errors.Is(err, ErrTransportRefusedOutcome) true for the class.
func (e TransportRefusedOutcomeError) Is(target error) bool {
	return target == ErrTransportRefusedOutcome
}

// CancelRefusedError is MFC's ANSWER to a cancellation (409
// transport-not-cancellable / transport-ended): not a failure, the cancel is
// over and MFC's facts stay authoritative. It matches
// ErrTransportRefusedFinal so the dispatcher closes the command row.
type CancelRefusedError struct {
	Code   string
	Detail string
}

func (e CancelRefusedError) Error() string {
	return fmt.Sprintf("transport cancel refused: %s", e.Code)
}

// Is makes errors.Is(err, ErrTransportRefusedFinal) true: an answer, never retried.
func (e CancelRefusedError) Is(target error) bool { return target == ErrTransportRefusedFinal }
