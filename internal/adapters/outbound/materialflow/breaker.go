package materialflow

import (
	"context"
	"errors"
	"fmt"
	"time"

	gobreaker "github.com/sony/gobreaker/v2"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/resilience"
)

// DependencyName labels this breaker's circuit_breaker_state series.
const DependencyName = "material-flow-control"

// BreakerClient wraps Client with ONE circuit breaker for the dependency
// (both methods). Unlike inventorystorage's it does not retry inside a call:
// the transport dispatcher owns the same-id, same-key retry schedule and the
// attempt deadline (D7), so one failing call is one HTTP request. An open
// breaker is ports.ErrTransportUnavailable (transient: the dispatcher backs
// off and retries the same id and key). The pattern is ported from
// inventorystorage/breaker.go because that one is typed to its own port
// (FLEET ITEM: extract a generic breaker wrapper into internal/resilience).
type BreakerClient struct {
	breaker *gobreaker.CircuitBreaker[struct{}]
	inner   *Client
}

var _ ports.EquipmentCommandPort = (*BreakerClient)(nil)

// NewBreakerClient builds a BreakerClient around inner. recorder may be nil.
func NewBreakerClient(inner *Client, recorder resilience.StateRecorder) *BreakerClient {
	return NewBreakerClientWithTimeout(inner, recorder, resilience.DefaultTimeout)
}

// NewBreakerClientWithTimeout is NewBreakerClient with an explicit breaker
// cooldown, for tests.
func NewBreakerClientWithTimeout(inner *Client, recorder resilience.StateRecorder, cooldown time.Duration) *BreakerClient {
	return &BreakerClient{
		breaker: gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{
			Name:        DependencyName,
			MaxRequests: resilience.DefaultMaxRequests,
			Interval:    resilience.DefaultInterval,
			Timeout:     cooldown,
			ReadyToTrip: resilience.ReadyToTrip,
			// The caller giving up, and a business answer (a refusal, a
			// cancel answer: the dependency replied), are not the
			// dependency failing.
			IsExcluded: func(err error) bool {
				return errors.Is(err, context.Canceled) || errors.Is(err, errRacingCancel) ||
					errors.Is(err, ports.ErrTransportRefusedFinal) || errors.Is(err, ports.ErrTransportRefusedOutcome)
			},
			OnStateChange: resilience.RecordStateChange(DependencyName, recorder),
		}),
		inner: inner,
	}
}

// RequestTransport calls the inner client through the breaker.
func (c *BreakerClient) RequestTransport(ctx context.Context, r ports.TransportRequest) (ports.TransportAnswer, error) {
	var answer ports.TransportAnswer
	err := c.execute(ctx, func(ctx context.Context) error {
		var err error
		answer, err = c.inner.RequestTransport(ctx, r)
		return err
	})
	return answer, err
}

// CancelTransport calls the inner client through the breaker.
func (c *BreakerClient) CancelTransport(ctx context.Context, transportRequestID, idempotencyKey string) error {
	return c.execute(ctx, func(ctx context.Context) error {
		return c.inner.CancelTransport(ctx, transportRequestID, idempotencyKey)
	})
}

func (c *BreakerClient) execute(ctx context.Context, call func(context.Context) error) error {
	callCtx, cancel := resilience.CallTimeout(ctx, DefaultTimeout)
	defer cancel()
	_, err := c.breaker.Execute(func() (struct{}, error) { return struct{}{}, call(callCtx) })
	if errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests) {
		return fmt.Errorf("%w: circuit breaker %s: %w", ports.ErrTransportUnavailable, DependencyName, err)
	}
	return err
}
