// Package materialflow is the outbound adapter of ports.EquipmentCommandPort:
// the REST client of material-flow-control's relationship-1 interface (the
// WES's one door to the WCS). Requests are POST /transport-requests under an
// Idempotency-Key; every answer is mapped to its REPLAY CLASS in the pinned
// OpenAPI (problem.go): FINAL, OUTCOME or RETRYABLE (ports.ErrTransportUnavailable).
// Retries belong to the dispatcher (same id and key until the attempt
// deadline), not to this package.
package materialflow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
)

// DefaultTimeout bounds one request.
const DefaultTimeout = 5 * time.Second

// maxResponseBody caps how much of a success body is read.
const maxResponseBody = 1 << 20

// HTTPDoer is the subset of *http.Client this adapter depends on.
type HTTPDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Client calls material-flow-control over plain net/http.
type Client struct {
	baseURL string
	doer    HTTPDoer
}

var _ ports.EquipmentCommandPort = (*Client)(nil)

// NewClient builds a Client against baseURL (MATERIAL_FLOW_CONTROL_BASE_URL).
// A nil doer defaults to an *http.Client with DefaultTimeout that never
// follows a redirect (a 3xx on a POST would be replayed as a GET).
func NewClient(baseURL string, doer HTTPDoer) *Client {
	if doer == nil {
		doer = &http.Client{
			Transport:     otelhttp.NewTransport(http.DefaultTransport),
			Timeout:       DefaultTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	return &Client{baseURL: strings.TrimRight(baseURL, "/"), doer: doer}
}

// transportRequestBody is the contract body (snake_case, all fields required).
type transportRequestBody struct {
	TransportRequestID string `json:"transport_request_id"`
	ContainerID        string `json:"container_id"`
	Source             string `json:"source"`
	Destination        string `json:"destination"`
	Purpose            string `json:"purpose"`
	Priority           string `json:"priority"`
	DueBy              string `json:"due_by"`
}

// orderView is the part of the TransportOrder answer this client reads.
type orderView struct {
	TransportOrderID string `json:"transport_order_id"`
}

// RequestTransport posts the request. A 2xx carrying a transport_order_id is
// the acceptance (a replayed answer included). A 2xx without one is
// ports.ErrTransportUnavailable, never a success. Refusals: see createError.
func (c *Client) RequestTransport(ctx context.Context, r ports.TransportRequest) (ports.TransportAnswer, error) {
	payload, err := json.Marshal(transportRequestBody{
		TransportRequestID: r.RequestID, ContainerID: r.ContainerID, Source: r.Source, Destination: r.Destination,
		Purpose: r.Purpose, Priority: r.Priority, DueBy: r.DueBy.UTC().Format(time.RFC3339),
	})
	if err != nil {
		return ports.TransportAnswer{}, fmt.Errorf("materialflow: encode request: %w", err)
	}
	status, body, err := c.post(ctx, c.baseURL+"/transport-requests", payload, r.IdempotencyKey)
	if err != nil {
		return ports.TransportAnswer{}, err
	}
	if status < 200 || status > 299 {
		return ports.TransportAnswer{}, createError(status, body)
	}
	var view orderView
	if json.Unmarshal(body, &view) != nil || strings.TrimSpace(view.TransportOrderID) == "" {
		return ports.TransportAnswer{}, unavailable("status %d without a transport_order_id", status)
	}
	return ports.TransportAnswer{OrderID: view.TransportOrderID}, nil
}

// post sends one JSON POST and returns the status and the (bounded) body. A
// transport failure (dial refused, timeout, reset) is ErrTransportUnavailable.
func (c *Client) post(ctx context.Context, endpoint string, payload []byte, key string) (int, []byte, error) {
	var reader io.Reader
	if payload != nil {
		reader = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, reader)
	if err != nil {
		return 0, nil, fmt.Errorf("materialflow: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Idempotency-Key", key)
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))

	resp, err := c.doer.Do(req)
	if err != nil {
		return 0, nil, unavailableCause(err, "%s", urlErrorText(err))
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBody))
	if err != nil {
		return 0, nil, unavailableCause(err, "read response: %s", urlErrorText(err))
	}
	return resp.StatusCode, body, nil
}

// urlErrorText is a transport error's text without the request URL's query.
func urlErrorText(err error) string {
	var ue *url.Error
	if errors.As(err, &ue) {
		return fmt.Sprintf("%s: %v", ue.Op, ue.Err)
	}
	return err.Error()
}
