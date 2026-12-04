package materialflow

import (
	"context"
	"encoding/json"
	"net/url"
	"strings"
)

// CancelTransport posts the (empty-bodied) cancellation of one request id
// under the caller's key. 200 and 202 (cancelled now / cancel requested; a
// replay included) are success. A 404 transport-request-not-found is NOT an
// answer (the cancel can race ahead of the request): it is transient, so the
// dispatcher keeps the row. The 409 transport-not-cancellable and
// transport-ended are answers (ports.CancelRefusedError); a 2xx that is not
// the order view is transient too. The other refusals: see cancelError.
func (c *Client) CancelTransport(ctx context.Context, transportRequestID, idempotencyKey string) error {
	endpoint := c.baseURL + "/transport-requests/" + url.PathEscape(transportRequestID) + "/cancellation"
	status, body, err := c.post(ctx, endpoint, nil, idempotencyKey)
	if err != nil {
		return err
	}
	if status < 200 || status > 299 {
		return cancelError(status, body)
	}
	var view orderView
	if json.Unmarshal(body, &view) != nil || strings.TrimSpace(view.TransportOrderID) == "" {
		return unavailable("cancellation status %d without a transport_order_id", status)
	}
	return nil
}
