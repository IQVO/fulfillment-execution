package materialflow

import (
	"context"
	"net/url"
)

// CancelTransport stub.
func (c *Client) CancelTransport(ctx context.Context, transportRequestID, idempotencyKey string) error {
	_ = url.PathEscape
	return nil
}
