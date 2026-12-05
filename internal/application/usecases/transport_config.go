package usecases

import (
	"errors"
	"fmt"
)

// TransportMode is MATERIAL_FLOW_CONTROL_MODE as the use cases see it
// (plan 05b, D2): injected config, never read from the environment here.
type TransportMode string

const (
	// TransportModeOff: the transport edge never engages — no command is
	// enqueued, no task enters AwaitingContainer; every task behaves
	// exactly as before plan 05b. The zero value means off.
	TransportModeOff TransportMode = "off"
	// TransportModeHTTP: the edge is live.
	TransportModeHTTP TransportMode = "http"
)

// ErrInvalidTransportMode is returned for a mode other than off|http.
var ErrInvalidTransportMode = errors.New("usecases: invalid transport mode")

// TransportConfig is the transport use cases' configuration.
type TransportConfig struct {
	Mode  TransportMode
	Retry TransportRetryConfig
}

// Enabled reports whether the edge is live (mode http).
func (c TransportConfig) Enabled() bool { return c.Mode == TransportModeHTTP }

// Validate refuses an unknown mode and, when the edge is live, a zero or
// negative retry value.
func (c TransportConfig) Validate() error {
	switch c.Mode {
	case "", TransportModeOff:
		return nil
	case TransportModeHTTP:
		return c.Retry.Validate()
	default:
		return fmt.Errorf("%w: %q", ErrInvalidTransportMode, c.Mode)
	}
}
