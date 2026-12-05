package main

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	inboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

// transportBootConfig is the validated material-flow-control edge config
// (plan 05b, D2, D7, Task 7). config.Mode is off unless
// MATERIAL_FLOW_CONTROL_MODE=http; permissive is NOT offered (a silent
// no-op on a request edge would strand AwaitingContainer tasks).
type transportBootConfig struct {
	config        usecases.TransportConfig
	baseURL       string
	consumerGroup string
	// pickStation is the goods-to-person station a released PICK whose wire
	// carries a container id is sent to (W0.3a). Empty: such a pick does not
	// engage the transport path, exactly as before.
	pickStation string
}

// parseTransportBootConfig validates MATERIAL_FLOW_CONTROL_MODE,
// MATERIAL_FLOW_CONTROL_BASE_URL (mandatory when http),
// MATERIAL_FLOW_CONTROL_CONSUMER_GROUP and the retry knobs
// TRANSPORT_MAX_ATTEMPTS, TRANSPORT_ATTEMPT_DEADLINE and
// TRANSPORT_RETRY_BACKOFF. Every problem names its variable; the retry
// knobs are checked in every mode so a typo fails before the flip, never
// at it. A zero or negative value is refused, never defaulted.
func parseTransportBootConfig(env func(string) string) (transportBootConfig, error) {
	cfg := transportBootConfig{
		baseURL:       strings.TrimSpace(env("MATERIAL_FLOW_CONTROL_BASE_URL")),
		pickStation:   strings.TrimSpace(env("MATERIAL_FLOW_CONTROL_PICK_STATION")),
		consumerGroup: inboundkafka.MaterialFlowConsumerGroup(strings.TrimSpace(env("MATERIAL_FLOW_CONTROL_CONSUMER_GROUP"))),
	}
	var errs []error
	switch mode := strings.ToLower(strings.TrimSpace(env("MATERIAL_FLOW_CONTROL_MODE"))); mode {
	case "", string(usecases.TransportModeOff):
		cfg.config.Mode = usecases.TransportModeOff
	case string(usecases.TransportModeHTTP):
		cfg.config.Mode = usecases.TransportModeHTTP
		if err := checkTransportBaseURL(cfg.baseURL); err != nil {
			errs = append(errs, err)
		}
	default:
		errs = append(errs, fmt.Errorf("unknown MATERIAL_FLOW_CONTROL_MODE %q: want off or http (permissive is not offered on a request edge)", mode))
	}
	retry, err := parseTransportRetry(env)
	cfg.config.Retry = retry
	if err != nil {
		errs = append(errs, err)
	}
	return cfg, errors.Join(errs...)
}

// checkTransportBaseURL refuses a base URL that can only fail at request
// time: it must be an http or https URL with a host.
func checkTransportBaseURL(raw string) error {
	if raw == "" {
		return errors.New("MATERIAL_FLOW_CONTROL_BASE_URL is required when MATERIAL_FLOW_CONTROL_MODE=http")
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("MATERIAL_FLOW_CONTROL_BASE_URL %q must be an http or https URL with a host", raw)
	}
	return nil
}

// parseTransportRetry reads the three D7 knobs over the Q1 defaults.
func parseTransportRetry(env func(string) string) (usecases.TransportRetryConfig, error) {
	retry := usecases.DefaultTransportRetryConfig()
	var errs []error
	if v := strings.TrimSpace(env("TRANSPORT_MAX_ATTEMPTS")); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			errs = append(errs, fmt.Errorf("TRANSPORT_MAX_ATTEMPTS %q: want an integer >= 1", v))
		} else {
			retry.MaxAttempts = n
		}
	}
	if v := strings.TrimSpace(env("TRANSPORT_ATTEMPT_DEADLINE")); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("TRANSPORT_ATTEMPT_DEADLINE %q: want a positive duration", v))
		} else {
			retry.AttemptDeadline = d
		}
	}
	if v := strings.TrimSpace(env("TRANSPORT_RETRY_BACKOFF")); v != "" {
		steps, err := parseBackoffCSV(v)
		if err != nil {
			errs = append(errs, err)
		} else {
			retry.NewAttemptBackoff = steps
		}
	}
	if len(errs) == 0 && len(retry.NewAttemptBackoff) < retry.MaxAttempts-1 {
		errs = append(errs, fmt.Errorf("TRANSPORT_RETRY_BACKOFF has %d steps, needs at least TRANSPORT_MAX_ATTEMPTS-1 = %d", len(retry.NewAttemptBackoff), retry.MaxAttempts-1))
	}
	return retry, errors.Join(errs...)
}

// parseBackoffCSV parses "30s,2m,10m": every step a positive duration.
func parseBackoffCSV(v string) ([]time.Duration, error) {
	var steps []time.Duration
	for _, part := range strings.Split(v, ",") {
		d, err := time.ParseDuration(strings.TrimSpace(part))
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("TRANSPORT_RETRY_BACKOFF step %q: want a positive duration (CSV like 30s,2m,10m)", strings.TrimSpace(part))
		}
		steps = append(steps, d)
	}
	return steps, nil
}
