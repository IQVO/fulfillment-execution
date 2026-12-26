package kafka

import (
	"context"
	"errors"
	"fmt"
	"regexp"

	"github.com/claudioed/fulfillment-execution/internal/application/errdesc"

	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// errPayloadContract is the fixed reason logged and spanned for a WorkReleased
// block that breaks the contract: the cause quotes payload values, so it
// never reaches a log or a span, and x-dlq-error redacts the quoted values.
var errPayloadContract = errors.New("invalid WorkReleased payload block")

type contractError struct{ cause error }

func (e contractError) Error() string        { return e.cause.Error() }
func (e contractError) Unwrap() error        { return e.cause }
func (e contractError) Is(target error) bool { return target == errPayloadContract }

// describe is the text of err that may reach a log or a span.
func describe(err error) string {
	var pg *pgconn.PgError
	switch {
	case errors.As(err, &pg):
		// The server message can quote row values.
		return fmt.Sprintf("database error (SQLSTATE %s)", pg.Code)
	case errors.Is(err, errPayloadContract):
		return errPayloadContract.Error()
	default:
		return errdesc.Safe(err)
	}
}

var quoted = regexp.MustCompile(`"(?:[^"\\]|\\.)*"`)

// deadLetterReason is the x-dlq-error text: the cause's wording, which the
// runbook matches on, with every quoted payload value redacted. A database
// error is reduced as for logs.
func deadLetterReason(err error) string {
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return describe(err)
	}
	return sanitizeLog(quoted.ReplaceAllString(err.Error(), `"redacted"`))
}

// spanError carries the consume span's context out of Handle, so the failure
// line and the dead letter written after the span ended stay on its trace.
type spanError struct {
	err error
	sc  trace.SpanContext
}

func (e spanError) Error() string { return e.err.Error() }
func (e spanError) Unwrap() error { return e.err }

// failSpan records err on span and returns it tagged with the span context.
func failSpan(span trace.Span, err error) error {
	text := sanitizeErr(err)
	span.RecordError(errors.New(text))
	span.SetStatus(codes.Error, text)
	return spanError{err: err, sc: span.SpanContext()}
}

// spanContextOf returns ctx carrying the consume span context err came from.
func spanContextOf(ctx context.Context, err error) context.Context {
	var se spanError
	if errors.As(err, &se) && se.sc.IsValid() {
		return trace.ContextWithSpanContext(ctx, se.sc)
	}
	return ctx
}
