package tracing

import (
	"fmt"
	"strconv"

	ramqp "github.com/rabbitmq/amqp091-go"
	"github.com/upfluence/errors"
	errstats "github.com/upfluence/errors/stats"
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"
)

// endSpan records err, if any, on the span and ends it.
func endSpan(span tracing.Span, err error) {
	if err != nil && span.IsRecording() {
		span.RecordError(
			err,
			record.String(attrExceptionType, fmt.Sprintf("%T", errors.Cause(err))),
		)

		span.SetAttributes(record.String(attrErrorType, errorType(err)))
		span.SetStatus(record.StatusError, err.Error())
	}

	span.End()
}

// errorType returns the reply code of the AMQP errors, e.g. 404, and the
// stats status of the others.
func errorType(err error) string {
	var amqpErr *ramqp.Error

	if errors.As(err, &amqpErr) {
		return strconv.Itoa(amqpErr.Code)
	}

	return errstats.GetStatus(err)
}
