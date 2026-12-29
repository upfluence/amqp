// Package tracing creates a span for each AMQP operation and carries the
// trace context in the headers of the messages.
//
// The spans follow the OpenTelemetry messaging conventions: they are named
// after the operation and its destination, e.g. "publish orders", and hold
// the messaging.* attributes. The destination is the exchange or, for the
// default exchange, the queue. The generated queue names show as
// "(anonymous)" in the names of the spans.
//
// Publish creates a producer span and injects its context and the baggage in
// the headers of the message, as the W3C traceparent, tracestate and baggage
// keys. RabbitMQ does not confirm the messages: the span ends once the
// message is written to the connection.
//
// The span of the processing of a message has to be started by the code
// running it, with Factory.StartProcess, since Consumer.Next cannot return a
// context:
//
//	publish orders            in the publisher
//	└── process orders        in the consumer, from StartProcess
//
// Next only creates a span when its context carries one, e.g. when waiting
// for the reply of a call: the loops waiting for messages create none.
//
// The bodies and the headers of the messages are left out of the spans.
// Errors set error.type to the code of the AMQP error, e.g. 404, or to its
// stats status for the other errors.
package tracing

import (
	"context"
	"time"

	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/propagation"
	"github.com/upfluence/tracing/propagation/baggage"
	"github.com/upfluence/tracing/propagation/tracecontext"
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/amqp"
	"github.com/upfluence/amqp/internal/queue"
)

const (
	systemName    = "rabbitmq"
	anonymousName = "(anonymous)"

	attrSystem         = "messaging.system"
	attrOperationName  = "messaging.operation.name"
	attrOperationType  = "messaging.operation.type"
	attrDestination    = "messaging.destination.name"
	attrAnonymous      = "messaging.destination.anonymous"
	attrMessageID      = "messaging.message.id"
	attrConversationID = "messaging.message.conversation_id"
	attrBodySize       = "messaging.message.body.size"
	attrRoutingKey     = "messaging.rabbitmq.destination.routing_key"
	attrDeliveryTag    = "messaging.rabbitmq.message.delivery_tag"
	attrBindExchange   = "amqp.bind.exchange"
	attrErrorType      = "error.type"
	attrExceptionType  = "exception.type"
)

// operation describes the spans of an AMQP operation. typ is empty for the
// operations without counterpart in the OpenTelemetry conventions.
type operation struct {
	name string
	typ  string
	kind record.Kind
}

var (
	opPublish         = operation{name: "publish", typ: "send", kind: record.KindProducer}
	opReceive         = operation{name: "receive", typ: "receive", kind: record.KindClient}
	opProcess         = operation{name: "process", typ: "process", kind: record.KindConsumer}
	opAck             = operation{name: "ack", typ: "settle", kind: record.KindClient}
	opNack            = operation{name: "nack", typ: "settle", kind: record.KindClient}
	opConsume         = operation{name: "consume", kind: record.KindClient}
	opDeclareQueue    = operation{name: "declare_queue", kind: record.KindClient}
	opDeclareExchange = operation{name: "declare_exchange", kind: record.KindClient}
	opBindQueue       = operation{name: "bind_queue", kind: record.KindClient}
)

// Option configures the factory.
type Option func(*Factory)

// WithAttributes adds attrs to all the spans, e.g. server.address.
func WithAttributes(attrs ...record.Attribute) Option {
	return func(f *Factory) { f.attrs = append(f.attrs, attrs...) }
}

// WithSpanNameFormatter sets the function naming the spans from the
// operation, e.g. publish, and the name of the exchange or of the queue,
// which is empty when an anonymous queue is being created. Default is
// "{operation} {destination}". The name must have a low cardinality.
func WithSpanNameFormatter(fn func(string, string) string) Option {
	return func(f *Factory) { f.nameFn = fn }
}

// WithPropagator sets the propagator used to inject and extract the trace
// context. Default is the W3C Trace Context and Baggage propagators.
func WithPropagator(p propagation.Propagator) Option {
	return func(f *Factory) { f.propagator = p }
}

var _ amqp.MiddlewareFactory = (*Factory)(nil)

// Factory wraps the brokers and starts the spans of the processing of the
// messages.
type Factory struct {
	tracer     tracing.Tracer
	attrs      []record.Attribute
	nameFn     func(string, string) string
	propagator propagation.Propagator

	now func() time.Time
}

// NewFactory returns a factory creating the spans with tracer,
// tracing.NoopTracer when nil. Even the NoopTracer propagates the trace
// context, so that a service which is not traced does not break the traces
// going through it.
func NewFactory(tracer tracing.Tracer, opts ...Option) *Factory {
	if tracer == nil {
		tracer = tracing.NoopTracer
	}

	f := Factory{
		tracer: tracer,
		nameFn: spanName,
		propagator: propagation.Composite(
			tracecontext.NewPropagator(),
			baggage.NewPropagator(),
		),
		now: time.Now,
	}

	for _, opt := range opts {
		opt(&f)
	}

	return &f
}

func spanName(op, dest string) string {
	if dest == "" || queue.IsAnonymous(dest) {
		dest = anonymousName
	}

	return op + " " + dest
}

// Wrap returns a broker creating a span for each operation. It implements
// amqp.AnonymousConsumer when b does.
func (f *Factory) Wrap(b amqp.Broker) amqp.Broker {
	tb := broker{Broker: b, f: f}

	if ac, ok := b.(amqp.AnonymousConsumer); ok {
		return &anonymousBroker{broker: &tb, ac: ac}
	}

	return &tb
}

// StartProcess starts the span of the processing of a message received from
// queue. The returned context carries the span and the baggage of the
// publisher, and the returned function ends the span with the outcome of the
// processing:
//
//	ctx, end := f.StartProcess(ctx, "orders", d)
//	err := process(ctx, d)
//
//	end(err)
//
// The span is a child of the one which published the message. When ctx
// already carries a span, it is its child instead and is linked to the one
// which published the message.
func (f *Factory) StartProcess(ctx context.Context, queue string, d *amqp.Delivery) (context.Context, func(error)) {
	var (
		opts []tracing.SpanOption

		parent    = tracing.SpanFromContext(ctx)
		publisher record.SpanContext
	)

	ctx, publisher = f.extract(ctx, d.Message.Headers)

	if parent.Context().IsValid() {
		ctx = tracing.ContextWithSpan(ctx, parent)
		opts = linkTo(publisher)
	}

	ctx, span := f.start(ctx, opProcess, queue, deliveryAttributes(d), opts...)

	return ctx, func(err error) { endSpan(span, err) }
}

// extract returns ctx with the baggage and the span context read from the
// headers in place of the span it carries, along with this span context. It
// is invalid when there is none in the headers.
func (f *Factory) extract(ctx context.Context, headers map[string]any) (context.Context, record.SpanContext) {
	ctx = f.propagator.Extract(
		tracing.ContextWithSpan(ctx, tracing.NoopSpan),
		HeaderCarrier(headers),
	)

	return ctx, tracing.SpanContextFromContext(ctx)
}

func linkTo(sc record.SpanContext) []tracing.SpanOption {
	if !sc.IsValid() {
		return nil
	}

	return []tracing.SpanOption{tracing.WithLinks(record.Link{SpanContext: sc})}
}

// start starts the span of op with the attributes common to all the
// operations, followed by attrs and the ones of the factory.
func (f *Factory) start(ctx context.Context, op operation, dest string, attrs []record.Attribute, opts ...tracing.SpanOption) (context.Context, tracing.Span) {
	all := make([]record.Attribute, 0, len(attrs)+len(f.attrs)+5)

	all = append(
		all,
		record.String(attrSystem, systemName),
		record.String(attrOperationName, op.name),
	)

	all = appendString(all, attrOperationType, op.typ)
	all = appendString(all, attrDestination, dest)

	if queue.IsAnonymous(dest) {
		all = append(all, record.Bool(attrAnonymous, true))
	}

	all = append(all, attrs...)
	all = append(all, f.attrs...)

	return f.tracer.Start(
		ctx,
		f.nameFn(op.name, dest),
		append(
			opts,
			tracing.WithKind(op.kind),
			tracing.WithAttributes(all...),
		)...,
	)
}

// trace runs fn in the span of op.
func (f *Factory) trace(ctx context.Context, op operation, dest string, attrs []record.Attribute, fn func(context.Context) error) error {
	ctx, span := f.start(ctx, op, dest, attrs)
	err := fn(ctx)

	endSpan(span, err)

	return err
}

func appendString(attrs []record.Attribute, k, v string) []record.Attribute {
	if v == "" {
		return attrs
	}

	return append(attrs, record.String(k, v))
}

func messageAttributes(msg amqp.Message) []record.Attribute {
	attrs := []record.Attribute{record.Int(attrBodySize, len(msg.Body))}

	attrs = appendString(attrs, attrMessageID, msg.MessageID)

	return appendString(attrs, attrConversationID, msg.CorrelationID)
}

func deliveryAttributes(d *amqp.Delivery) []record.Attribute {
	return append(
		messageAttributes(d.Message),
		deliveryTagAttribute(d.DeliveryTag),
	)
}

func deliveryTagAttribute(tag uint64) record.Attribute {
	return record.Int64(attrDeliveryTag, int64(tag)) //nolint:gosec
}
