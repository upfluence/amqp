package tracing

import (
	"context"
	"maps"

	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/amqp"
	"github.com/upfluence/amqp/internal/queue"
)

type broker struct {
	amqp.Broker

	f *Factory
}

func (b *broker) Unwrap() amqp.Broker { return b.Broker }

func (b *broker) Publish(ctx context.Context, exchange, key string, msg amqp.Message, opts amqp.PublishOptions) error {
	dest := exchange

	if dest == "" {
		dest = key
	}

	// A message forwarded without a span in the context stays in its trace.
	if !tracing.SpanContextFromContext(ctx).IsValid() {
		ctx, _ = b.f.extract(ctx, msg.Headers)
	}

	return b.f.trace(
		ctx,
		opPublish,
		dest,
		appendString(messageAttributes(msg), attrRoutingKey, key),
		func(ctx context.Context) error {
			msg.Headers = b.f.inject(ctx, msg.Headers)

			return b.Broker.Publish(ctx, exchange, key, msg, opts) //nolint:wrapcheck
		},
	)
}

// inject returns a copy of the headers holding the trace context and the
// baggage of ctx: the headers belong to the caller.
func (f *Factory) inject(ctx context.Context, headers map[string]any) map[string]any {
	res := make(map[string]any, len(headers)+3)

	maps.Copy(res, headers)
	f.propagator.Inject(ctx, HeaderCarrier(res))

	if len(res) == 0 {
		return headers
	}

	return res
}

func (b *broker) Consume(ctx context.Context, queue string, opts amqp.ConsumeOptions) (amqp.Consumer, error) {
	ctx, span := b.f.start(ctx, opConsume, queue, nil)
	c, err := b.Broker.Consume(ctx, queue, opts)

	endSpan(span, err)

	if err != nil {
		return nil, err //nolint:wrapcheck
	}

	return &consumer{Consumer: c, f: b.f, queue: queue}, nil
}

func (b *broker) DeclareQueue(ctx context.Context, name string, opts amqp.DeclareQueueOptions) error {
	return b.f.trace(
		ctx,
		opDeclareQueue,
		name,
		nil,
		func(ctx context.Context) error {
			return b.Broker.DeclareQueue(ctx, name, opts) //nolint:wrapcheck
		},
	)
}

func (b *broker) DeclareExchange(ctx context.Context, name string, kind amqp.ExchangeKind, opts amqp.DeclareExchangeOptions) error {
	return b.f.trace(
		ctx,
		opDeclareExchange,
		name,
		nil,
		func(ctx context.Context) error {
			return b.Broker.DeclareExchange(ctx, name, kind, opts) //nolint:wrapcheck
		},
	)
}

func (b *broker) BindQueue(ctx context.Context, queue, key, exchange string, opts amqp.BindQueueOptions) error {
	return b.f.trace(
		ctx,
		opBindQueue,
		queue,
		appendString(
			[]record.Attribute{record.String(attrBindExchange, exchange)},
			attrRoutingKey,
			key,
		),
		func(ctx context.Context) error {
			return b.Broker.BindQueue(ctx, queue, key, exchange, opts) //nolint:wrapcheck
		},
	)
}

type anonymousBroker struct {
	*broker

	ac amqp.AnonymousConsumer
}

func (b *anonymousBroker) ConsumeAnonymous(ctx context.Context, opts amqp.ConsumeOptions) (string, amqp.Consumer, error) {
	ctx, span := b.f.start(ctx, opConsume, "", nil)
	name, c, err := b.ac.ConsumeAnonymous(ctx, opts)

	if err != nil {
		endSpan(span, err)

		return "", nil, err //nolint:wrapcheck
	}

	span.SetAttributes(
		record.String(attrDestination, name),
		record.Bool(attrAnonymous, queue.IsAnonymous(name)),
	)

	endSpan(span, nil)

	return name, &consumer{Consumer: c, f: b.f, queue: name}, nil
}
