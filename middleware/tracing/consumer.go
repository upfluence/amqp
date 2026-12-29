package tracing

import (
	"context"

	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/amqp"
)

type consumer struct {
	amqp.Consumer

	f     *Factory
	queue string
}

func (c *consumer) QueueName() string {
	if qc, ok := c.Consumer.(interface{ QueueName() string }); ok {
		return qc.QueueName()
	}

	return c.queue
}

// Next starts the span once the message is received, from the time it was
// called, since the links of a span have to be known when it starts.
func (c *consumer) Next(ctx context.Context) (*amqp.Delivery, error) {
	if !tracing.SpanContextFromContext(ctx).IsValid() {
		return c.Consumer.Next(ctx) //nolint:wrapcheck
	}

	var (
		attrs []record.Attribute
		opts  = []tracing.SpanOption{tracing.WithStartTime(c.f.now())}
	)

	d, err := c.Consumer.Next(ctx)

	if d != nil {
		_, publisher := c.f.extract(ctx, d.Message.Headers)

		opts = append(opts, linkTo(publisher)...)
		attrs = deliveryAttributes(d)
	}

	_, span := c.f.start(ctx, opReceive, c.queue, attrs, opts...)

	endSpan(span, err)

	return d, err //nolint:wrapcheck
}

func (c *consumer) Ack(ctx context.Context, tag uint64, opts amqp.AckOptions) error {
	return c.f.trace(
		ctx,
		opAck,
		c.queue,
		[]record.Attribute{deliveryTagAttribute(tag)},
		func(ctx context.Context) error {
			return c.Consumer.Ack(ctx, tag, opts) //nolint:wrapcheck
		},
	)
}

func (c *consumer) Nack(ctx context.Context, tag uint64, opts amqp.NackOptions) error {
	return c.f.trace(
		ctx,
		opNack,
		c.queue,
		[]record.Attribute{deliveryTagAttribute(tag)},
		func(ctx context.Context) error {
			return c.Consumer.Nack(ctx, tag, opts) //nolint:wrapcheck
		},
	)
}
