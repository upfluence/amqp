package tracing_test

import (
	"context"
	"maps"
	"strings"
	"testing"
	"time"

	ramqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/baggage"
	"github.com/upfluence/tracing/record"
	"github.com/upfluence/tracing/sampler"
	"github.com/upfluence/tracing/tracingtest"

	"github.com/upfluence/amqp"
	ttracing "github.com/upfluence/amqp/middleware/tracing"
)

const (
	orders      = "orders"
	serverNamed = "amq.gen-JzTY20BRgKO"

	attrRoutingKey  = "messaging.rabbitmq.destination.routing_key"
	attrDeliveryTag = "messaging.rabbitmq.message.delivery_tag"
	attrBodySize    = "messaging.message.body.size"

	traceHeader   = "traceparent"
	uthriftHeader = "Traceparent"
	tenantBaggage = "tenant=acme"

	parentHeader    = "00-0000000000000000000000000000002a-000000000000002a-01"
	childHeader     = "00-0000000000000000000000000000002a-0000000000000001-01"
	publisherHeader = "00-0000000000000000000000000000002b-000000000000002b-01"
)

var (
	t0 = time.Date(2026, time.December, 29, 12, 0, 0, 0, time.UTC)

	parent    = remoteSpanContext(42)
	publisher = remoteSpanContext(43)
)

func remoteSpanContext(n uint64) record.SpanContext {
	return record.SpanContext{
		TraceID:    tracingtest.TraceID(n),
		SpanID:     tracingtest.SpanID(n),
		TraceFlags: record.FlagsSampled,
		Remote:     true,
	}
}

func withParent(ctx context.Context) context.Context {
	return tracing.ContextWithRemoteSpanContext(ctx, parent)
}

func withoutParent(ctx context.Context) context.Context { return ctx }

// fixedIDs gives the same IDs to all the spans: the tests record one each.
type fixedIDs struct{}

func (fixedIDs) NewTraceID() record.TraceID { return tracingtest.TraceID(1) }
func (fixedIDs) NewSpanID() record.SpanID   { return tracingtest.SpanID(1) }

func newTracer(c *tracingtest.Collector, clk tracing.Clock) tracing.Tracer {
	return tracing.NewTracer(
		tracing.WithCollector(c),
		tracing.WithIDGenerator(fixedIDs{}),
		tracing.WithClock(clk),
	)
}

// fakeBroker is its own consumer, whose Next takes a second.
type fakeBroker struct {
	amqp.Consumer

	clock *tracingtest.Clock
	err   error

	msg         amqp.Message
	spanContext record.SpanContext
}

func (b *fakeBroker) Publish(ctx context.Context, _, _ string, msg amqp.Message, _ amqp.PublishOptions) error {
	b.msg = msg
	b.spanContext = tracing.SpanContextFromContext(ctx)

	return b.err
}

func (b *fakeBroker) Consume(context.Context, string, amqp.ConsumeOptions) (amqp.Consumer, error) {
	return b, nil
}

func (b *fakeBroker) ConsumeAnonymous(context.Context, amqp.ConsumeOptions) (string, amqp.Consumer, error) {
	return serverNamed, b, nil
}

func (b *fakeBroker) DeclareQueue(context.Context, string, amqp.DeclareQueueOptions) error {
	return b.err
}

func (b *fakeBroker) DeclareExchange(context.Context, string, amqp.ExchangeKind, amqp.DeclareExchangeOptions) error {
	return b.err
}

func (b *fakeBroker) BindQueue(context.Context, string, string, string, amqp.BindQueueOptions) error {
	return b.err
}

func (b *fakeBroker) Next(context.Context) (*amqp.Delivery, error) {
	b.clock.Advance(time.Second)

	if b.err != nil {
		return nil, b.err
	}

	return buildDelivery(map[string]any{traceHeader: publisherHeader}), nil
}

func (b *fakeBroker) Ack(context.Context, uint64, amqp.AckOptions) error   { return b.err }
func (b *fakeBroker) Nack(context.Context, uint64, amqp.NackOptions) error { return b.err }

func buildDelivery(headers map[string]any) *amqp.Delivery {
	return &amqp.Delivery{
		Message:     amqp.Message{Body: []byte("secret"), Headers: headers},
		DeliveryTag: 7,
	}
}

type spanOption func(*record.Span)

func withAttributes(attrs ...record.Attribute) spanOption {
	return func(s *record.Span) { s.Attributes = append(s.Attributes, attrs...) }
}

func withDuration(d time.Duration) spanOption {
	return func(s *record.Span) { s.EndTime = s.StartTime.Add(d) }
}

func withLink(sc record.SpanContext) spanOption {
	return func(s *record.Span) { s.Links = []record.Link{{SpanContext: sc}} }
}

func withError(typ, excType, msg string) spanOption {
	return func(s *record.Span) {
		s.Attributes = append(s.Attributes, record.String("error.type", typ))
		s.Status = record.Status{Code: record.StatusError, Description: msg}
		s.Events = []record.Event{
			{
				Name: "exception",
				Time: s.EndTime,
				Attributes: []record.Attribute{
					record.String("exception.message", msg),
					record.String("exception.type", excType),
				},
			},
		}
	}
}

func withTimeout() spanOption {
	const typ = "context.deadlineExceededError"

	return withError(typ, typ, "context deadline exceeded")
}

// buildSpan returns a child of parent, whose name starts with its operation.
func buildSpan(name string, kind record.Kind, typ, dest string, opts ...spanOption) record.Span {
	op, _, _ := strings.Cut(name, " ")
	s := record.Span{
		Name: name,
		Kind: kind,
		SpanContext: record.SpanContext{
			TraceID:    parent.TraceID,
			SpanID:     tracingtest.SpanID(1),
			TraceFlags: record.FlagsSampled,
		},
		Parent:    parent,
		StartTime: t0,
		EndTime:   t0,
		Attributes: []record.Attribute{
			record.String("messaging.system", "rabbitmq"),
			record.String("messaging.operation.name", op),
		},
	}

	if typ != "" {
		withAttributes(record.String("messaging.operation.type", typ))(&s)
	}

	withAttributes(record.String("messaging.destination.name", dest))(&s)

	for _, opt := range opts {
		opt(&s)
	}

	return s
}

type call func(context.Context, amqp.Broker) error

func declareQueue(name string) call {
	return func(ctx context.Context, b amqp.Broker) error {
		return b.DeclareQueue(ctx, name, amqp.DeclareQueueOptions{})
	}
}

// consume calls fn with a consumer started out of the trace of the test.
func consume(fn func(context.Context, amqp.Consumer) error) call {
	return func(ctx context.Context, b amqp.Broker) error {
		c, err := b.Consume(context.Background(), orders, amqp.ConsumeOptions{})

		if err != nil {
			return err
		}

		return fn(ctx, c)
	}
}

func next(ctx context.Context, c amqp.Consumer) error {
	_, err := c.Next(ctx)

	return err
}

func TestSpans(t *testing.T) {
	var (
		anonymous   = record.Bool("messaging.destination.anonymous", true)
		longName    = "consumer." + strings.Repeat("0a", 64)
		errNotFound = &ramqp.Error{Code: ramqp.NotFound, Reason: "no queue"}
	)

	for _, tt := range []struct {
		name     string
		haveOpts []ttracing.Option
		haveErr  error
		haveCall call
		want     record.Span
	}{
		{
			name: "publish to an exchange",
			haveCall: func(ctx context.Context, b amqp.Broker) error {
				return b.Publish(
					ctx,
					orders,
					"created",
					amqp.Message{
						Body:          []byte("secret"),
						MessageID:     "msg-1",
						CorrelationID: "corr-1",
					},
					amqp.PublishOptions{},
				)
			},
			want: buildSpan(
				"publish orders", record.KindProducer, "send", orders,
				withAttributes(
					record.Int(attrBodySize, 6),
					record.String("messaging.message.id", "msg-1"),
					record.String("messaging.message.conversation_id", "corr-1"),
					record.String(attrRoutingKey, "created"),
				),
			),
		},
		{
			name: "publish to a queue",
			haveCall: func(ctx context.Context, b amqp.Broker) error {
				return b.Publish(
					ctx,
					"",
					orders,
					amqp.Message{},
					amqp.PublishOptions{},
				)
			},
			want: buildSpan(
				"publish orders", record.KindProducer, "send", orders,
				withAttributes(
					record.Int(attrBodySize, 0),
					record.String(attrRoutingKey, orders),
				),
			),
		},
		{
			name:     "declare a queue",
			haveCall: declareQueue(orders),
			want: buildSpan(
				"declare_queue orders", record.KindClient, "", orders,
			),
		},
		{
			name:     "declare a queue named by the consumer package",
			haveCall: declareQueue(longName),
			want: buildSpan(
				"declare_queue (anonymous)", record.KindClient, "", longName,
				withAttributes(anonymous),
			),
		},
		{
			name:     "declare a queue sharing the prefix of the anonymous ones",
			haveCall: declareQueue("consumer.orders"),
			want: buildSpan(
				"declare_queue consumer.orders",
				record.KindClient, "", "consumer.orders",
			),
		},
		{
			name: "declare an exchange",
			haveCall: func(ctx context.Context, b amqp.Broker) error {
				return b.DeclareExchange(
					ctx,
					orders,
					amqp.Direct,
					amqp.DeclareExchangeOptions{},
				)
			},
			want: buildSpan(
				"declare_exchange orders", record.KindClient, "", orders,
			),
		},
		{
			name: "bind a queue",
			haveCall: func(ctx context.Context, b amqp.Broker) error {
				return b.BindQueue(
					ctx,
					orders,
					"created",
					"events",
					amqp.BindQueueOptions{},
				)
			},
			want: buildSpan(
				"bind_queue orders", record.KindClient, "", orders,
				withAttributes(
					record.String("amqp.bind.exchange", "events"),
					record.String(attrRoutingKey, "created"),
				),
			),
		},
		{
			name: "consume",
			haveCall: func(ctx context.Context, b amqp.Broker) error {
				_, err := b.Consume(ctx, orders, amqp.ConsumeOptions{})

				return err
			},
			want: buildSpan("consume orders", record.KindClient, "", orders),
		},
		{
			name: "consume anonymously",
			haveCall: func(ctx context.Context, b amqp.Broker) error {
				_, _, err := b.(amqp.AnonymousConsumer).ConsumeAnonymous(
					ctx,
					amqp.ConsumeOptions{},
				)

				return err
			},
			want: buildSpan(
				"consume (anonymous)", record.KindClient, "", serverNamed,
				withAttributes(anonymous),
			),
		},
		{
			name:     "next",
			haveCall: consume(next),
			want: buildSpan(
				"receive orders", record.KindClient, "receive", orders,
				withDuration(time.Second),
				withAttributes(
					record.Int(attrBodySize, 6),
					record.Int(attrDeliveryTag, 7),
				),
				withLink(publisher),
			),
		},
		{
			name:     "next with an error",
			haveErr:  context.DeadlineExceeded,
			haveCall: consume(next),
			want: buildSpan(
				"receive orders", record.KindClient, "receive", orders,
				withDuration(time.Second),
				withTimeout(),
			),
		},
		{
			name: "ack",
			haveCall: consume(
				func(ctx context.Context, c amqp.Consumer) error {
					return c.Ack(ctx, 7, amqp.AckOptions{})
				},
			),
			want: buildSpan(
				"ack orders", record.KindClient, "settle", orders,
				withAttributes(record.Int(attrDeliveryTag, 7)),
			),
		},
		{
			name: "nack",
			haveCall: consume(
				func(ctx context.Context, c amqp.Consumer) error {
					return c.Nack(ctx, 7, amqp.NackOptions{})
				},
			),
			want: buildSpan(
				"nack orders", record.KindClient, "settle", orders,
				withAttributes(record.Int(attrDeliveryTag, 7)),
			),
		},
		{
			name:     "amqp error",
			haveErr:  errNotFound,
			haveCall: declareQueue(orders),
			want: buildSpan(
				"declare_queue orders", record.KindClient, "", orders,
				withError(
					"404",
					"*amqp091.Error",
					`Exception (404) Reason: "no queue"`,
				),
			),
		},
		{
			name: "options",
			haveOpts: []ttracing.Option{
				ttracing.WithAttributes(record.String("server.address", "mq")),
				ttracing.WithSpanNameFormatter(
					func(op, dest string) string { return op + " to " + dest },
				),
			},
			haveCall: declareQueue(orders),
			want: buildSpan(
				"declare_queue to orders", record.KindClient, "", orders,
				withAttributes(record.String("server.address", "mq")),
			),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var (
				c   = tracingtest.NewCollector()
				clk = tracingtest.NewClock(t0)
				b   = ttracing.NewFactory(
					newTracer(c, clk),
					append(tt.haveOpts, ttracing.WithClock(clk))...,
				).Wrap(&fakeBroker{clock: clk, err: tt.haveErr})
			)

			err := tt.haveCall(withParent(t.Context()), b)

			require.ErrorIs(t, err, tt.haveErr)
			assert.Equal(t, []record.Span{tt.want}, c.Spans())
		})
	}
}

func TestNextWithoutSpanInTheContext(t *testing.T) {
	var (
		c   = tracingtest.NewCollector()
		clk = tracingtest.NewClock(t0)

		tracer = tracing.NewTracer(
			tracing.WithCollector(c),
			tracing.WithSampler(sampler.AlwaysOn),
		)
		b = ttracing.NewFactory(tracer).Wrap(&fakeBroker{clock: clk})
	)

	cons, err := b.Consume(t.Context(), orders, amqp.ConsumeOptions{})

	require.NoError(t, err)

	c.Reset()

	require.NoError(t, next(t.Context(), cons))
	assert.Empty(t, c.Spans())
}

func TestPublishPropagation(t *testing.T) {
	tracer := newTracer(tracingtest.NewCollector(), tracingtest.NewClock(t0))
	child := buildSpan("", record.KindProducer, "", "").SpanContext

	for _, tt := range []struct {
		name        string
		haveTracer  tracing.Tracer
		haveContext func(context.Context) context.Context
		haveHeaders map[string]any

		want            map[string]any
		wantSpanContext record.SpanContext
	}{
		{
			name:       "headers and baggage",
			haveTracer: tracer,
			haveContext: func(ctx context.Context) context.Context {
				b, err := baggage.Parse(tenantBaggage)

				require.NoError(t, err)

				return baggage.ContextWith(withParent(ctx), b)
			},
			haveHeaders: map[string]any{"foo": 1},
			want: map[string]any{
				"foo":       1,
				traceHeader: childHeader,
				"baggage":   tenantBaggage,
			},
			wantSpanContext: child,
		},
		{
			name:            "header set by uthrift",
			haveTracer:      tracer,
			haveContext:     withParent,
			haveHeaders:     map[string]any{uthriftHeader: publisherHeader},
			want:            map[string]any{traceHeader: childHeader},
			wantSpanContext: child,
		},
		{
			name:            "forwarded message without span in the context",
			haveTracer:      tracer,
			haveContext:     withoutParent,
			haveHeaders:     map[string]any{uthriftHeader: parentHeader},
			want:            map[string]any{traceHeader: childHeader},
			wantSpanContext: child,
		},
		{
			name:            "nil tracer",
			haveContext:     withParent,
			want:            map[string]any{traceHeader: parentHeader},
			wantSpanContext: parent,
		},
		{
			name:        "nil tracer without span in the context",
			haveContext: withoutParent,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var (
				fake fakeBroker

				have = maps.Clone(tt.haveHeaders)
			)

			err := ttracing.NewFactory(tt.haveTracer).Wrap(&fake).Publish(
				tt.haveContext(t.Context()),
				"",
				orders,
				amqp.Message{Headers: have},
				amqp.PublishOptions{},
			)

			require.NoError(t, err)

			assert.Equal(t, amqp.Message{Headers: tt.want}, fake.msg)
			assert.Equal(t, tt.wantSpanContext, fake.spanContext)
			assert.Equal(t, tt.haveHeaders, have, "caller headers modified")
		})
	}
}

func TestStartProcess(t *testing.T) {
	for _, tt := range []struct {
		name        string
		haveContext func(context.Context) context.Context
		haveHeaders map[string]any

		wantTraceID record.TraceID
		wantParent  record.SpanContext
		wantLinks   []record.Link
		wantBaggage string
	}{
		{
			name:        "message without trace context",
			haveContext: withoutParent,
			wantTraceID: tracingtest.TraceID(1),
		},
		{
			name:        "message published by uthrift",
			haveContext: withoutParent,
			haveHeaders: map[string]any{
				uthriftHeader: []byte(publisherHeader),
				"baggage":     tenantBaggage,
			},
			wantTraceID: publisher.TraceID,
			wantParent:  publisher,
			wantBaggage: tenantBaggage,
		},
		{
			name:        "span in the context",
			haveContext: withParent,
			haveHeaders: map[string]any{traceHeader: publisherHeader},
			wantTraceID: parent.TraceID,
			wantParent:  parent,
			wantLinks:   []record.Link{{SpanContext: publisher}},
		},
		{
			name:        "span in the context only",
			haveContext: withParent,
			wantTraceID: parent.TraceID,
			wantParent:  parent,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var (
				c    = tracingtest.NewCollector()
				want = buildSpan(
					"process orders", record.KindConsumer, "process", orders,
					withAttributes(
						record.Int(attrBodySize, 6),
						record.Int(attrDeliveryTag, 7),
					),
					withTimeout(),
				)
			)

			want.SpanContext.TraceID = tt.wantTraceID
			want.Parent = tt.wantParent
			want.Links = tt.wantLinks

			ctx, end := ttracing.NewFactory(
				newTracer(c, tracingtest.NewClock(t0)),
			).StartProcess(
				tt.haveContext(t.Context()),
				orders,
				buildDelivery(tt.haveHeaders),
			)

			end(context.DeadlineExceeded)

			assert.Equal(t, []record.Span{want}, c.Spans())
			assert.Equal(
				t,
				want.SpanContext,
				tracing.SpanContextFromContext(ctx),
			)
			assert.Equal(t, tt.wantBaggage, baggage.FromContext(ctx).String())
		})
	}
}

func TestWrapKeepsOptionalInterfaces(t *testing.T) {
	var (
		fake fakeBroker

		f = ttracing.NewFactory(nil)
		b = f.Wrap(&fake)

		plain = f.Wrap(struct{ amqp.Broker }{Broker: &fake})
	)

	assert.NotImplements(t, (*amqp.AnonymousConsumer)(nil), plain)
	assert.Same(t, &fake, b.(interface{ Unwrap() amqp.Broker }).Unwrap())

	_, c, err := b.(amqp.AnonymousConsumer).ConsumeAnonymous(
		t.Context(),
		amqp.ConsumeOptions{},
	)

	require.NoError(t, err)
	assert.Equal(
		t,
		serverNamed,
		c.(interface{ QueueName() string }).QueueName(),
	)
}
