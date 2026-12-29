// Package rabbitmq provides the RabbitMQ implementation of the amqp.Broker interface.
//
// This package implements connection management, channel pooling, and automatic reconnection
// for RabbitMQ servers using the AMQP 0.9.1 protocol.
package rabbitmq

import (
	"context"
	"maps"
	"net"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	ramqp "github.com/rabbitmq/amqp091-go"
	"github.com/upfluence/errors"
	"github.com/upfluence/pkg/v2/iopool"
	"github.com/upfluence/pkg/v2/limiter"
	"github.com/upfluence/pkg/v2/limiter/rate"
	limitertracing "github.com/upfluence/pkg/v2/limiter/tracing"
	"github.com/upfluence/pkg/v2/log"
	"github.com/upfluence/pkg/v2/syncutil"
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/amqp"
)

const (
	connectSpanName = "amqp.connect"

	attrSystem        = "messaging.system"
	attrServerAddress = "server.address"
	attrServerPort    = "server.port"

	systemName = "rabbitmq"
)

type options struct {
	channelPoolOptions []iopool.Option

	limiter limiter.Limiter
	dialer  *net.Dialer
	tracer  tracing.Tracer

	configOptions []func(*ramqp.Config)
}

func (o *options) amqpConfig() ramqp.Config {
	var cfg ramqp.Config

	for _, opt := range o.configOptions {
		opt(&cfg)
	}

	return cfg
}

// Option configures a Broker.
type Option func(*options)

// WithProperties sets connection properties that are sent to the AMQP server during connection.
func WithProperties(props map[string]any) Option {
	return func(o *options) {
		o.configOptions = append(o.configOptions, func(c *ramqp.Config) {
			if c.Properties == nil {
				c.Properties = make(map[string]any)
			}

			maps.Copy(c.Properties, props)
		})
	}
}

// WithTracer traces, with t, what an operation waits for before it runs: a
// channel from the pool (pool.get), its creation (pool.open), the rate limiter
// of the connections (limiter.allow) and the connection to the server
// (amqp.connect). The spans are only created when the context of the operation
// carries one.
func WithTracer(t tracing.Tracer) Option {
	return func(o *options) { o.tracer = t }
}

// BrokerStats contains statistics about the broker's connection and channel usage.
type BrokerStats struct {
	// ConnectionOpened indicates whether the connection to the AMQP server is currently open.
	ConnectionOpened bool

	// IdleChannel is the number of channels in the pool that are idle and ready for use.
	IdleChannel int

	// InUseChannel is the number of channels currently in use for operations.
	InUseChannel int

	// ConsumingChannel is the number of channels actively consuming messages.
	ConsumingChannel int
}

// Broker is the RabbitMQ implementation of the amqp.Broker interface.
type Broker struct {
	conn atomic.Pointer[ramqp.Connection]
	uri  string
	cfg  ramqp.Config
	sf   syncutil.Singleflight[*ramqp.Connection]

	limiter limiter.Limiter
	dialer  *net.Dialer
	tracer  tracing.Tracer

	// consumers holds the open consumers, closed by Close: each one holds a
	// channel, and the channel pool waits for every channel to be released
	// before closing.
	consumersMu sync.Mutex
	consumers   map[*consumer]struct{}
	closing     bool

	channelPool *iopool.Pool[*channelWrapper]
}

// ErrBrokerClosed is returned when a consumer is started on a closed broker.
var ErrBrokerClosed = errors.New("broker is closed")

// ErrInvalidURI is returned when the URI of the broker can not be parsed. It
// does not hold the reason, which quotes the URI and its password.
var ErrInvalidURI = errors.New("invalid AMQP URI")

var consumerSeq atomic.Uint64

func consumerTag(tag string) string {
	if tag != "" {
		return tag
	}

	return "upfluence-amqp-" + strconv.FormatUint(consumerSeq.Add(1), 10)
}

// NewBroker creates a new Broker connected to the specified AMQP URI.
//
// The URI format is: amqp://username:password@host:port/vhost
//
// The broker does not connect immediately; the connection is established
// lazily on the first operation.
func NewBroker(uri string, opts ...Option) *Broker {
	var o = options{
		channelPoolOptions: []iopool.Option{iopool.WithSize(2048), iopool.WithMaxIdle(16)},
		limiter:            rate.NewLimiter(rate.Config{Baseline: 1, Period: time.Second}),
		dialer:             &net.Dialer{Timeout: 30 * time.Second},
	}

	for _, opt := range opts {
		opt(&o)
	}

	if o.tracer == nil {
		o.tracer = tracing.NoopTracer
	}

	b := Broker{
		uri:       uri,
		cfg:       o.amqpConfig(),
		limiter:   limitertracing.WrapLimiter(o.limiter, o.tracer),
		dialer:    o.dialer,
		tracer:    o.tracer,
		consumers: make(map[*consumer]struct{}),
	}

	b.channelPool = iopool.NewPool(
		b.buildChannel,
		append(o.channelPoolOptions, iopool.WithTracer(o.tracer))...,
	)

	return &b
}

// Stats returns current statistics about the broker's connection and channel usage.
func (b *Broker) Stats() BrokerStats {
	stats := b.channelPool.Stats()
	conn := b.conn.Load()

	b.consumersMu.Lock()
	consuming := len(b.consumers)
	b.consumersMu.Unlock()

	return BrokerStats{
		ConnectionOpened: conn != nil && !conn.IsClosed(),
		IdleChannel:      int(stats.Idle),
		InUseChannel:     int(stats.InUse),
		ConsumingChannel: consuming,
	}
}

func (b *Broker) buildChannel(ctx context.Context) (*channelWrapper, error) {
	conn, err := b.getConn(ctx)

	if err != nil {
		return nil, errors.Wrap(err, "failed to get connection")
	}

	ch, err := conn.Channel()

	if err != nil {
		return nil, errors.Wrap(err, "failed to create channel")
	}

	return &channelWrapper{Channel: ch}, nil
}

func (b *Broker) getConn(ctx context.Context) (*ramqp.Connection, error) {
	if conn := b.conn.Load(); conn != nil && !conn.IsClosed() {
		return conn, nil
	}

	_, conn, err := b.sf.Do(ctx, func(ctx context.Context) (*ramqp.Connection, error) {
		if conn := b.conn.Load(); conn != nil && !conn.IsClosed() {
			return conn, nil
		}

		done, err := b.limiter.Allow(ctx, limiter.AllowOptions{})

		if err != nil {
			return nil, errors.Wrap(err, "failed to get rate limiter token")
		}

		defer done()

		conn, err := b.connect(ctx)

		if err != nil {
			return nil, errors.Wrap(err, "failed to connect to AMQP server")
		}

		b.conn.Store(conn)

		return conn, nil
	})

	return conn, err
}

func parseURI(rawURI string) (ramqp.URI, error) {
	uri, err := ramqp.ParseURI(rawURI)

	var urlErr *url.Error

	if errors.As(err, &urlErr) {
		return uri, ErrInvalidURI
	}

	return uri, errors.WithStack(err)
}

// connect opens a connection to the server, in a span when ctx carries one.
func (b *Broker) connect(ctx context.Context) (*ramqp.Connection, error) {
	uri, err := parseURI(b.uri)

	if err != nil {
		return nil, err
	}

	if !tracing.SpanContextFromContext(ctx).IsValid() {
		return b.dial(ctx)
	}

	ctx, span := b.tracer.Start(
		ctx,
		connectSpanName,
		tracing.WithKind(record.KindClient),
		tracing.WithAttributes(
			record.String(attrSystem, systemName),
			record.String(attrServerAddress, uri.Host),
			record.Int(attrServerPort, uri.Port),
		),
	)

	defer span.End()

	conn, err := b.dial(ctx)

	if err != nil {
		span.RecordError(err)
		span.SetStatus(record.StatusError, err.Error())

		return nil, err
	}

	return conn, nil
}

func (b *Broker) dial(ctx context.Context) (*ramqp.Connection, error) {
	c := b.cfg

	c.Dial = func(network, addr string) (net.Conn, error) {
		return b.dialer.DialContext(ctx, network, addr)
	}

	conn, err := ramqp.DialConfig(b.uri, c)

	return conn, errors.WithStack(err)
}

// Close closes the broker: the consumers still open first, so that their
// channels are released, then the channels and the connection.
func (b *Broker) Close() error {
	b.consumersMu.Lock()
	b.closing = true
	cs := slices.Collect(maps.Keys(b.consumers))
	b.consumersMu.Unlock()

	var errs []error

	for _, c := range cs {
		// The cancellation fails when the connection is already gone, the
		// channel is released all the same.
		if err := c.Close(); err != nil && !errors.Is(err, ramqp.ErrClosed) {
			errs = append(errs, err)
		}
	}

	errs = append(errs, b.channelPool.Close())

	if conn := b.conn.Load(); conn != nil && !conn.IsClosed() {
		errs = append(errs, conn.Close())
	}

	return errors.Combine(errs...)
}

// trackConsumer records an open consumer, unless the broker is closing.
func (b *Broker) trackConsumer(c *consumer) bool {
	b.consumersMu.Lock()
	defer b.consumersMu.Unlock()

	if b.closing {
		return false
	}

	b.consumers[c] = struct{}{}

	return true
}

func (b *Broker) untrackConsumer(c *consumer) {
	b.consumersMu.Lock()
	delete(b.consumers, c)
	b.consumersMu.Unlock()
}

// Publish sends a message to an exchange with a routing key.
func (b *Broker) Publish(ctx context.Context, exchange, key string, msg amqp.Message, opts amqp.PublishOptions) error {
	return b.execute(ctx, func(ch *ramqp.Channel) error {
		return ch.PublishWithContext(
			ctx,
			exchange,
			key,
			opts.Mandatory,
			opts.Immediate,
			ramqp.Publishing{
				Headers:         msg.Headers,
				ContentType:     msg.ContentType,
				ContentEncoding: msg.ContentEncoding,
				Body:            msg.Body,
				DeliveryMode:    msg.DeliveryMode,
				Priority:        msg.Priority,
				CorrelationId:   msg.CorrelationID,
				ReplyTo:         msg.ReplyTo,
				Expiration:      msg.Expiration,
				MessageId:       msg.MessageID,
				Timestamp:       msg.Timestamp,
				Type:            msg.Type,
				UserId:          msg.UserID,
				AppId:           msg.AppID,
			},
		)
	})
}

func (b *Broker) getChannel(ctx context.Context) (*channelWrapper, error) {
	ch, err := b.channelPool.Get(ctx)

	if err != nil {
		return nil, errors.Wrap(err, "failed to get channel from pool")
	}

	return ch, nil
}

func (b *Broker) putChannel(ch *channelWrapper) error {
	err := b.channelPool.Put(ch)

	return errors.Wrap(err, "failed to put channel back to pool")
}

func (b *Broker) discardChannel(ch *channelWrapper) {
	if err := b.channelPool.Discard(ch); err != nil {
		log.WithError(err).Warning("failed to discard channel")
	}
}

// ConsumeAnonymous creates a temporary queue with an auto-generated name and starts consuming.
func (b *Broker) ConsumeAnonymous(ctx context.Context, opts amqp.ConsumeOptions) (string, amqp.Consumer, error) {
	ch, err := b.getChannel(ctx)

	if err != nil {
		return "", nil, err
	}

	q, err := ch.QueueDeclare("", false, true, true, false, nil)

	if err != nil {
		b.discardChannel(ch)

		return "", nil, errors.Wrap(err, "failed to start consuming from queue")
	}

	cons, err := b.consumeFromQueue(ctx, ch, q.Name, opts)

	if err != nil {
		return "", nil, err
	}

	return q.Name, cons, nil
}

// Consume starts consuming messages from a queue.
func (b *Broker) Consume(ctx context.Context, queue string, opts amqp.ConsumeOptions) (amqp.Consumer, error) {
	ch, err := b.getChannel(ctx)

	if err != nil {
		return nil, err
	}

	return b.consumeFromQueue(ctx, ch, queue, opts)
}

func (b *Broker) consumeFromQueue(ctx context.Context, ch *channelWrapper, queue string, opts amqp.ConsumeOptions) (amqp.Consumer, error) {
	tag := consumerTag(opts.Consumer)

	select {
	case <-ctx.Done():
		b.discardChannel(ch)

		return nil, ctx.Err()
	default:
	}

	if opts.PrefetchCount > 0 || opts.PrefetchSize > 0 {
		if err := ch.Qos(opts.PrefetchCount, opts.PrefetchSize, false); err != nil {
			b.discardChannel(ch)

			return nil, errors.Wrap(err, "failed to set consumer prefetch")
		}
	}

	deliveries, err := ch.Consume(
		queue,
		tag,
		opts.AutoACK,
		opts.Exclusive,
		false, // noLocal not supported by RabbitMQ
		false,
		opts.Args,
	)

	if err != nil {
		b.discardChannel(ch)

		return nil, errors.Wrap(err, "failed to start consuming from queue")
	}

	c := &consumer{
		broker:     b,
		consumer:   tag,
		channel:    ch,
		deliveries: deliveries,
	}

	if !b.trackConsumer(c) {
		_ = ch.Cancel(tag, false)
		b.discardChannel(ch)

		return nil, ErrBrokerClosed
	}

	return c, nil
}

func (b *Broker) execute(ctx context.Context, fn func(*ramqp.Channel) error) error {
	ch, err := b.getChannel(ctx)

	if err != nil {
		return err
	}

	if err := fn(ch.Channel); err != nil {
		b.discardChannel(ch)

		return errors.Wrap(err, "failed to execute function on channel")
	}

	return b.putChannel(ch)
}

// DeclareQueue creates a queue or verifies that it exists with the given parameters.
// If opts.Passive is true, the server only checks whether the queue exists
// (returning an error if it does not) without creating or modifying it.
func (b *Broker) DeclareQueue(ctx context.Context, queue string, opts amqp.DeclareQueueOptions) error {
	return b.execute(ctx, func(ch *ramqp.Channel) error {
		if opts.Passive {
			_, err := ch.QueueDeclarePassive(queue, opts.Durable, opts.AutoDelete, opts.Exclusive, false, opts.Args)

			return err
		}

		_, err := ch.QueueDeclare(
			queue,
			opts.Durable,
			opts.AutoDelete,
			opts.Exclusive,
			false,
			opts.Args,
		)

		return err
	})
}

// DeclareExchange creates an exchange or verifies that it exists with the given parameters.
// If opts.Passive is true, the server only checks whether the exchange exists
// (returning an error if it does not) without creating or modifying it.
func (b *Broker) DeclareExchange(ctx context.Context, ex string, kind amqp.ExchangeKind, opts amqp.DeclareExchangeOptions) error {
	return b.execute(ctx, func(ch *ramqp.Channel) error {
		if opts.Passive {
			return ch.ExchangeDeclarePassive(ex, string(kind), opts.Durable, opts.AutoDelete, false, false, opts.Args)
		}

		return ch.ExchangeDeclare(
			ex,
			string(kind),
			opts.Durable,
			opts.AutoDelete,
			false,
			false,
			opts.Args,
		)
	})
}

// BindQueue creates a binding between a queue and an exchange with a routing key.
func (b *Broker) BindQueue(ctx context.Context, queue, key, exchange string, opts amqp.BindQueueOptions) error {
	return b.execute(ctx, func(ch *ramqp.Channel) error {
		return ch.QueueBind(
			queue,
			key,
			exchange,
			false,
			opts.Args,
		)
	})
}

func GetStats(b amqp.Broker) BrokerStats {
	if ub, ok := b.(interface{ Unwrap() amqp.Broker }); ok {
		return GetStats(ub.Unwrap())
	}

	if sb, ok := b.(interface{ Stats() BrokerStats }); ok {
		return sb.Stats()
	}

	return BrokerStats{}
}
