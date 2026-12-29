package rabbitmq_test

import (
	"context"
	"fmt"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/upfluence/errors"
	"github.com/upfluence/errors/errtest"
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"
	"github.com/upfluence/tracing/tracingtest"

	"github.com/upfluence/amqp"
	"github.com/upfluence/amqp/amqptest"
	"github.com/upfluence/amqp/backend/rabbitmq"
)

func TestBroker(t *testing.T) {
	amqptest.NewTestCase().Run(t, func(t *testing.T, broker amqp.Broker) {
		ctx := context.Background()

		exchangeName := fmt.Sprintf("test-exchange-%d", time.Now().UnixNano())
		queueName := fmt.Sprintf("test-queue-%d", time.Now().UnixNano())
		routingKey := "test.routing.key"

		err := broker.DeclareExchange(ctx, exchangeName, amqp.Direct, amqp.DeclareExchangeOptions{
			Durable:    false,
			AutoDelete: true,
		})
		require.NoError(t, err, "Failed to declare exchange")

		err = broker.DeclareQueue(ctx, queueName, amqp.DeclareQueueOptions{
			Durable:    false,
			AutoDelete: true,
			Exclusive:  true,
		})
		require.NoError(t, err, "Failed to declare queue")

		err = broker.BindQueue(ctx, queueName, routingKey, exchangeName, amqp.BindQueueOptions{})
		require.NoError(t, err, "Failed to bind queue")

		messageBody := []byte("Hello, AMQP!")
		messageID := fmt.Sprintf("msg-%d", time.Now().UnixNano())
		msg := amqp.Message{
			Body:        messageBody,
			ContentType: "text/plain",
			MessageID:   messageID,
			Timestamp:   time.Now(),
		}

		err = broker.Publish(ctx, exchangeName, routingKey, msg, amqp.PublishOptions{})
		require.NoError(t, err, "Failed to publish message")

		consumer, err := broker.Consume(ctx, queueName, amqp.ConsumeOptions{
			AutoACK: false,
		})
		require.NoError(t, err, "Failed to start consumer")

		defer consumer.Close()

		delivery, err := consumer.Next(ctx)
		require.NoError(t, err, "Failed to receive message")

		assert.Equal(t, messageBody, delivery.Message.Body, "Body mismatch")
		assert.Equal(t, messageID, delivery.Message.MessageID, "MessageID mismatch")
		assert.Equal(t, "text/plain", delivery.Message.ContentType, "ContentType mismatch")

		err = consumer.Ack(ctx, delivery.DeliveryTag, amqp.AckOptions{})
		require.NoError(t, err, "Failed to acknowledge message")
	})
}

func TestBrokerConsumeAnonymously(t *testing.T) {
	amqptest.NewTestCase().Run(t, func(t *testing.T, broker amqp.Broker) {
		ctx := context.Background()

		b, ok := broker.(amqp.AnonymousConsumer)
		require.True(t, ok, "Broker does not implement ConsumeAnonymous")

		queueName, consumer, err := b.ConsumeAnonymous(ctx, amqp.ConsumeOptions{
			AutoACK: false,
		})
		require.NoError(t, err, "Failed to start anonymous consumer")
		require.NotEmpty(t, queueName, "Queue name should not be empty")

		defer consumer.Close()

		messageBody := []byte("Hello, Anonymous Queue!")
		messageID := fmt.Sprintf("msg-%d", time.Now().UnixNano())
		msg := amqp.Message{
			Body:        messageBody,
			ContentType: "application/json",
			MessageID:   messageID,
			Timestamp:   time.Now(),
		}

		err = broker.Publish(ctx, "", queueName, msg, amqp.PublishOptions{})
		require.NoError(t, err, "Failed to publish message to anonymous queue")

		delivery, err := consumer.Next(ctx)
		require.NoError(t, err, "Failed to receive message")

		assert.Equal(t, messageBody, delivery.Message.Body, "Body mismatch")
		assert.Equal(t, messageID, delivery.Message.MessageID, "MessageID mismatch")
		assert.Equal(t, "application/json", delivery.Message.ContentType, "ContentType mismatch")

		err = consumer.Ack(ctx, delivery.DeliveryTag, amqp.AckOptions{})
		require.NoError(t, err, "Failed to acknowledge message")
	})
}

func TestBrokerConsumePrefetchCount(t *testing.T) {
	amqptest.NewTestCase().Run(t, func(t *testing.T, broker amqp.Broker) {
		ctx := context.Background()

		queueName := fmt.Sprintf("test-prefetch-queue-%d", time.Now().UnixNano())

		err := broker.DeclareQueue(ctx, queueName, amqp.DeclareQueueOptions{
			Durable:    false,
			AutoDelete: true,
			Exclusive:  true,
		})
		require.NoError(t, err, "Failed to declare queue")

		for _, body := range []string{"first", "second"} {
			err = broker.Publish(ctx, "", queueName, amqp.Message{Body: []byte(body)}, amqp.PublishOptions{})
			require.NoError(t, err, "Failed to publish message")
		}

		consumer, err := broker.Consume(ctx, queueName, amqp.ConsumeOptions{PrefetchCount: 1})
		require.NoError(t, err, "Failed to start consumer")

		defer consumer.Close()

		first, err := consumer.Next(ctx)
		require.NoError(t, err, "Failed to receive first message")
		assert.Equal(t, []byte("first"), first.Message.Body)

		tctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer cancel()

		_, err = consumer.Next(tctx)
		require.ErrorIs(t, err, context.DeadlineExceeded, "Second message delivered before ack")

		err = consumer.Ack(ctx, first.DeliveryTag, amqp.AckOptions{})
		require.NoError(t, err, "Failed to acknowledge message")

		second, err := consumer.Next(ctx)
		require.NoError(t, err, "Failed to receive second message")
		assert.Equal(t, []byte("second"), second.Message.Body)
	})
}

func TestBrokerStatsConsumingChannel(t *testing.T) {
	amqptest.NewTestCase().Run(t, func(t *testing.T, broker amqp.Broker) {
		ctx := context.Background()

		queueName := fmt.Sprintf("test-stats-queue-%d", time.Now().UnixNano())

		err := broker.DeclareQueue(ctx, queueName, amqp.DeclareQueueOptions{
			Durable:    false,
			AutoDelete: true,
			Exclusive:  true,
		})
		require.NoError(t, err, "Failed to declare queue")

		consumer, err := broker.Consume(ctx, queueName, amqp.ConsumeOptions{})
		require.NoError(t, err, "Failed to start consumer")

		stats := rabbitmq.GetStats(broker)
		assert.Equal(t, 1, stats.ConsumingChannel)

		err = consumer.Close()
		require.NoError(t, err, "Failed to close consumer")

		stats = rabbitmq.GetStats(broker)
		assert.Equal(t, 0, stats.ConsumingChannel)
	})
}

func TestBrokerCloseWithOpenConsumer(t *testing.T) {
	amqptest.NewTestCase().Run(t, func(t *testing.T, broker amqp.Broker) {
		ctx := context.Background()

		queueName := fmt.Sprintf("test-close-queue-%d", time.Now().UnixNano())

		err := broker.DeclareQueue(ctx, queueName, amqp.DeclareQueueOptions{
			AutoDelete: true,
			Exclusive:  true,
		})
		require.NoError(t, err, "Failed to declare queue")

		// Never closed by the test, Close has to release it.
		consumer, err := broker.Consume(ctx, queueName, amqp.ConsumeOptions{})
		require.NoError(t, err, "Failed to start consumer")

		closed := make(chan error, 1)

		go func() { closed <- broker.Close() }()

		select {
		case err := <-closed:
			require.NoError(t, err, "Failed to close the broker")
		case <-time.After(5 * time.Second):
			require.FailNow(t, "Close blocked on the open consumer")
		}

		assert.False(t, consumer.IsOpen())
		assert.Equal(t, rabbitmq.BrokerStats{}, rabbitmq.GetStats(broker))

		_, err = broker.Consume(ctx, queueName, amqp.ConsumeOptions{})
		assert.Error(t, err, "Consume succeeded on a closed broker")
	})
}

const password = "s3cret"

// closedPort returns a local port nothing listens to.
func closedPort(t *testing.T) int {
	t.Helper()

	l, err := net.Listen("tcp", "127.0.0.1:0")

	require.NoError(t, err)
	require.NoError(t, l.Close())

	return l.Addr().(*net.TCPAddr).Port
}

func TestWithTracer(t *testing.T) {
	port := closedPort(t)

	for _, tt := range []struct {
		name    string
		haveURI string

		assertErr errtest.ErrorAssertion

		// The attributes of the spans, by name.
		want map[string][]record.Attribute
	}{
		{
			name:    "server down",
			haveURI: fmt.Sprintf("amqp://foo:%s@127.0.0.1:%d/", password, port),
			assertErr: errtest.ErrorAssertionFunc(
				func(t testing.TB, err error) {
					assert.ErrorIs(t, err, syscall.ECONNREFUSED)
				},
			),
			want: map[string][]record.Attribute{
				"pool.get": {
					record.Int("pool.size", 2048),
					record.Int("pool.idle", 0),
					record.Int("pool.checked_out", 0),
					record.Int("pool.get.stale", 0),
				},
				"pool.open": nil,
				"limiter.allow": {
					record.Int("limiter.n", 0),
					record.Bool("limiter.no_wait", false),
					record.Bool("limiter.allowed", true),
				},
				"amqp.connect": {
					record.String("messaging.system", "rabbitmq"),
					record.String("server.address", "127.0.0.1"),
					record.Int("server.port", port),
				},
			},
		},
		{
			name:    "invalid URI",
			haveURI: "amqp://foo:" + password + "/@127.0.0.1/",
			assertErr: errtest.ErrorAssertionFunc(
				func(t testing.TB, err error) {
					require.ErrorIs(t, err, rabbitmq.ErrInvalidURI)
					assert.NotContains(t, err.Error(), password)
				},
			),
			want: map[string][]record.Attribute{
				"pool.get": {
					record.Int("pool.size", 2048),
					record.Int("pool.idle", 0),
					record.Int("pool.checked_out", 0),
					record.Int("pool.get.stale", 0),
				},
				"pool.open": nil,
				"limiter.allow": {
					record.Int("limiter.n", 0),
					record.Bool("limiter.no_wait", false),
					record.Bool("limiter.allowed", true),
				},
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var (
				c = tracingtest.NewCollector()
				b = rabbitmq.NewBroker(
					tt.haveURI,
					rabbitmq.WithTracer(
						tracing.NewTracer(tracing.WithCollector(c)),
					),
				)
				ctx = tracing.ContextWithRemoteSpanContext(
					t.Context(),
					record.SpanContext{
						TraceID:    tracingtest.TraceID(42),
						SpanID:     tracingtest.SpanID(42),
						TraceFlags: record.FlagsSampled,
					},
				)
				got = make(map[string][]record.Attribute)
			)

			err := b.DeclareQueue(ctx, "orders", amqp.DeclareQueueOptions{})

			tt.assertErr.Assert(t, errors.Combine(err, b.Close()))

			for _, s := range c.Spans() {
				got[s.Name] = s.Attributes
			}

			assert.Equal(t, tt.want, got)
			assert.NotContains(t, fmt.Sprintf("%+v", c.Spans()), password)
		})
	}
}
