package amqputil_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"
	"github.com/upfluence/tracing/tracingtest"

	"github.com/upfluence/amqp"
	"github.com/upfluence/amqp/amqptest"
	"github.com/upfluence/amqp/amqputil"
	ttracing "github.com/upfluence/amqp/middleware/tracing"
)

// spanPaths returns the path of each span in its trace, e.g. "root/child".
func spanPaths(ss []record.Span) []string {
	var (
		paths = make([]string, 0, len(ss))
		byID  = make(map[record.SpanID]record.Span, len(ss))
	)

	for _, s := range ss {
		byID[s.SpanContext.SpanID] = s
	}

	for _, s := range ss {
		path := s.Name

		for p, ok := byID[s.Parent.SpanID]; ok; p, ok = byID[p.Parent.SpanID] {
			path = p.Name + "/" + path
		}

		paths = append(paths, path)
	}

	return paths
}

func TestWithTracer(t *testing.T) {
	var (
		c      = tracingtest.NewCollector()
		tracer = tracing.NewTracer(tracing.WithCollector(c))
		queue  = fmt.Sprintf("test-tracing-%d", time.Now().UnixNano())
	)

	amqptest.NewTestCase(
		amqptest.WithBrokerOptions(amqputil.WithTracer(tracer)),
	).Run(t, func(t *testing.T, b amqp.Broker) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)

		defer cancel()

		require.NoError(
			t,
			b.DeclareQueue(
				ctx,
				queue,
				amqp.DeclareQueueOptions{AutoDelete: true, Exclusive: true},
			),
		)

		cons, err := b.Consume(ctx, queue, amqp.ConsumeOptions{})

		require.NoError(t, err)

		defer cons.Close()

		pctx, root := tracer.Start(
			ctx,
			"root",
			tracing.WithKind(record.KindConsumer),
		)

		err = b.Publish(pctx, "", queue, amqp.Message{}, amqp.PublishOptions{})

		root.End()
		require.NoError(t, err)

		d, err := cons.Next(ctx)

		require.NoError(t, err)

		actx, end := ttracing.NewFactory(tracer).StartProcess(ctx, queue, d)
		err = cons.Ack(actx, d.DeliveryTag, amqp.AckOptions{})

		end(err)
		require.NoError(t, err)

		// The consumer holds the first channel: Publish opens another one.
		assert.ElementsMatch(
			t,
			[]string{
				"root",
				"root/publish " + queue,
				"root/publish " + queue + "/pool.get",
				"root/publish " + queue + "/pool.get/pool.open",
				"root/publish " + queue + "/process " + queue,
				"root/publish " + queue + "/process " + queue + "/ack " + queue,
			},
			spanPaths(c.Spans()),
		)
	})
}
