package tracing

import "github.com/upfluence/tracing"

// WithClock makes the start of the receive spans follow the clock given to
// the tracer.
func WithClock(c tracing.Clock) Option {
	return func(f *Factory) { f.now = c.Now }
}
