package tracing

import (
	"strings"

	"github.com/upfluence/tracing/propagation"
)

var _ propagation.Carrier = HeaderCarrier(nil)

// HeaderCarrier is a propagation.Carrier backed by the headers of a message.
//
// Unlike the AMQP headers, its keys are case insensitive: uthrift-go sends
// the trace context as Traceparent, and a message holding both spellings
// would have two parents.
type HeaderCarrier map[string]any

// Get returns the value of the header, the one spelled as k first.
func (hc HeaderCarrier) Get(k string) string {
	if v, ok := hc[k]; ok {
		return headerString(v)
	}

	for hk, v := range hc {
		if strings.EqualFold(hk, k) {
			return headerString(v)
		}
	}

	return ""
}

// Set sets the header, in place of its other spellings.
func (hc HeaderCarrier) Set(k string, v string) {
	for hk := range hc {
		if strings.EqualFold(hk, k) {
			delete(hc, hk)
		}
	}

	hc[k] = v
}

func headerString(v any) string {
	switch vv := v.(type) {
	case string:
		return vv
	case []byte:
		return string(vv)
	}

	return ""
}
