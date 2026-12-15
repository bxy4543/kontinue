package telemetry

import (
	"strings"
	"testing"
	"time"
)

func TestDurationHistogram(t *testing.T) {
	var h DurationHistogram
	for _, d := range []time.Duration{-1, 10 * time.Millisecond, 650 * time.Millisecond, time.Minute} {
		h.Observe(d)
	}
	var b strings.Builder
	h.Write(&b, "latency_seconds")
	for _, want := range []string{`{le="0.01"} 1`, `{le="0.65"} 2`, `{le="+Inf"} 3`, "latency_seconds_count 3"} {
		if !strings.Contains(b.String(), want) {
			t.Fatalf("missing %q in %s", want, b.String())
		}
	}
}
