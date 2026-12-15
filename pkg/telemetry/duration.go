package telemetry

import (
	"fmt"
	"io"
	"sync"
	"time"
)

// DurationHistogram has fixed buckets and no request-derived labels. Each
// observation updates one bucket. Scrapes convert counts to cumulative form.
type DurationHistogram struct {
	mu      sync.Mutex
	counts  [len(durationBounds) + 1]uint64
	seconds float64
}

var durationBounds = [...]time.Duration{
	10 * time.Millisecond, 25 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond,
	200 * time.Millisecond, 300 * time.Millisecond, 400 * time.Millisecond, 500 * time.Millisecond,
	650 * time.Millisecond, 800 * time.Millisecond, time.Second, 1500 * time.Millisecond,
	2 * time.Second, 5 * time.Second, 10 * time.Second, 30 * time.Second,
}

func (h *DurationHistogram) Observe(d time.Duration) {
	if d < 0 {
		return
	}
	i := 0
	for i < len(durationBounds) && d > durationBounds[i] {
		i++
	}
	h.mu.Lock()
	h.counts[i]++
	h.seconds += d.Seconds()
	h.mu.Unlock()
}

func (h *DurationHistogram) Write(w io.Writer, name string) {
	h.mu.Lock()
	counts, sum := h.counts, h.seconds
	h.mu.Unlock()
	fmt.Fprintf(w, "# TYPE %s histogram\n", name)
	var n uint64
	for i, b := range durationBounds {
		n += counts[i]
		fmt.Fprintf(w, "%s_bucket{le=\"%g\"} %d\n", name, b.Seconds(), n)
	}
	n += counts[len(durationBounds)]
	fmt.Fprintf(w, "%s_bucket{le=\"+Inf\"} %d\n%s_sum %g\n%s_count %d\n", name, n, name, sum, name, n)
}
