package services

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	// hotThreshold is the bytes of one ID sent in a UTC day past which it is hot.
	hotThreshold = 1 << 30
	// hotMaxIDs is how many IDs are hot at once: the series of a day.
	hotMaxIDs = 5
	// hotTrackMax is how many IDs a day's bytes are summed for.
	hotTrackMax = 100000
)

// hotBytes sums the bytes sent per ID over a UTC day, and counts those of
// the first hotMaxIDs IDs past hotThreshold in vec.
type hotBytes struct {
	vec *prometheus.CounterVec

	mu    sync.Mutex
	day   string
	bytes map[string]int64
	hot   map[string]bool
}

func newHotBytes(vec *prometheus.CounterVec) *hotBytes {
	return &hotBytes{vec: vec, bytes: map[string]int64{}, hot: map[string]bool{}}
}

// add counts n bytes of id sent at now. An ID that goes hot has its day's
// bytes so far added to its series, then every further one; the day's change
// resets the series and the sums.
func (h *hotBytes) add(id string, n int64, now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if day := now.UTC().Format(time.DateOnly); day != h.day {
		h.vec.Reset()
		clear(h.bytes)
		clear(h.hot)
		h.day = day
	}
	if _, ok := h.bytes[id]; !ok && len(h.bytes) >= hotTrackMax {
		return // ponytail: an ID first sent past the cap is not counted today
	}
	h.bytes[id] += n
	switch {
	case h.hot[id]:
		h.vec.WithLabelValues(id).Add(float64(n))
	case h.bytes[id] > hotThreshold && len(h.hot) < hotMaxIDs:
		h.hot[id] = true
		h.vec.WithLabelValues(id).Add(float64(h.bytes[id]))
	}
}
