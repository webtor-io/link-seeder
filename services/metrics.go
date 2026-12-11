package services

import (
	"crypto/sha1"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// The link_seeder_* series. Every series with known labels is made at start
// with Add(0), so a rate over it is defined before its first event and an
// alert on a missing series means a missing pod.

var (
	// requestOutcomes are the outcome labels of link_seeder_requests_total:
	// the class of a refusal as X-Link-Error names it, else what the status
	// says. error is a failure of this pod's disk (500).
	requestOutcomes = []string{"ok", "not_found", "overloaded", "method", "error",
		classBlocked, classOff, classRefused, classVerdict, classBusy, classGone, classDenied,
		classChanged, classNoRange, classUnreachable}
	upstreamKinds    = []string{"chunk", "exact", "check", "head", "tail", "watch", "poster"}
	upstreamOutcomes = []string{"ok", classGone, classDenied, classChanged, classNoRange,
		classRefused, classOff, classUnreachable, classBusy}
	chunkOps  = []string{"hit", "miss", "write", "skip", "drop"}
	bytesFrom = []string{"cache", "source"}
	viewers   = []string{"self", "other", "unknown"}
	// locateOutcomes are the outcome labels of link_seeder_locate_total.
	locateOutcomes = []string{"ok", classGone, classDenied, classChanged, classRefused, classOff, classUnreachable, classBusy}
)

type metrics struct {
	requests   *prometheus.CounterVec
	upstream   *prometheus.CounterVec
	bytes      *prometheus.CounterVec
	ttfb       prometheus.Histogram
	inflight   prometheus.Gauge
	chunks     *prometheus.CounterVec
	fpMismatch *prometheus.CounterVec
	cacheBytes *prometheus.GaugeVec
	hotBytes   *prometheus.CounterVec
	locate     *prometheus.CounterVec
}

// newMetrics registers the series with reg.
func newMetrics(reg prometheus.Registerer) *metrics {
	m := &metrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "link_seeder_requests_total",
			Help: "Link reads by outcome."}, []string{"outcome"}),
		upstream: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "link_seeder_upstream_requests_total",
			Help: "Requests to link sources by kind and outcome."}, []string{"kind", "outcome"}),
		bytes: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "link_seeder_bytes_total",
			Help: "Bytes sent to viewers (tx) and read from sources (rx), by where they came from and whether the viewer's session is the one that fetched them."}, []string{"dir", "from", "viewer"}),
		ttfb: prometheus.NewHistogram(prometheus.HistogramOpts{Name: "link_seeder_upstream_ttfb_seconds",
			Help:    "Time to the first byte of a source's answer.",
			Buckets: []float64{.05, .1, .25, .5, 1, 2.5, 5, 10, 30}}),
		inflight: prometheus.NewGauge(prometheus.GaugeOpts{Name: "link_seeder_inflight",
			Help: "Link answers in progress."}),
		chunks: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "link_seeder_cache_chunks_total",
			Help: "Chunk cache events."}, []string{"op"}),
		fpMismatch: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "link_seeder_fp_mismatch_total",
			Help: "Checks of a version's edges (chunk 0, or a check before a later chunk) that are not the descriptor's fp, by what a match holds for: id, or locator (a clip without a strong ETag)."}, []string{"at"}),
		cacheBytes: prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "link_seeder_cache_bytes",
			Help: "Bytes of link chunks on a shard, counted every 10 minutes."}, []string{"shard", "kind"}),
		hotBytes: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "link_seeder_hot_bytes_total",
			Help: "Bytes sent of the resources that sent over 1 GiB on this pod today (UTC), at most 5."}, []string{"resource_id"}),
		locate: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "link_seeder_locate_total",
			Help: "Locate calls to link-resolver by outcome: ok, or the X-Link-Error class of the refusal."}, []string{"outcome"}),
	}
	reg.MustRegister(m.requests, m.upstream, m.bytes, m.ttfb, m.inflight, m.chunks, m.fpMismatch, m.cacheBytes, m.hotBytes, m.locate)
	for _, o := range requestOutcomes {
		m.requests.WithLabelValues(o).Add(0)
	}
	for _, k := range upstreamKinds {
		for _, o := range upstreamOutcomes {
			m.upstream.WithLabelValues(k, o).Add(0)
		}
	}
	for _, f := range bytesFrom {
		for _, v := range viewers {
			m.bytes.WithLabelValues("tx", f, v).Add(0)
		}
	}
	m.bytes.WithLabelValues("rx", "source", "self").Add(0)
	for _, o := range chunkOps {
		m.chunks.WithLabelValues(o).Add(0)
	}
	for _, a := range []string{"id", "locator"} {
		m.fpMismatch.WithLabelValues(a).Add(0)
	}
	for _, o := range locateOutcomes {
		m.locate.WithLabelValues(o).Add(0)
	}
	return m
}

// mt is the process's metrics.
var mt = newMetrics(prometheus.DefaultRegisterer)

// outcomeOf is the requests_total outcome of a refusal.
func outcomeOf(status int, class string) string {
	switch {
	case class != "":
		return class
	case status == 404:
		return "not_found"
	case status == 503:
		return "overloaded"
	}
	return "error"
}

// upstreamOutcome is the upstream_requests_total outcome of a fetch's class.
func upstreamOutcome(class string) string {
	if class == "" {
		return "ok"
	}
	return class
}

const (
	writersMax = 100000
	writersTTL = 24 * time.Hour
)

type writer struct {
	session [sha1.Size]byte
	at      time.Time
}

// wrote remembers the session that fetched chunk key, for the viewer label:
// in the pod's memory only, at most writersMax entries for a day; past it a
// chunk's viewer is unknown.
func (s *LinkSeeder) wrote(key, session string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.writers[key]; !ok && len(s.writers) >= writersMax {
		return
	}
	s.writers[key] = writer{sha1.Sum([]byte(session)), s.now()}
}

// viewerOf says whether session fetched the chunk key from the source.
func (s *LinkSeeder) viewerOf(key, session string) string {
	s.mu.Lock()
	w, ok := s.writers[key]
	s.mu.Unlock()
	switch {
	case !ok:
		return "unknown"
	case w.session == sha1.Sum([]byte(session)):
		return "self"
	}
	return "other"
}

// sent counts n bytes of tx from where f's bytes are: a chunk on disk, or
// the source's through a download, and for the hot IDs.
func (lr *linkReader) sent(f *chunkFetch, n int) {
	if n <= 0 {
		return
	}
	session := sessionKey(lr.r, lr.l.ID)
	switch {
	case f == nil: // the exact read, the viewer's own
		mt.bytes.WithLabelValues("tx", "source", "self").Add(float64(n))
	case f.disk:
		mt.bytes.WithLabelValues("tx", "cache", lr.s.viewerOf(f.key, session)).Add(float64(n))
	default:
		v := "other"
		if f.session == session {
			v = "self"
		}
		mt.bytes.WithLabelValues("tx", "source", v).Add(float64(n))
	}
	lr.s.hot.add(lr.l.ID, int64(n), lr.s.now())
}
