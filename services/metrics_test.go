package services

import (
	"bytes"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// series is every series of g by "name{k=v,...}" (labels sorted), as its
// value; a histogram by its count under name_count.
func series(t *testing.T, g prometheus.Gatherer) map[string]float64 {
	t.Helper()
	fams, err := g.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]float64{}
	for _, f := range fams {
		for _, m := range f.GetMetric() {
			var kv []string
			for _, l := range m.GetLabel() {
				kv = append(kv, l.GetName()+"="+l.GetValue())
			}
			slices.Sort(kv)
			name, v := f.GetName(), 0.0
			switch {
			case m.Counter != nil:
				v = m.GetCounter().GetValue()
			case m.Gauge != nil:
				v = m.GetGauge().GetValue()
			case m.Histogram != nil:
				name, v = name+"_count", float64(m.GetHistogram().GetSampleCount())
			}
			out[name+"{"+strings.Join(kv, ",")+"}"] = v
		}
	}
	return out
}

// startSeries is every series that exists from the start, as the brief lists
// them: with its labels, none for cache_bytes (made by the first scan).
func startSeries() []string {
	var s []string
	for _, o := range []string{"ok", "not_found", "overloaded", "method", "blocked", "off", "refused", "verdict",
		"busy", "gone", "denied", "changed", "no_range", "unreachable"} {
		s = append(s, "link_seeder_requests_total{outcome="+o+"}")
	}
	for _, k := range []string{"chunk", "exact", "check", "tail", "watch", "poster"} {
		for _, o := range []string{"ok", "gone", "denied", "changed", "no_range", "refused", "off", "unreachable", "busy"} {
			s = append(s, "link_seeder_upstream_requests_total{kind="+k+",outcome="+o+"}")
		}
	}
	for _, f := range []string{"cache", "source"} {
		for _, v := range []string{"self", "other", "unknown"} {
			s = append(s, "link_seeder_bytes_total{dir=tx,from="+f+",viewer="+v+"}")
		}
	}
	s = append(s, "link_seeder_bytes_total{dir=rx,from=source,viewer=self}",
		"link_seeder_upstream_ttfb_seconds_count{}", "link_seeder_inflight{}", "link_seeder_fp_mismatch_total{at=id}", "link_seeder_fp_mismatch_total{at=locator}")
	for _, op := range []string{"hit", "miss", "write", "skip", "drop"} {
		s = append(s, "link_seeder_cache_chunks_total{op="+op+"}")
	}
	for _, o := range []string{"ok", "gone", "denied", "changed", "refused", "off", "unreachable", "busy"} {
		s = append(s, "link_seeder_locate_total{outcome="+o+"}")
	}
	return s
}

// The series exist in the process's registry, and a fresh registry holds
// each at 0: the values of the process's own depend on the tests before.
func TestMetricsStartAtZero(t *testing.T) {
	have := series(t, prometheus.DefaultGatherer)
	fresh := prometheus.NewRegistry()
	newMetrics(fresh)
	zero := series(t, fresh)
	for _, k := range startSeries() {
		if _, ok := have[k]; !ok {
			t.Errorf("%s is not in the registry", k)
		}
		if v, ok := zero[k]; !ok || v != 0 {
			t.Errorf("%s at start: %v (exists %v), want 0", k, v, ok)
		}
	}
}

// delta is what the series moved by since before.
func delta(t *testing.T, before map[string]float64) map[string]float64 {
	t.Helper()
	out := map[string]float64{}
	for k, v := range series(t, prometheus.DefaultGatherer) {
		if d := v - before[k]; d != 0 && strings.HasPrefix(k, "link_seeder_") && !strings.HasPrefix(k, "link_seeder_upstream_ttfb") && !strings.HasPrefix(k, "link_seeder_cache_bytes") {
			out[k] = d
		}
	}
	return out
}

func wantDelta(t *testing.T, got, want map[string]float64) {
	t.Helper()
	if fmt.Sprint(got) != fmt.Sprint(want) { // fmt prints maps sorted
		t.Fatalf("moved %v, want %v", got, want)
	}
}

// sessionReq is linkReq of session.
func sessionReq(id, session string) *http.Request {
	r := linkReq(http.MethodGet, id, "b.mp4", "")
	r.Header.Set("X-Session-ID", session)
	return r
}

func TestMetricsOnEvents(t *testing.T) {
	quietLog(t)
	data := fill(6 << 20)
	s, dataDir, id, _ := seedOne(t, data)
	read := func(s *LinkSeeder, session string) {
		t.Helper()
		if rec := serve(s, sessionReq(id, session)); rec.Code != 200 || !bytes.Equal(rec.Body.Bytes(), data) {
			t.Fatalf("%d, %d bytes", rec.Code, rec.Body.Len())
		}
	}
	const mib = float64(6 << 20)

	before := series(t, prometheus.DefaultGatherer)
	read(s, "A")
	wantDelta(t, delta(t, before), map[string]float64{
		"link_seeder_bytes_total{dir=rx,from=source,viewer=self}":    mib,
		"link_seeder_bytes_total{dir=tx,from=source,viewer=self}":    mib,
		"link_seeder_cache_chunks_total{op=write}":                   2,
		"link_seeder_cache_chunks_total{op=miss}":                    2,
		"link_seeder_upstream_requests_total{kind=chunk,outcome=ok}": 2,
		"link_seeder_upstream_requests_total{kind=tail,outcome=ok}":  1,
		"link_seeder_requests_total{outcome=ok}":                     1,
	})
	if v := testutil.ToFloat64(mt.inflight); v != 0 {
		t.Fatalf("inflight %v after the read", v)
	}

	before = series(t, prometheus.DefaultGatherer)
	read(s, "B")
	wantDelta(t, delta(t, before), map[string]float64{
		"link_seeder_bytes_total{dir=tx,from=cache,viewer=other}": mib,
		"link_seeder_cache_chunks_total{op=hit}":                  2,
		"link_seeder_requests_total{outcome=ok}":                  1,
	})

	// A pod that came up since: its memory has no writer of the chunks, and
	// the source is asked once whether the version stands.
	c := testContext(t, filepath.Join(dataDir, testShards))
	s2, err := NewLinkSeeder(c, NewTouchMap(c), s.lsm, s.src, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	before = series(t, prometheus.DefaultGatherer)
	read(s2, "A")
	wantDelta(t, delta(t, before), map[string]float64{
		"link_seeder_bytes_total{dir=tx,from=cache,viewer=unknown}":  mib,
		"link_seeder_cache_chunks_total{op=hit}":                     2,
		"link_seeder_upstream_requests_total{kind=check,outcome=ok}": 1,
		"link_seeder_requests_total{outcome=ok}":                     1,
	})
}

// Refusals count by class, else by status.
func TestMetricsRefusals(t *testing.T) {
	quietLog(t)
	s, _, id, _ := seedOne(t, fill(1000))
	before := series(t, prometheus.DefaultGatherer)
	serve(s, linkReq(http.MethodGet, id, "other.mp4", ""))
	serve(s, linkReq(http.MethodPost, id, "b.mp4", ""))
	serve(s, linkReq(http.MethodGet, "a71016d624820000000000000000000000000000", "b.mp4", "")) // no such link
	wantDelta(t, delta(t, before), map[string]float64{
		"link_seeder_requests_total{outcome=not_found}": 2,
		"link_seeder_requests_total{outcome=method}":    1,
	})
}

func TestCacheBytesScan(t *testing.T) {
	quietLog(t)
	s, dataDir, _, _ := seedOne(t, fill(1000))
	size := func(p string, n int64) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		f, err := os.Create(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Truncate(n); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()
	}
	size(filepath.Join(dataDir, "data1", lsID, "link", "aaaaaaaa.0"), 4<<20)
	size(filepath.Join(dataDir, "data1", lsID, "link", "aaaaaaaa.1"), 1<<20)
	if err := os.MkdirAll(filepath.Join(dataDir, "data1", lsID, "link", "dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	size(filepath.Join(dataDir, "data1", "0123456789abcdef0123456789abcdef01234567", "files", "f"), 7<<20)
	if err := os.MkdirAll(filepath.Join(dataDir, "data2"), 0o755); err != nil {
		t.Fatal(err)
	}
	s.sweep(time.Now())
	for shard, want := range map[string]float64{"data1": 5 << 20, "data2": 0} {
		if got := testutil.ToFloat64(mt.cacheBytes.WithLabelValues(shard, "chunk")); got != want {
			t.Errorf("%s: %v, want %v", shard, got, want)
		}
	}
}

func TestHotBytes(t *testing.T) {
	vec := func() (*hotBytes, *prometheus.CounterVec) {
		v := newMetrics(prometheus.NewRegistry()).hotBytes
		return newHotBytes(v), v
	}
	t0 := time.Date(2026, 12, 4, 23, 0, 0, 0, time.UTC)
	t.Run("threshold", func(t *testing.T) {
		h, v := vec()
		h.add("id1", 1<<30-1, t0)
		h.add("id2", 1<<30, t0)
		if n := testutil.CollectAndCount(v); n != 0 {
			t.Fatalf("%d series at the threshold", n)
		}
		h.add("id1", 2, t0)
		if got := testutil.ToFloat64(v.WithLabelValues("id1")); got != 1<<30+1 {
			t.Fatalf("%v, want the day's bytes", got)
		}
		h.add("id1", 5, t0)
		if got := testutil.ToFloat64(v.WithLabelValues("id1")); got != 1<<30+6 {
			t.Fatalf("%v, want every byte after", got)
		}
	})
	t.Run("five", func(t *testing.T) {
		h, v := vec()
		for i := range 6 {
			h.add(fmt.Sprint("id", i), 1<<30+1, t0)
		}
		if n := testutil.CollectAndCount(v); n != 5 {
			t.Fatalf("%d series, want 5", n)
		}
		// The next UTC day starts afresh.
		h.add("id0", 1, t0.Add(time.Hour))
		if n := testutil.CollectAndCount(v); n != 0 {
			t.Fatalf("%d series on the next day, want 0", n)
		}
		h.add("id5", 1<<30+1, t0.Add(time.Hour))
		if n := testutil.CollectAndCount(v); n != 1 {
			t.Fatalf("%d series, want a hot ID of the new day", n)
		}
	})
	t.Run("tracked IDs capped", func(t *testing.T) {
		h, v := vec()
		for i := range hotTrackMax {
			h.add(fmt.Sprint("id", i), 1, t0)
		}
		h.add("late", 2<<30, t0)
		if n := testutil.CollectAndCount(v); n != 0 {
			t.Fatalf("%d series for an ID past the cap", n)
		}
		h.add("id0", 2<<30, t0)
		if n := testutil.CollectAndCount(v); n != 1 {
			t.Fatalf("%d series, want a tracked ID to go hot", n)
		}
	})
}

// The bytes sent of an ID past the threshold reach its series.
func TestHotBytesFromReads(t *testing.T) {
	quietLog(t)
	data := fill(1 << 20)
	s, _, id, _ := seedOne(t, data)
	s.hot = newHotBytes(newMetrics(prometheus.NewRegistry()).hotBytes)
	readAll(t, s, id, data)
	if n := testutil.CollectAndCount(s.hot.vec); n != 0 {
		t.Fatalf("%d series under the threshold", n)
	}
	s.hot.add(id, 1<<30, s.now())
	readAll(t, s, id, data)
	if got := testutil.ToFloat64(s.hot.vec.WithLabelValues(id)); got != 1<<30+2<<20 {
		t.Fatalf("%v, want the threshold's bytes and both reads", got)
	}
}

func TestFPMismatchCounted(t *testing.T) {
	quietLog(t)
	a := fill(6 << 20)
	b := bytes.Clone(a)
	for i := len(b) - 64<<10; i < len(b); i++ {
		b[i] ^= 0xff
	}
	id, desc := mkMP4(t, a)
	src := &mediaSource{content: b}
	s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, map[string][]byte{id: desc})
	before := testutil.ToFloat64(mt.fpMismatch.WithLabelValues("id"))
	if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "")); rec.Code != 404 {
		t.Fatalf("%d, want 404 changed", rec.Code)
	}
	if got := testutil.ToFloat64(mt.fpMismatch.WithLabelValues("id")) - before; got != 1 {
		t.Fatalf("fp mismatch moved by %v, want 1", got)
	}
}

// An exact range is read from the source as asked: its bytes are rx and tx.
func TestMetricsExactRead(t *testing.T) {
	quietLog(t)
	s, _, id, _ := seedOne(t, fill(1<<20))
	before := series(t, prometheus.DefaultGatherer)
	if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=100-199")); rec.Code != 206 {
		t.Fatalf("%d", rec.Code)
	}
	wantDelta(t, delta(t, before), map[string]float64{
		"link_seeder_bytes_total{dir=rx,from=source,viewer=self}":    100,
		"link_seeder_bytes_total{dir=tx,from=source,viewer=self}":    100,
		"link_seeder_upstream_requests_total{kind=exact,outcome=ok}": 1,
		"link_seeder_requests_total{outcome=ok}":                     1,
	})
}
