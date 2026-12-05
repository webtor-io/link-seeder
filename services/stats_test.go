package services

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/webtor-io/torrent-store/links"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSourceRate(t *testing.T) {
	quietLog(t)
	data := fill(6 << 20)
	s, _, id, _ := seedOne(t, data)
	clk := testClock(s)
	e := s.openStat(id)
	readAll(t, s, id, data) // 6 MiB from the source, all in one second of the clock
	if r := s.rate(e); r != 0 {
		t.Fatalf("rate %d in the second the bytes came, want 0: whole seconds only", r)
	}
	clk.Add(int64(time.Second))
	if r := s.rate(e); r != 6<<20/5 {
		t.Fatalf("rate %d, want %d", r, 6<<20/5)
	}
	clk.Add(int64(5 * time.Second))
	if r := s.rate(e); r != 0 {
		t.Fatalf("rate %d six seconds on, want 0", r)
	}
	if s.openStat(id) != e {
		t.Fatal("a second stream of the ID got an entry of its own")
	}
	s.closeStat(id)
	s.closeStat(id)
	s.rx(id, 1) // no stream: nothing is made
	if len(s.stats) != 0 {
		t.Fatalf("%d entries after the last stream", len(s.stats))
	}
}

// The second being counted does not share a cell with the oldest second of
// the window rate reads.
func TestSourceRateWindowEdge(t *testing.T) {
	s, _, _ := newTestSeeder(t, nil, nil)
	clk := testClock(s)
	e := s.openStat("a")
	defer s.closeStat("a")
	s.rx("a", 500)
	clk.Add(int64(rateWindow * time.Second))
	s.rx("a", 1000)
	if r := s.rate(e); r != 100 {
		t.Fatalf("rate %d, want 500/5", r)
	}
}

func TestSourceRateExact(t *testing.T) {
	quietLog(t)
	s, _, id, _ := seedOne(t, fill(1000))
	clk := testClock(s)
	e := s.openStat(id)
	defer s.closeStat(id)
	if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-99")); rec.Code != 206 {
		t.Fatalf("%d", rec.Code)
	}
	clk.Add(int64(time.Second))
	if r := s.rate(e); r != 20 {
		t.Fatalf("rate %d, want 100/5", r)
	}
}

func TestCachedBytes(t *testing.T) {
	quietLog(t)
	data := fill(6 << 20) // chunk 0 of 4 MiB, chunk 1 of 2 MiB
	s, dataDir, id, _ := seedOne(t, data)
	l, err := s.lsm.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	dir := linkDir(t, dataDir, id)
	if got := s.cached(l); got != 0 {
		t.Fatalf("no dir: %d", got)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("cached made the ID's dir")
	}
	if _, err := os.Stat(dir + ".touch"); !os.IsNotExist(err) {
		t.Fatal("cached made the dir's .touch")
	}
	if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-4194303")); rec.Code != 206 {
		t.Fatalf("%d", rec.Code)
	}
	waitFetches(t, s)
	if got := s.cached(l); got != 4<<20 {
		t.Fatalf("chunk 0: %d", got)
	}
	readAll(t, s, id, data)
	waitFetches(t, s) // a reader may finish before its chunk is renamed in
	if got := s.cached(l); got != 6<<20 {
		t.Fatalf("both chunks: %d", got)
	}
	ld := filepath.Join(dir, "link")
	for _, name := range []string{"0badc0de.0", ".tmp-" + l.VK8 + ".1-x", l.VK8 + ".2", l.VK8 + ".-1", l.VK8 + ".18446744073709551615"} {
		if err := os.WriteFile(filepath.Join(ld, name), make([]byte, 4<<20), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if got := s.cached(l); got != 6<<20 {
		t.Fatalf("another version, a temp file or no chunk of the file counted: %d", got)
	}
	old := time.Now().Add(-25 * time.Hour)
	if err := os.Chtimes(filepath.Join(ld, l.VK8+".1"), old, old); err != nil {
		t.Fatal(err)
	}
	if got := s.cached(l); got != 4<<20 {
		t.Fatalf("a chunk of 25 h counted: %d", got)
	}
	if err := os.Truncate(filepath.Join(ld, l.VK8+".0"), 100); err != nil {
		t.Fatal(err)
	}
	if got := s.cached(l); got != 0 {
		t.Fatalf("a short chunk counted: %d", got)
	}
}

func TestCachedOff(t *testing.T) {
	quietLog(t)
	data := fill(1000)
	s, _, id, _ := seedOne(t, data)
	readAll(t, s, id, data)
	waitFetches(t, s)
	l, _ := s.lsm.Get(id)
	if got := s.cached(l); got != 1000 {
		t.Fatalf("%d", got)
	}
	s.cache = cacheOff(t)
	if got := s.cached(l); got != 0 {
		t.Fatalf("the cache is off, nothing is read from disk: %d", got)
	}
}

func TestStatsFrame(t *testing.T) {
	quietLog(t)
	data := fill(6 << 20)
	s, _, id, _ := seedOne(t, data)
	clk := testClock(s)
	t0 := s.now()
	e := s.openStat(id)
	defer s.closeStat(id)
	first := s.frameOf(e)
	s.checks.Wait() // the check it started answers at t0
	if want := (statFrame{Total: 6 << 20, Status: 1, Source: sourceStat{Host: "files.example.org"}}); first != want {
		t.Fatalf("first frame %+v, want %+v", first, want)
	}
	readAll(t, s, id, data)
	waitFetches(t, s) // a reader may finish before its chunk is renamed in
	if f := s.frameOf(e); f != first {
		t.Fatalf("recomputed within the second: %+v", f)
	}
	clk.Add(int64(time.Second))
	want := statFrame{Total: 6 << 20, Completed: 6 << 20, Status: 1, Source: sourceStat{
		Host: "files.example.org", State: "ok", Rate: 6 << 20 / 5, CheckedAt: t0.Unix()}}
	if f := s.frameOf(e); f != want {
		t.Fatalf("after the read %+v, want %+v", f, want)
	}
}

func TestStatsStoreVerdict(t *testing.T) {
	quietLog(t)
	id, _ := mkMP4(t, fill(1000))
	for _, c := range []struct {
		name  string
		err   error
		class string
	}{
		{"no record", status.Error(codes.NotFound, "no link"), classRefused},
		{"ban", status.Error(codes.PermissionDenied, "banned"), classBlocked},
		{"host denied", hostDenied("torrent-store"), classOff},
		{"store down", status.Error(codes.Unavailable, "store down"), classVerdict},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, _, _ := newTestSeeder(t, nil, nil)
			var pulls atomic.Int64
			s.lsm.pull = func(context.Context, string) ([]byte, error) {
				pulls.Add(1)
				return nil, errors.Wrap(c.err, "failed to pull link from the torrent store")
			}
			clk := testClock(s)
			e := s.openStat(id)
			defer s.closeStat(id)
			if f := s.frameOf(e); f != (statFrame{Status: 1, Source: sourceStat{State: c.class}}) {
				t.Fatalf("%+v, want %s and nothing else", f, c.class)
			}
			for range 29 {
				clk.Add(int64(time.Second))
				s.frameOf(e)
			}
			if n := pulls.Load(); n != 1 {
				t.Fatalf("%d pulls within 30 s, want 1: the refusal is held", n)
			}
			clk.Add(int64(time.Second))
			s.frameOf(e)
			if n := pulls.Load(); n != 2 {
				t.Fatalf("%d pulls at 30 s, want 2", n)
			}
		})
	}
}

// Without a store every link is off, and the disk is not looked at.
func TestStatsNoStore(t *testing.T) {
	data := t.TempDir()
	s, err := NewLinkSeeder(testContext(t, data), testTouchMap(t, data), nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	e := s.openStat(lsID)
	if f := s.frameOf(e); f != (statFrame{Status: 1, Source: sourceStat{State: classOff}}) {
		t.Fatalf("%+v", f)
	}
	if ents, _ := os.ReadDir(data); len(ents) != 0 {
		t.Fatalf("a refused ID made %d entries in DATA_DIR", len(ents))
	}
}

// Review Focus 2: a ban lands while the page is open.
func TestStatsBanWhileOpen(t *testing.T) {
	quietLog(t)
	data := fill(6 << 20)
	s, _, id, src := seedOne(t, data)
	_, desc := mkMP4(t, data)
	var banned atomic.Bool
	s.lsm = newLinkStoreMap(50 * time.Millisecond)
	s.lsm.pull = func(context.Context, string) ([]byte, error) {
		if banned.Load() {
			return nil, status.Error(codes.PermissionDenied, "banned")
		}
		return desc, nil
	}
	readAll(t, s, id, data)
	waitFetches(t, s) // a reader may finish before its chunk is renamed in
	clk := testClock(s)
	e := s.openStat(id)
	defer s.closeStat(id)
	if f := s.frameOf(e); f.Completed != 6<<20 {
		t.Fatalf("before the ban %+v", f)
	}
	banned.Store(true)
	time.Sleep(80 * time.Millisecond) // the descriptor's TTL in lsm
	clk.Add(int64(time.Second))
	f := s.frameOf(e)
	if f.Source.State != classBlocked || f.Source.Host != "files.example.org" || f.Total != 6<<20 || f.Completed != 0 {
		t.Fatalf("after the ban %+v, want blocked, host and size kept, 0 in cache", f)
	}
	n := len(src.seen())
	tick(s, clk, e, confirmEvery)
	if len(src.seen()) != n {
		t.Fatal("the source was asked after the ban")
	}
}

// A sweep forgets the source's answer; the frame keeps it, so it does not go
// back to "" until the next answer.
func TestStatsStateOnlyForward(t *testing.T) {
	quietLog(t)
	data := fill(1000)
	s, _, id, _ := seedOne(t, data)
	clk := testClock(s)
	t0 := s.now()
	readAll(t, s, id, data)
	e := s.openStat(id)
	defer s.closeStat(id)
	if f := s.frameOf(e); f.Source.State != "ok" || f.Source.CheckedAt != t0.Unix() {
		t.Fatalf("before the sweep %+v, want ok at t0", f)
	}
	clk.Add(int64(confirmEvery))
	s.sweep(s.now())
	if st, _ := s.lastAnswer(id); st != "" {
		t.Fatalf("the sweep kept the answer %q", st)
	}
	if f := s.frameOf(e); f.Source.State != "ok" || f.Source.CheckedAt != t0.Unix() {
		t.Fatalf("after the sweep %+v, want ok at t0", f)
	}
	s.checks.Wait() // the answer is 60 s old: the frame started a check

	// Two answers in one instant of the clock: the frame takes the later.
	clk.Add(int64(time.Second))
	s.answered(context.Background(), id, "", classBusy)
	if f := s.frameOf(e); f.Source.State != classBusy {
		t.Fatalf("after busy %+v", f)
	}
	s.answered(context.Background(), id, "", "")
	clk.Add(int64(time.Second))
	if f := s.frameOf(e); f.Source.State != "ok" {
		t.Fatalf("after ok in the same instant %+v, want ok", f)
	}
}

// zeroRanges counts the checks among a source's requests: bytes=0-0.
func zeroRanges(seen []string) int {
	n := 0
	for _, r := range seen {
		if r == "bytes=0-0" {
			n++
		}
	}
	return n
}

// tick moves clk by d, computes e's frame and waits for the check it started.
func tick(s *LinkSeeder, clk *atomic.Int64, e *linkStat, d time.Duration) statFrame {
	clk.Add(int64(d))
	f := s.frameOf(e)
	s.checks.Wait()
	return f
}

func TestStatsCheckCadence(t *testing.T) {
	quietLog(t)
	s, _, id, src := seedOne(t, fill(1000))
	clk := testClock(s)
	t0 := s.now()
	e := s.openStat(id)
	defer s.closeStat(id)
	before := testutil.ToFloat64(mt.upstream.WithLabelValues("watch", "ok"))
	tick(s, clk, e, 0) // nothing known: the source is asked
	if f := tick(s, clk, e, time.Second); f.Source.State != "ok" || f.Source.CheckedAt != t0.Unix() {
		t.Fatalf("%+v, want ok at %d", f.Source, t0.Unix())
	}
	for range 58 { // to t0+59 s
		tick(s, clk, e, time.Second)
	}
	if n := zeroRanges(src.seen()); n != 1 {
		t.Fatalf("%d checks within 60 s, want 1", n)
	}
	tick(s, clk, e, time.Second) // t0+60 s
	if n := zeroRanges(src.seen()); n != 2 {
		t.Fatalf("%d checks at 60 s, want 2", n)
	}
	if d := testutil.ToFloat64(mt.upstream.WithLabelValues("watch", "ok")) - before; d != 2 {
		t.Fatalf("upstream_requests_total{kind=watch,outcome=ok} moved %v, want 2", d)
	}
}

// A read's own answer counts: no check for 60 s after it.
func TestStatsCheckAfterRead(t *testing.T) {
	quietLog(t)
	data := fill(1000)
	s, _, id, src := seedOne(t, data)
	clk := testClock(s)
	readAll(t, s, id, data)
	e := s.openStat(id)
	defer s.closeStat(id)
	for range 59 {
		tick(s, clk, e, time.Second)
	}
	if n := zeroRanges(src.seen()); n != 0 {
		t.Fatalf("%d checks while a read's answer was under 60 s old", n)
	}
	tick(s, clk, e, time.Second)
	if n := zeroRanges(src.seen()); n != 1 {
		t.Fatalf("%d checks at 60 s, want 1", n)
	}
}

func TestStatsCheckRefusal(t *testing.T) {
	quietLog(t)
	s, _, id, src := seedSwap(t, fill(1000))
	src.set(statusSource(http.StatusServiceUnavailable))
	clk := testClock(s)
	t0 := s.now()
	e := s.openStat(id)
	defer s.closeStat(id)
	tick(s, clk, e, 0)
	if f := tick(s, clk, e, time.Second); f.Source.State != classUnreachable || f.Source.CheckedAt != t0.Unix() {
		t.Fatalf("%+v, want unreachable at %d", f.Source, t0.Unix())
	}
	for range 58 {
		tick(s, clk, e, time.Second)
	}
	if n := len(src.ranges()); n != 1 {
		t.Fatalf("%d checks within 60 s, want 1: a refusal is an answer too", n)
	}
}

// Review Focus 3: a link cached whole is watched all the same.
func TestStatsCheckGone(t *testing.T) {
	quietLog(t)
	data := fill(6 << 20)
	s, _, id, src := seedSwap(t, data)
	readAll(t, s, id, data)
	waitFetches(t, s) // a reader may finish before its chunk is renamed in
	clk := testClock(s)
	e := s.openStat(id)
	defer s.closeStat(id)
	if f := tick(s, clk, e, 0); f.Completed != 6<<20 || f.Source.State != "ok" {
		t.Fatalf("%+v", f)
	}
	src.set(statusSource(http.StatusNotFound))
	tick(s, clk, e, confirmEvery)
	if f := tick(s, clk, e, time.Second); f.Source.State != classGone || f.Completed != 0 || f.Total != 6<<20 {
		t.Fatalf("%+v, want gone and 0 in cache", f)
	}
}

// No slot of the pod or the site: the check waits, the state stays.
func TestStatsCheckNoSlot(t *testing.T) {
	quietLog(t)
	s, _, id, src := seedOne(t, fill(1000))
	s.src.slots = newSlots(1, 1)
	release, ok := s.src.slots.try(links.Site("files.example.org"))
	if !ok {
		t.Fatal("no slot")
	}
	clk := testClock(s)
	e := s.openStat(id)
	defer s.closeStat(id)
	tick(s, clk, e, 0)
	if f := tick(s, clk, e, time.Second); f.Source.State != "" || len(src.seen()) != 0 {
		t.Fatalf("%+v, %d requests: with no slot free nothing is asked and nothing known", f.Source, len(src.seen()))
	}
	release()
	tick(s, clk, e, time.Second)
	if f := tick(s, clk, e, time.Second); f.Source.State != "ok" {
		t.Fatalf("%+v after the slot came free", f.Source)
	}
}

// One check of an ID at a time on the pod: a source that has not answered
// gets no second one, from the next frame nor from the page opened again.
func TestStatsCheckInFlight(t *testing.T) {
	quietLog(t)
	s, _, id, src := seedSwap(t, fill(1000))
	held := make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	t.Cleanup(release) // before the source closes: it waits for its handlers
	src.set(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-held:
		case <-r.Context().Done():
		}
	}))
	clk := testClock(s)
	e := s.openStat(id)
	s.frameOf(e)
	clk.Add(int64(time.Second))
	s.frameOf(e) // the same page a second on
	s.closeStat(id)
	e = s.openStat(id) // the page closed and opened again
	defer s.closeStat(id)
	clk.Add(int64(time.Second))
	s.frameOf(e)
	release()
	s.checks.Wait()
	if n := len(src.ranges()); n != 1 {
		t.Fatalf("%d checks of a source that had not answered, want 1", n)
	}
}

// An ID the store refuses is never checked, though its descriptor is known.
func TestStatsNoCheckForStoreRefusal(t *testing.T) {
	quietLog(t)
	for _, err := range []error{status.Error(codes.NotFound, "no link"), status.Error(codes.PermissionDenied, "banned"),
		hostDenied("torrent-store"), status.Error(codes.Unavailable, "store down")} {
		s, _, id, src := seedOne(t, fill(1000))
		_, desc := mkMP4(t, fill(1000))
		var refused atomic.Bool
		s.lsm = newLinkStoreMap(50 * time.Millisecond)
		s.lsm.pull = func(context.Context, string) ([]byte, error) {
			if refused.Load() {
				return nil, err
			}
			return desc, nil
		}
		clk := testClock(s)
		e := s.openStat(id)
		tick(s, clk, e, 0) // the descriptor, and a check: nothing was known
		refused.Store(true)
		time.Sleep(80 * time.Millisecond) // the descriptor's TTL in lsm
		n := len(src.seen())
		tick(s, clk, e, confirmEvery+time.Second)
		s.closeStat(id)
		if got := len(src.seen()) - n; got != 0 {
			t.Errorf("%v: %d source requests for an ID the store refuses", err, got)
		}
	}
}
