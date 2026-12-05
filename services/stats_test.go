package services

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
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

func TestCachedChunks(t *testing.T) {
	quietLog(t)
	data := fill(6 << 20) // chunk 0 of 4 MiB, chunk 1 of 2 MiB
	s, dataDir, id, _ := seedOne(t, data)
	l, err := s.lsm.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	dir := linkDir(t, dataDir, id)
	if n, got := s.cached(l); n != 0 || got != "00" {
		t.Fatalf("no dir: %d %q", n, got)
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
	if n, got := s.cached(l); n != 4<<20 || got != "10" {
		t.Fatalf("chunk 0: %d %q", n, got)
	}
	readAll(t, s, id, data)
	waitFetches(t, s) // a reader may finish before its chunk is renamed in
	if n, got := s.cached(l); n != 6<<20 || got != "11" {
		t.Fatalf("both chunks: %d %q", n, got)
	}
	ld := filepath.Join(dir, "link")
	for _, name := range []string{"0badc0de.0", ".tmp-" + l.VK8 + ".1-x", l.VK8 + ".2", l.VK8 + ".-1", l.VK8 + ".18446744073709551615"} {
		if err := os.WriteFile(filepath.Join(ld, name), make([]byte, 4<<20), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if n, got := s.cached(l); n != 6<<20 || got != "11" {
		t.Fatalf("another version, a temp file or no chunk of the file counted: %d %q", n, got)
	}
	old := time.Now().Add(-25 * time.Hour)
	if err := os.Chtimes(filepath.Join(ld, l.VK8+".1"), old, old); err != nil {
		t.Fatal(err)
	}
	if n, got := s.cached(l); n != 4<<20 || got != "10" {
		t.Fatalf("a chunk of 25 h counted: %d %q", n, got)
	}
	if err := os.Truncate(filepath.Join(ld, l.VK8+".0"), 100); err != nil {
		t.Fatal(err)
	}
	if n, got := s.cached(l); n != 0 || got != "00" {
		t.Fatalf("a short chunk counted: %d %q", n, got)
	}
}

// A chunk past the end is not the file's, though its length is: an empty one
// after a file of whole chunks.
func TestCachedPastTheEnd(t *testing.T) {
	quietLog(t)
	data := fill(chunkSize)
	s, dataDir, id, _ := seedOne(t, data)
	readAll(t, s, id, data)
	waitFetches(t, s)
	l, _ := s.lsm.Get(id)
	if err := os.WriteFile(filepath.Join(linkDir(t, dataDir, id), "link", chunkName(l.VK8, 1)), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if n, got := s.cached(l); n != chunkSize || got != "1" {
		t.Fatalf("%d %q", n, got)
	}
}

// The source names the size: past maxPieces chunks there are none to send,
// though completed counts them, and no size makes a bitmap of its own length.
func TestCachedChunksCap(t *testing.T) {
	quietLog(t)
	data := fill(1000)
	s, dataDir, id, _ := seedOne(t, data)
	readAll(t, s, id, data)
	waitFetches(t, s)
	l, _ := s.lsm.Get(id)
	// Chunk 0 as a file of 4 MiB or more has it.
	if err := os.WriteFile(filepath.Join(linkDir(t, dataDir, id), "link", chunkName(l.VK8, 0)), make([]byte, chunkSize), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		size int64
		n    int
	}{{maxPieces * chunkSize, maxPieces}, {maxPieces*chunkSize + 1, 0}, {math.MaxInt64, 0}} {
		big := *l
		big.Src.Size = c.size
		sum, got := s.cached(&big)
		if len(got) != c.n || strings.Count(got, "1") != min(c.n, 1) || sum != chunkSize {
			t.Fatalf("size %d: %d bytes, %d chunks, %d complete; want 4 MiB, %d, %d", c.size, sum, len(got), strings.Count(got, "1"), c.n, min(c.n, 1))
		}
		if got := noChunks(c.size); len(got) != c.n {
			t.Fatalf("size %d, the store refusing: %d chunks, want %d", c.size, len(got), c.n)
		}
	}
}

func TestCachedOff(t *testing.T) {
	quietLog(t)
	data := fill(1000)
	s, _, id, _ := seedOne(t, data)
	readAll(t, s, id, data)
	waitFetches(t, s)
	l, _ := s.lsm.Get(id)
	if n, got := s.cached(l); n != 1000 || got != "1" {
		t.Fatalf("%d %q", n, got)
	}
	s.cache = cacheOff(t)
	if n, got := s.cached(l); n != 0 || got != "0" {
		t.Fatalf("the cache is off, nothing is read from disk: %d %q", n, got)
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
	if want := (statFrame{Total: 6 << 20, Status: 1, Source: sourceStat{Host: "files.example.org"}, chunks: "00"}); first != want {
		t.Fatalf("first frame %+v, want %+v", first, want)
	}
	readAll(t, s, id, data)
	waitFetches(t, s) // a reader may finish before its chunk is renamed in
	if f := s.frameOf(e); f != first {
		t.Fatalf("recomputed within the second: %+v", f)
	}
	clk.Add(int64(time.Second))
	want := statFrame{Total: 6 << 20, Completed: 6 << 20, Status: 1, Source: sourceStat{
		Host: "files.example.org", State: "ok", Rate: 6 << 20 / 5, CheckedAt: t0.Unix()}, chunks: "11"}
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
	s, data := noStoreSeeder(t)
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
	s.lsm = newLinkStoreMap(linkStoreTTL)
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
	s.lsm.Drop(id) // the descriptor's TTL in lsm runs out
	clk.Add(int64(time.Second))
	f := s.frameOf(e)
	if f.Source.State != classBlocked || f.Source.Host != "files.example.org" || f.Total != 6<<20 || f.Completed != 0 || f.chunks != "00" {
		t.Fatalf("after the ban %+v, want blocked, host and size kept, 0 in cache, no chunk", f)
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
		s.lsm = newLinkStoreMap(linkStoreTTL)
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
		s.lsm.Drop(id) // the descriptor's TTL in lsm runs out
		n := len(src.seen())
		tick(s, clk, e, confirmEvery+time.Second)
		s.closeStat(id)
		if got := len(src.seen()) - n; got != 0 {
			t.Errorf("%v: %d source requests for an ID the store refuses", err, got)
		}
	}
}

type event struct{ name, data string }

// openStats opens a ?stats stream of id on s through the server's own stack
// (access log, recover: the writer a pod's handler gets); its events come on
// the channel, closed when the stream ends.
func openStats(t *testing.T, s *LinkSeeder, id string) (*http.Response, <-chan event) {
	t.Helper()
	srv := httptest.NewServer(newServer(s).Handler)
	t.Cleanup(srv.Close)
	req, err := http.NewRequest(http.MethodGet, srv.URL+"/?stats=true", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Info-Hash", id)
	c := &http.Client{Transport: &http.Transport{ResponseHeaderTimeout: 2 * time.Second}} // unflushed: a failure, not a hang
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() }) // runs before srv.Close
	ch := make(chan event, 100)
	go func() {
		defer close(ch)
		sc, name := bufio.NewScanner(resp.Body), ""
		for sc.Scan() {
			if v, ok := strings.CutPrefix(sc.Text(), "event: "); ok {
				name = v
			} else if v, ok := strings.CutPrefix(sc.Text(), "data: "); ok {
				ch <- event{name, v}
			}
		}
	}()
	return resp, ch
}

// nextEvent is the next event within d; false: none came, or the stream ended.
func nextEvent(ch <-chan event, d time.Duration) (event, bool) {
	select {
	case ev, ok := <-ch:
		return ev, ok
	case <-time.After(d):
		return event{}, false
	}
}

// nextNamed is the next event called name, each event within 2 s, the
// others skipped.
func nextNamed(t *testing.T, ch <-chan event, name string) event {
	t.Helper()
	for {
		ev, ok := nextEvent(ch, 2*time.Second)
		if !ok {
			t.Fatalf("no %s within 2 s", name)
		}
		if ev.name == name {
			return ev
		}
	}
}

// nextFrame is the next statupdate's frame.
func nextFrame(t *testing.T, ch <-chan event) statFrame {
	t.Helper()
	f, _ := nextPieces(t, ch)
	return f
}

// nextPieces is the next statupdate's frame and its pieces.
func nextPieces(t *testing.T, ch <-chan event) (statFrame, []piece) {
	t.Helper()
	var m statMsg
	if err := json.Unmarshal([]byte(nextNamed(t, ch, "statupdate").data), &m); err != nil {
		t.Fatal(err)
	}
	return m.statFrame, m.Pieces
}

func TestStatsStream(t *testing.T) {
	quietLog(t)
	if statsPing != 10*time.Second || statsMax != 30*time.Minute || rateWindow != 5 {
		t.Fatal("a cadence of the spec moved")
	}
	s, _, id, _ := seedOne(t, fill(1000))
	s.statsTick = time.Hour // the first frame does not wait for a tick
	resp, ch := openStats(t, s, id)
	h := resp.Header
	if resp.StatusCode != 200 || h.Get("Content-Type") != "text/event-stream" ||
		h.Get("Cache-Control") != "no-cache, no-store, no-transform" || h.Get("X-Accel-Buffering") != "no" {
		t.Fatalf("%d %v", resp.StatusCode, h)
	}
	ev, ok := nextEvent(ch, 2*time.Second)
	if !ok || ev.name != "statupdate" {
		t.Fatalf("first event %+v %v", ev, ok)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(ev.data), &m); err != nil {
		t.Fatal(err)
	}
	src, _ := m["source"].(map[string]any)
	if k := slices.Sorted(maps.Keys(m)); !slices.Equal(k, []string{"completed", "leechers", "live", "peers", "pieces", "seeders", "source", "status", "total"}) {
		t.Errorf("keys %v", k)
	}
	if k := slices.Sorted(maps.Keys(src)); !slices.Equal(k, []string{"checked_at", "host", "rate", "state"}) {
		t.Errorf("source keys %v", k)
	}
	if m["live"] != false || m["status"] != 1.0 || m["total"] != 1000.0 || m["peers"] != 0.0 || src["host"] != "files.example.org" {
		t.Errorf("frame %s", ev.data)
	}
	if !strings.Contains(ev.data, `"pieces":[{"position":0,"complete":false,"priority":0}]`) {
		t.Errorf("pieces not in the seeder's form: %s", ev.data)
	}
}

// A refusal travels inside a 200 stream, never as a 404.
func TestStatsRefusalIs200(t *testing.T) {
	quietLog(t)
	s, _ := noStoreSeeder(t)
	resp, ch := openStats(t, s, lsID)
	if f := nextFrame(t, ch); resp.StatusCode != 200 || f.Source.State != classOff {
		t.Fatalf("%d %+v", resp.StatusCode, f)
	}
}

func TestStatsFramesOnChange(t *testing.T) {
	quietLog(t)
	s, _, id, _ := seedOne(t, fill(1000))
	s.statsTick = 10 * time.Millisecond
	clk := testClock(s)
	_, ch := openStats(t, s, id)
	first := nextFrame(t, ch)
	s.checks.Wait()
	if ev, ok := nextEvent(ch, 200*time.Millisecond); ok {
		t.Fatalf("%s with the clock still: nothing drawn changed", ev.name)
	}
	clk.Add(int64(time.Second))
	if f := nextFrame(t, ch); f == first || f.Source.State != "ok" {
		t.Fatalf("a second on: %+v", f)
	}
}

func TestStatsPingAndCap(t *testing.T) {
	quietLog(t)
	s, _, id, _ := seedOne(t, fill(1000))
	s.statsTick = 10 * time.Millisecond
	clk := testClock(s)
	_, ch := openStats(t, s, id)
	nextFrame(t, ch)
	clk.Add(int64(statsPing))
	nextNamed(t, ch, "ping")
	clk.Add(int64(statsMax))
	for deadline := time.After(2 * time.Second); ; {
		select {
		case ev, open := <-ch:
			if !open {
				return
			}
			if strings.Contains(ev.data, `"status":3`) {
				t.Fatal("status 3 at the cap: that frame is the pod's shutdown")
			}
		case <-deadline:
			t.Fatal("the stream outlived 30 minutes")
		}
	}
}

func TestStatsCloseStats(t *testing.T) {
	quietLog(t)
	s, _, id, _ := seedOne(t, fill(1000))
	s.statsTick = time.Hour // the end does not wait for a tick
	_, ch := openStats(t, s, id)
	nextFrame(t, ch)
	s.CloseStats()
	if f := nextFrame(t, ch); f != (statFrame{Status: 3}) {
		t.Fatalf("%+v, want status 3 alone", f)
	}
	select {
	case ev, open := <-ch:
		if open {
			t.Fatalf("%+v after status 3", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the stream did not end after status 3")
	}
	s.CloseStats()
}

// Review Focus 4.
func TestStatsLeavesReadsAlone(t *testing.T) {
	quietLog(t)
	data := fill(6 << 20)
	s, dataDir, id, _ := seedOne(t, data)
	readAll(t, s, id, data)
	waitFetches(t, s)
	dir := linkDir(t, dataDir, id)
	past := ageTouch(t, dir)
	s.busyPerID, s.statsTick = 1, 10*time.Millisecond
	clk := testClock(s)
	_, ch := openStats(t, s, id)
	if f := nextFrame(t, ch); f.Completed != 6<<20 {
		t.Fatalf("%+v", f)
	}
	clk.Add(int64(statsPing))
	nextNamed(t, ch, "ping") // frames were computed past the clock's move
	if fi, err := os.Stat(dir + ".touch"); err != nil || !fi.ModTime().Equal(past) {
		t.Fatalf(".touch %v: an open page would keep the cleaner off the dir", err)
	}
	if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-9")); rec.Code != 206 {
		t.Fatalf("a read beside a stats stream: %d, want 206 (the stream took one of busyPerID)", rec.Code)
	}
}

// Review Focus 5.
func TestStatsReleasesEntry(t *testing.T) {
	quietLog(t)
	s, _, id, _ := seedOne(t, fill(1000))
	r1, ch1 := openStats(t, s, id)
	r2, ch2 := openStats(t, s, id)
	nextFrame(t, ch1)
	nextFrame(t, ch2)
	s.statsMu.Lock()
	n, refs := len(s.stats), s.stats[id].refs
	s.statsMu.Unlock()
	if n != 1 || refs != 2 {
		t.Fatalf("%d entries, %d refs; want 1, 2", n, refs)
	}
	_ = r1.Body.Close()
	_ = r2.Body.Close()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		s.statsMu.Lock()
		n = len(s.stats)
		s.statsMu.Unlock()
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d entries 5 s after the streams closed: their checks would go on", n)
		}
	}
}

// piecesSize is a file of three chunks: 0 and 1 of 4 MiB, 2 of 1 MiB.
const piecesSize = 9 << 20

// readChunk reads the first MiB of chunk n of link id, over exactMax: the
// chunk is fetched; and waits for it to be renamed in.
func readChunk(t *testing.T, s *LinkSeeder, id string, n int64) {
	t.Helper()
	rng := fmt.Sprintf("bytes=%d-%d", n*chunkSize, n*chunkSize+1<<20-1)
	if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", rng)); rec.Code != 206 {
		t.Fatalf("%s: %d", rng, rec.Code)
	}
	waitFetches(t, s)
}

// The first frame of a stream lists every chunk of the file, cached or not.
func TestStatsPiecesFirstFrame(t *testing.T) {
	quietLog(t)
	s, _, id, _ := seedOne(t, fill(piecesSize))
	readChunk(t, s, id, 0)
	readChunk(t, s, id, 2)
	s.statsTick = time.Hour // the first frame does not wait for a tick
	_, ch := openStats(t, s, id)
	f, ps := nextPieces(t, ch)
	if want := []piece{{0, true, 0}, {1, false, 0}, {2, true, 0}}; !slices.Equal(ps, want) {
		t.Fatalf("pieces %v, want %v", ps, want)
	}
	if f.Completed != 5<<20 {
		t.Fatalf("completed %d, want the bytes of chunks 0 and 2", f.Completed)
	}
}

// After the first frame: only the chunks that changed, an evicted one as
// complete:false.
func TestStatsPiecesDiff(t *testing.T) {
	quietLog(t)
	s, dataDir, id, _ := seedOne(t, fill(piecesSize))
	s.statsTick = 10 * time.Millisecond
	clk := testClock(s)
	_, ch := openStats(t, s, id)
	if _, ps := nextPieces(t, ch); len(ps) != 3 {
		t.Fatalf("first frame %v, want 3 pieces", ps)
	}
	s.checks.Wait()
	readChunk(t, s, id, 1)
	clk.Add(int64(time.Second))
	f, ps := nextPieces(t, ch)
	if want := []piece{{1, true, 0}}; !slices.Equal(ps, want) || f.Completed != 4<<20 {
		t.Fatalf("after chunk 1 landed %v, completed %d; want %v, 4 MiB", ps, f.Completed, want)
	}
	if err := os.Remove(filepath.Join(linkDir(t, dataDir, id), "link", chunkName(vk8(t, s, id), 1))); err != nil {
		t.Fatal(err)
	}
	clk.Add(int64(time.Second))
	f, ps = nextPieces(t, ch)
	if want := []piece{{1, false, 0}}; !slices.Equal(ps, want) || f.Completed != 0 {
		t.Fatalf("after chunk 1 went %v, completed %d; want %v, 0", ps, f.Completed, want)
	}
}

// A frame whose only change is the pieces goes out: chunk 0 gone and chunk 1
// of the same length come in one second, completed stays.
func TestStatsPiecesOnlyChange(t *testing.T) {
	quietLog(t)
	s, dataDir, id, _ := seedOne(t, fill(12<<20))
	readChunk(t, s, id, 0) // its answer is fresh: the stream checks nothing
	s.statsTick = 10 * time.Millisecond
	clk := testClock(s)
	_, ch := openStats(t, s, id)
	first, ps := nextPieces(t, ch)
	if want := []piece{{0, true, 0}, {1, false, 0}, {2, false, 0}}; !slices.Equal(ps, want) {
		t.Fatalf("first frame %v, want %v", ps, want)
	}
	ld, v := filepath.Join(linkDir(t, dataDir, id), "link"), vk8(t, s, id)
	if err := os.Rename(filepath.Join(ld, chunkName(v, 0)), filepath.Join(ld, chunkName(v, 1))); err != nil {
		t.Fatal(err)
	}
	clk.Add(int64(time.Second))
	f, ps := nextPieces(t, ch)
	if want := []piece{{0, false, 0}, {1, true, 0}}; !slices.Equal(ps, want) || f != first {
		t.Fatalf("%+v %v, want %+v and %v", f, ps, first, want)
	}
}

// Each stream of an ID gets its own first full list and its own diffs, though
// they share the ID's frame.
func TestStatsPiecesPerStream(t *testing.T) {
	quietLog(t)
	s, dataDir, id, _ := seedOne(t, fill(piecesSize))
	s.statsTick = 10 * time.Millisecond
	clk := testClock(s)
	_, a := openStats(t, s, id)
	if _, ps := nextPieces(t, a); len(ps) != 3 {
		t.Fatalf("a's first frame %v", ps)
	}
	s.checks.Wait()
	readChunk(t, s, id, 0)
	clk.Add(int64(time.Second))
	if _, ps := nextPieces(t, a); !slices.Equal(ps, []piece{{0, true, 0}}) {
		t.Fatalf("a after chunk 0 landed %v", ps)
	}
	_, b := openStats(t, s, id)
	if _, ps := nextPieces(t, b); !slices.Equal(ps, []piece{{0, true, 0}, {1, false, 0}, {2, false, 0}}) {
		t.Fatalf("b's first frame %v, want every chunk", ps)
	}
	if err := os.Remove(filepath.Join(linkDir(t, dataDir, id), "link", chunkName(vk8(t, s, id), 0))); err != nil {
		t.Fatal(err)
	}
	clk.Add(int64(time.Second))
	for name, ch := range map[string]<-chan event{"a": a, "b": b} {
		if _, ps := nextPieces(t, ch); !slices.Equal(ps, []piece{{0, false, 0}}) {
			t.Fatalf("%s after chunk 0 went %v", name, ps)
		}
	}
}

// A stream that misses a computation of the ID's frame (another stream's
// came twice between two of its own) still gets the chunks that changed since
// its own last frame, not since the frame before the last computation.
func TestStatsPiecesMissedComputation(t *testing.T) {
	quietLog(t)
	s, _, id, _ := seedOne(t, fill(piecesSize))
	// a's next tick comes after the test's two computations below, and 0.5 s
	// before nextPieces gives up on it.
	s.statsTick = 1500 * time.Millisecond
	clk := testClock(s)
	_, a := openStats(t, s, id)
	if _, ps := nextPieces(t, a); len(ps) != 3 {
		t.Fatalf("a's first frame %v", ps)
	}
	s.checks.Wait()
	e := s.openStat(id)
	defer s.closeStat(id)
	readChunk(t, s, id, 1)
	clk.Add(int64(time.Second))
	s.frameOf(e) // chunk 1 lands in the ID's frame
	clk.Add(int64(time.Second))
	s.frameOf(e) // nothing new in the chunks
	f, ps := nextPieces(t, a)
	if want := []piece{{1, true, 0}}; !slices.Equal(ps, want) {
		t.Fatalf("a after a missed computation %v (completed %d), want %v", ps, f.Completed, want)
	}
}
