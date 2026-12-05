package services

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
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
