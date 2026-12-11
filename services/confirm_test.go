package services

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/webtor-io/torrent-store/links"
)

// testClock makes s's clock one the test moves, starting at the real now.
func testClock(s *LinkSeeder) *atomic.Int64 {
	c := new(atomic.Int64)
	c.Store(time.Now().UnixNano())
	s.now = func() time.Time { return time.Unix(0, c.Load()) }
	return c
}

// swapSource is a source that answers through the handler set last and
// records the headers of each request.
type swapSource struct {
	mu   sync.Mutex
	h    http.Handler
	reqs []http.Header
}

func (s *swapSource) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.reqs = append(s.reqs, r.Header.Clone())
	h := s.h
	s.mu.Unlock()
	h.ServeHTTP(w, r)
}

func (s *swapSource) set(h http.Handler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.h = h
}

// ranges is the Range of each request so far.
func (s *swapSource) ranges() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for _, h := range s.reqs {
		out = append(out, h.Get("Range"))
	}
	return out
}

// seedSwap is seedOne over a swapSource that serves content first.
func seedSwap(t *testing.T, content []byte) (s *LinkSeeder, dataDir, id string, src *swapSource) {
	t.Helper()
	id, desc := mkMP4(t, content)
	src = &swapSource{h: &mediaSource{content: content}}
	s, dataDir, _ = newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, map[string][]byte{id: desc})
	return s, dataDir, id, src
}

// etagSource serves content under etag: If-Match of srcETag gets 412.
func etagSource(etag string, content []byte) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", etag)
		http.ServeContent(w, r, "", srcMTime, bytes.NewReader(content))
	})
}

// withCC is desc with the Cache-Control cc.
func withCC(t *testing.T, desc []byte, cc *links.CacheControl) []byte {
	t.Helper()
	d, err := links.Parse(desc)
	if err != nil {
		t.Fatal(err)
	}
	d.CC = cc
	if desc, err = links.Encode(d); err != nil {
		t.Fatal(err)
	}
	return desc
}

func TestRecheckWithinWindow(t *testing.T) {
	quietLog(t)
	data := fill(6 << 20)
	s, _, id, src := seedSwap(t, data)
	clk := testClock(s)
	readAll(t, s, id, data)
	n := len(src.ranges())
	clk.Add(int64(10 * time.Second))
	readAll(t, s, id, data) // chunk 0 in prime, chunk 1 further in the stream
	if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-0")); rec.Code != 206 {
		t.Fatalf("bytes=0-0: %d", rec.Code)
	}
	if seen := src.ranges()[n:]; len(seen) != 0 {
		t.Fatalf("the source was asked %q 10 s after it answered", seen)
	}
}

func TestRecheckGone(t *testing.T) {
	quietLog(t)
	data := fill(6 << 20)
	s, dataDir, id, src := seedSwap(t, data)
	clk := testClock(s)
	readAll(t, s, id, data)
	v := vk8(t, s, id)
	clk.Add(int64(61 * time.Second))
	src.set(statusSource(http.StatusNotFound))
	// The first viewer's check, then the next viewer's miss: no answer of
	// the source is remembered.
	for _, viewer := range []string{"first", "next"} {
		n := len(src.ranges())
		rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", ""))
		if rec.Code != 404 || rec.Header().Get("X-Link-Error") != "gone" {
			t.Fatalf("%s viewer: %d %q, want 404 gone", viewer, rec.Code, rec.Header().Get("X-Link-Error"))
		}
		if got := len(src.ranges()) - n; got != 1 {
			t.Fatalf("%s viewer: %d source requests, want 1", viewer, got)
		}
		for name := range chunkSizes(t, linkDir(t, dataDir, id)) {
			if strings.HasPrefix(name, v+".") {
				t.Fatalf("%s viewer: chunk %s left after gone", viewer, name)
			}
		}
	}
}

func TestRecheckRequest(t *testing.T) {
	quietLog(t)
	lm := srcMTime.Format(http.TimeFormat)
	for _, c := range []struct {
		name, etag, mtime string
		want              map[string]string
	}{
		{"etag", srcETag, "", map[string]string{"Range": "bytes=0-0", "If-Match": srcETag, "If-Unmodified-Since": ""}},
		{"no etag", "", lm, map[string]string{"Range": "bytes=0-0", "If-Match": "", "If-Unmodified-Since": lm}},
	} {
		t.Run(c.name, func(t *testing.T) {
			data := fill(1000)
			id, desc := mkLink(t, srcURL, "b.mp4", "video/mp4", data, c.etag, c.mtime)
			src := &rangeSource{etag: c.etag, mtime: srcMTime}
			s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, map[string][]byte{id: desc})
			clk := testClock(s)
			readAll(t, s, id, data)
			clk.Add(int64(61 * time.Second))
			// An exact range inside the chunk on disk: the check, then the disk.
			rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-0"))
			if rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), data[:1]) {
				t.Fatalf("%d, %d bytes", rec.Code, rec.Body.Len())
			}
			reqs := src.requests()
			if len(reqs) != 2 {
				t.Fatalf("%d source requests, want the chunk and the check", len(reqs))
			}
			for k, v := range c.want {
				if got := reqs[1].Get(k); got != v {
					t.Errorf("check %s %q, want %q", k, got, v)
				}
			}
		})
	}
}

func TestRecheckChanged(t *testing.T) {
	quietLog(t)
	data := fill(6 << 20)
	s, dataDir, id, src := seedSwap(t, data)
	clk := testClock(s)
	readAll(t, s, id, data)
	clk.Add(int64(61 * time.Second))
	src.set(etagSource(`"other"`, data))
	rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-"))
	if rec.Code != 404 || rec.Header().Get("X-Link-Error") != "changed" {
		t.Fatalf("%d %q, want 404 changed", rec.Code, rec.Header().Get("X-Link-Error"))
	}
	if got := chunkSizes(t, linkDir(t, dataDir, id)); len(got) != 0 {
		t.Fatalf("chunks %v left after changed", got)
	}
}

func TestRecheckTemporary(t *testing.T) {
	quietLog(t)
	data := fill(6 << 20)
	s, dataDir, id, src := seedSwap(t, data)
	clk := testClock(s)
	readAll(t, s, id, data)
	dir := linkDir(t, dataDir, id)
	before := chunkSizes(t, dir)
	clk.Add(int64(61 * time.Second))
	src.set(statusSource(http.StatusInternalServerError))
	rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-"))
	if rec.Code != 424 || rec.Header().Get("X-Link-Error") != "unreachable" {
		t.Fatalf("%d %q, want 424 unreachable", rec.Code, rec.Header().Get("X-Link-Error"))
	}
	if body := rec.Body.String(); body != http.StatusText(424)+"\n" {
		t.Fatalf("body of %d bytes, want no byte of the file", len(body))
	}
	if got := chunkSizes(t, dir); !maps.Equal(got, before) {
		t.Fatalf("chunks %v, want %v kept", got, before)
	}
	src.set(&mediaSource{content: data})
	n := len(src.ranges())
	rec = serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-"))
	if rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("source healthy again: %d, %d bytes", rec.Code, rec.Body.Len())
	}
	if seen := src.ranges()[n:]; !slices.Equal(seen, []string{"bytes=0-0"}) {
		t.Fatalf("source healthy again: asked %q, want the check alone", seen)
	}
}

func TestNoStore(t *testing.T) {
	quietLog(t)
	data := fill(1 << 20)
	withHeader := func(v string) http.Handler {
		full := &mediaSource{content: data}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", v)
			full.ServeHTTP(w, r)
		})
	}
	for _, c := range []struct {
		name  string
		cc    *links.CacheControl
		src   http.Handler
		files int
	}{
		{"cc.nostore", &links.CacheControl{NoStore: true}, &mediaSource{content: data}, 0},
		{"live no-store", nil, withHeader("public, max-age=60, No-Store"), 0},
		{"live private", nil, withHeader("private, max-age=600"), 0},
		{"live max-age", nil, withHeader("max-age=600"), 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			id, desc := mkMP4(t, data)
			if c.cc != nil {
				desc = withCC(t, desc, c.cc)
			}
			s, dataDir, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": c.src}, map[string][]byte{id: desc})
			readAll(t, s, id, data)
			if files := linkFiles(t, dataDir); len(files) != c.files {
				t.Fatalf("files %q, want %d", files, c.files)
			}
		})
	}
}

// The chunk's mtime is the real now; the test moves the seeder's clock.
func TestChunkAge(t *testing.T) {
	quietLog(t)
	data := fill(1 << 20)
	const chunk, check = "bytes=0-1048575", "bytes=0-0"
	for _, c := range []struct {
		name   string
		maxAge int64
		age    time.Duration
		want   []string // a hit asks the source first: its confirmation is as old
	}{
		{"25h", 0, 25 * time.Hour, []string{chunk}},
		{"23h", 0, 23 * time.Hour, []string{check}},
		{"max-age 600, 11m", 600, 11 * time.Minute, []string{chunk}},
		{"max-age 600, 9m", 600, 9 * time.Minute, []string{check}},
	} {
		t.Run(c.name, func(t *testing.T) {
			id, desc := mkMP4(t, data)
			if c.maxAge != 0 {
				desc = withCC(t, desc, &links.CacheControl{MaxAge: c.maxAge})
			}
			src := &mediaSource{content: data}
			s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, map[string][]byte{id: desc})
			clk := testClock(s)
			readAll(t, s, id, data)
			n := len(src.seen())
			clk.Add(int64(c.age))
			readAll(t, s, id, data)
			if seen := src.seen()[n:]; !slices.Equal(seen, c.want) {
				t.Fatalf("source saw %q, want %q", seen, c.want)
			}
		})
	}
}

func TestEdgesSwapped(t *testing.T) {
	quietLog(t)
	a := fill(6 << 20)
	b := bytes.Clone(a)
	for i := len(b) - links.Edge; i < len(b); i++ {
		b[i] ^= 0xff
	}
	id, desc := mkMP4(t, a)
	src := &mediaSource{content: b} // same size, same ETag
	s, dataDir, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, map[string][]byte{id: desc})
	rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", ""))
	if rec.Code != 404 || rec.Header().Get("X-Link-Error") != "changed" {
		t.Fatalf("%d %q, want 404 changed", rec.Code, rec.Header().Get("X-Link-Error"))
	}
	if seen := slices.Sorted(slices.Values(src.seen())); !slices.Equal(seen, []string{"bytes=0-4194303", "bytes=6225920-6291455"}) {
		t.Fatalf("source saw %q, want chunk 0 and the tail", seen)
	}
	if files := linkFiles(t, dataDir); len(files) != 0 {
		t.Fatalf("files %q", files)
	}
}

// The tail is in chunk 0: no request of its own, and it is checked.
func TestSmallFileFP(t *testing.T) {
	quietLog(t)
	data := fill(100 << 10)
	swapped := bytes.Clone(data)
	swapped[len(swapped)-1] ^= 0xff
	for _, c := range []struct {
		name  string
		serve []byte
		code  int
		class string
	}{
		{"same", data, 206, ""},
		{"tail swapped", swapped, 404, "changed"},
	} {
		t.Run(c.name, func(t *testing.T) {
			id, desc := mkMP4(t, data)
			src := &mediaSource{content: c.serve}
			s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, map[string][]byte{id: desc})
			rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-"))
			if rec.Code != c.code || rec.Header().Get("X-Link-Error") != c.class {
				t.Fatalf("%d %q, want %d %q", rec.Code, rec.Header().Get("X-Link-Error"), c.code, c.class)
			}
			if c.code == 206 && !bytes.Equal(rec.Body.Bytes(), data) {
				t.Fatalf("%d bytes, want the content", rec.Body.Len())
			}
			if seen := src.seen(); !slices.Equal(seen, []string{"bytes=0-102399"}) {
				t.Fatalf("source saw %q, want chunk 0 alone", seen)
			}
		})
	}
}

// The source drops chunk 0 before fp's head is in: no byte of it goes out
// unchecked.
func TestCutBeforeFP(t *testing.T) {
	quietLog(t)
	data := fill(6 << 20)
	id, desc := mkMP4(t, data)
	full := &mediaSource{content: data}
	src := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "bytes=0-4194303" {
			full.ServeHTTP(w, r)
			return
		}
		w.Header().Set("ETag", srcETag)
		w.Header().Set("Content-Range", "bytes 0-4194303/6291456")
		w.Header().Set("Content-Length", "4194304")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(data[:1000])
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	})
	s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, map[string][]byte{id: desc})
	rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-"))
	if rec.Code != 424 || rec.Header().Get("X-Link-Error") != "unreachable" {
		t.Fatalf("%d %q, want 424 unreachable", rec.Code, rec.Header().Get("X-Link-Error"))
	}
	if body := rec.Body.String(); body != http.StatusText(424)+"\n" {
		t.Fatalf("body of %d bytes, want no byte of the file", len(body))
	}
}

// A "no" of the source on a miss drops the ID's chunks as a check's does:
// chunk 1 left the disk, and its download, or an exact read in it, gets 412.
func TestRefusalDropsChunks(t *testing.T) {
	quietLog(t)
	data := fill(6 << 20)
	for _, rng := range []string{"bytes=4194304-", "bytes=4194304-4194304"} {
		t.Run(rng, func(t *testing.T) {
			s, dataDir, id, src := seedSwap(t, data)
			readAll(t, s, id, data)
			dir := linkDir(t, dataDir, id)
			if err := os.Remove(filepath.Join(dir, "link", vk8(t, s, id)+".1")); err != nil {
				t.Fatal(err)
			}
			src.set(etagSource(`"other"`, data))
			rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", rng))
			if rec.Code != 404 || rec.Header().Get("X-Link-Error") != "changed" {
				t.Fatalf("%d %q, want 404 changed", rec.Code, rec.Header().Get("X-Link-Error"))
			}
			if got := chunkSizes(t, dir); len(got) != 0 {
				t.Fatalf("chunks %v left after changed", got)
			}
		})
	}
}

// S2: a read that starts past chunk 0 has the version's edges checked before
// any chunk of it goes out, once per version on the pod: head and tail,
// 64 KiB each, then the chunk. A later chunk of the same version costs no
// check.
func TestSeekFirstChecksEdges(t *testing.T) {
	quietLog(t)
	data := fill(12 << 20)
	s, _, id, src := seedOne(t, data)
	for _, rng := range []string{"bytes=4194304-5242879", "bytes=8388608-9437183"} {
		rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", rng))
		if rec.Code != 206 || rec.Body.Len() != 1<<20 {
			t.Fatalf("%s: %d %q, %d bytes", rng, rec.Code, rec.Header().Get("X-Link-Error"), rec.Body.Len())
		}
	}
	want := []string{"bytes=0-65535", "bytes=12517376-12582911", "bytes=4194304-8388607", "bytes=8388608-12582911"}
	if seen := src.seen(); !slices.Equal(seen, want) {
		t.Fatalf("source saw %q, want %q", seen, want)
	}
}

// S2: chunk 0's download checks fp already: a read past it after that costs
// no check of its own.
func TestChunkZeroMatchesFP(t *testing.T) {
	quietLog(t)
	data := fill(12 << 20)
	s, _, id, src := seedOne(t, data)
	for _, rng := range []string{"bytes=0-1048575", "bytes=4194304-5242879"} {
		if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", rng)); rec.Code != 206 || rec.Body.Len() != 1<<20 {
			t.Fatalf("%s: %d %q, %d bytes", rng, rec.Code, rec.Header().Get("X-Link-Error"), rec.Body.Len())
		}
	}
	want := []string{"bytes=0-4194303", "bytes=12517376-12582911", "bytes=4194304-8388607"}
	if seen := slices.Sorted(slices.Values(src.seen())); !slices.Equal(seen, want) {
		t.Fatalf("source saw %q, want %q", seen, want)
	}
}

// S2: a source that swapped the content under the same validator is caught
// by the edges before a chunk past 0 is fetched or kept: changed, the
// version's chunks dropped.
func TestSeekFirstEdgesSwapped(t *testing.T) {
	quietLog(t)
	a := fill(12 << 20)
	b := bytes.Clone(a)
	for i := range links.Edge {
		b[i] ^= 0xff
	}
	id, desc := mkMP4(t, a)
	src := &mediaSource{content: b} // same size, same ETag
	s, dataDir, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, map[string][]byte{id: desc})
	before := testutil.ToFloat64(mt.fpMismatch.WithLabelValues("id"))
	for _, rng := range []string{"bytes=4194304-", "bytes=4194304-5242879"} {
		rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", rng))
		if rec.Code != 404 || rec.Header().Get("X-Link-Error") != "changed" {
			t.Fatalf("%s: %d %q, want 404 changed", rng, rec.Code, rec.Header().Get("X-Link-Error"))
		}
	}
	waitFetches(t, s)
	if files := linkFiles(t, dataDir); len(files) != 0 {
		t.Fatalf("files %q", files)
	}
	for _, r := range src.seen() {
		if r != "bytes=0-65535" && r != "bytes=12517376-12582911" {
			t.Fatalf("source saw %q: a chunk asked before the edges matched", src.seen())
		}
	}
	if got := testutil.ToFloat64(mt.fpMismatch.WithLabelValues("id")) - before; got != 2 {
		t.Fatalf("fp mismatches %v, want 2: a failed check is not kept", got)
	}
}

// S2: an exact read answers for the source's liveness, not for the
// content: a read past chunk 0 after it still checks the edges.
func TestExactLeavesEdgesUnchecked(t *testing.T) {
	quietLog(t)
	data := fill(12 << 20)
	s, _, id, src := seedOne(t, data)
	if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-9")); rec.Code != 206 || rec.Body.Len() != 10 {
		t.Fatalf("exact: %d, %d bytes", rec.Code, rec.Body.Len())
	}
	if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=4194304-5242879")); rec.Code != 206 || rec.Body.Len() != 1<<20 {
		t.Fatalf("chunk 1: %d, %d bytes", rec.Code, rec.Body.Len())
	}
	want := []string{"bytes=0-9", "bytes=0-65535", "bytes=12517376-12582911", "bytes=4194304-8388607"}
	if seen := src.seen(); !slices.Equal(seen, want) {
		t.Fatalf("source saw %q, want %q", seen, want)
	}
}

// Readers of several chunks of an unchecked version share one check.
func TestEdgesCheckedOnce(t *testing.T) {
	quietLog(t)
	data := fill(16 << 20)
	s, _, id, src := seedOne(t, data)
	var wg sync.WaitGroup
	for k := 1; k <= 3; k++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := fmt.Sprintf("bytes=%d-%d", k*chunkSize, k*chunkSize+(1<<20)-1)
			if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", rng)); rec.Code != 206 {
				t.Errorf("%s: %d %q", rng, rec.Code, rec.Header().Get("X-Link-Error"))
			}
		}()
	}
	wg.Wait()
	heads := 0
	for _, r := range src.seen() {
		if r == "bytes=0-65535" {
			heads++
		}
	}
	if heads != 1 {
		t.Fatalf("source saw %q: %d edge checks, want 1", src.seen(), heads)
	}
}

func TestAnsweredKeepsRefusal(t *testing.T) {
	quietLog(t)
	s, _, _ := newTestSeeder(t, nil, nil)
	clk := testClock(s)
	ctx := context.Background()
	want := func(state string, at time.Time) {
		t.Helper()
		if st, a := s.lastAnswer(lsID); st != state || !a.Equal(at) {
			t.Fatalf("lastAnswer %q %v, want %q %v", st, a, state, at)
		}
	}
	want("", time.Time{})
	t0 := s.now()
	s.answered(ctx, lsID, "", "")
	want("ok", t0)
	clk.Add(int64(time.Second))
	s.answered(ctx, lsID, "", classUnreachable)
	want(classUnreachable, t0.Add(time.Second))
	if !s.confirmed[lsID].Equal(t0) {
		t.Fatal("a passing refusal undid the confirmation: reads from disk would stop")
	}
	clk.Add(int64(time.Second))
	s.answered(ctx, lsID, "", "")
	s.answered(ctx, lsID, "", classLocal) // this pod's disk, not the source
	left, cancel := context.WithCancel(ctx)
	cancel()
	s.answered(left, lsID, "", classUnreachable) // the reader left before the source answered
	want("ok", t0.Add(2*time.Second))
	late, cancel2 := context.WithDeadline(ctx, time.Now())
	defer cancel2()
	<-late.Done()
	s.answered(late, lsID, "", classUnreachable) // chunkTimeout ran out: the source is slow
	want(classUnreachable, t0.Add(2*time.Second))
	s.answered(ctx, lsID, "", classGone)
	want(classGone, t0.Add(2*time.Second))
	if _, ok := s.confirmed[lsID]; ok {
		t.Fatal("gone kept the confirmation")
	}
}

// A refusal a read meets is remembered, by the exact read (whose own ctx
// is cancelled before it answers) and by a chunk download.
func TestReadRefusalRemembered(t *testing.T) {
	quietLog(t)
	id, desc := mkMP4(t, fill(1000))
	for _, c := range []struct {
		name, rng string
		code      int
		class     string
	}{
		{"exact read", "bytes=0-0", http.StatusServiceUnavailable, classUnreachable},
		{"chunk read", "", http.StatusNotFound, classGone},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": statusSource(c.code)}, map[string][]byte{id: desc})
			serve(s, linkReq(http.MethodGet, id, "b.mp4", c.rng))
			if st, _ := s.lastAnswer(id); st != c.class {
				t.Fatalf("lastAnswer %q, want %q", st, c.class)
			}
		})
	}
}

// Review Focus #1 at both callers of answered: a viewer who leaves before
// the source answers leaves no refusal, neither by an exact read nor by a
// chunk download its leaving cancels (mid-stream: a reader in prime waits
// for the answer). The source answers neither until the request is gone.
func TestLeftReadKeepsNoRefusal(t *testing.T) {
	quietLog(t)
	data := fill(chunkSize + 1000)
	for _, c := range []struct {
		name, rng, held, want string
	}{
		{"exact read", "bytes=0-0", "bytes=0-0", ""},
		// Chunk 0 confirms the source; the viewer leaves while chunk 1 is asked.
		{"chunk read", "", fmt.Sprintf("bytes=%d-%d", chunkSize, len(data)-1), "ok"},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, _, id, src := seedSwap(t, data)
			asked := make(chan struct{})
			var once sync.Once
			src.set(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Range") != c.held {
					(&mediaSource{content: data}).ServeHTTP(w, r)
					return
				}
				once.Do(func() { close(asked) })
				<-r.Context().Done()
			}))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				serve(s, linkReq(http.MethodGet, id, "b.mp4", c.rng).WithContext(ctx))
			}()
			select {
			case <-asked:
			case <-time.After(5 * time.Second):
				t.Fatal("the source was not asked")
			}
			cancel()
			<-done
			waitFetches(t, s)
			if st, _ := s.lastAnswer(id); st != c.want {
				t.Fatalf("lastAnswer %q, want %q: a viewer who left was kept as the source's refusal", st, c.want)
			}
		})
	}
}

func TestSweepConfirmations(t *testing.T) {
	s, _, _ := newTestSeeder(t, nil, nil)
	now := time.Now()
	s.confirmed["old"] = now.Add(-confirmEvery - time.Second)
	s.confirmed["young"] = now.Add(-10 * time.Second)
	s.fpOK["old"], s.fpOK["young"] = nil, nil
	s.refused["old"] = refusal{classBusy, now.Add(-confirmEvery - time.Second)}
	s.refused["young"] = refusal{classBusy, now.Add(-10 * time.Second)}
	s.sweep(now)
	if _, ok := s.confirmed["old"]; ok {
		t.Error("a confirmation older than confirmEvery was kept")
	}
	if _, ok := s.confirmed["young"]; !ok {
		t.Error("a confirmation of 10 s was swept")
	}
	if _, ok := s.refused["old"]; ok {
		t.Error("a refusal older than confirmEvery was kept")
	}
	if _, ok := s.refused["young"]; !ok {
		t.Error("a refusal of 10 s was swept")
	}
	if !maps.Equal(s.fpOK, map[string]*locator{"young": nil}) {
		t.Errorf("matched fps %v, want young's alone", s.fpOK)
	}
}

// S2: a "changed" forgets the matched fp: once chunk 0, fetched again, finds
// the content swapped under the same validator, a read past chunk 0 has the
// edges checked again and is refused.
func TestChangedForgetsFP(t *testing.T) {
	quietLog(t)
	a := fill(12 << 20)
	b := bytes.Clone(a)
	for i := range links.Edge {
		b[i] ^= 0xff
	}
	s, dataDir, id, src := seedSwap(t, a)
	if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-1048575")); rec.Code != 206 {
		t.Fatalf("chunk 0: %d %q", rec.Code, rec.Header().Get("X-Link-Error"))
	}
	waitFetches(t, s)
	src.set(&mediaSource{content: b}) // same size, same ETag
	if err := os.Remove(filepath.Join(linkDir(t, dataDir, id), "link", vk8(t, s, id)+".0")); err != nil {
		t.Fatal(err)
	}
	for _, rng := range []string{"bytes=0-1048575", "bytes=4194304-5242879"} {
		if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", rng)); rec.Code != 404 || rec.Header().Get("X-Link-Error") != "changed" {
			t.Fatalf("%s: %d %q, want 404 changed", rng, rec.Code, rec.Header().Get("X-Link-Error"))
		}
	}
}

// Twin of torrent-store links' TestKeysVector and m2t's (W2-11):
// the same three vectors through this repo's own edge layout, or every first
// read of a link inserted through m2t is 404 changed.
func TestKeysVector(t *testing.T) {
	p := make([]byte, 200000)
	for i := range p {
		p[i] = byte(i % 251)
	}
	for _, c := range []struct {
		size, tailFrom int64
		want           string
	}{
		{10, 10, "b916db2b9de78bb96909fde0924f935dbdb23522287e773856fb6f7397bd1514"},
		{100000, 65536, "40f4ef14b0a95f8a6d4d5ba6669f05d191a7b5425f50dc12ff4751f61327f88c"},
		{200000, 200000 - 65536, "ac8f496d20e77406f96afb3a55d6e3905b5fbde0dc6b5e86ee887407d42ac579"},
	} {
		h, tf := fpEdges(c.size)
		d := p[:c.size]
		got, err := links.ContentFP(c.size, d[:h], d[tf:])
		if tf != c.tailFrom || err != nil || got != c.want {
			t.Errorf("size %d: tailFrom %d, fp %s, %v; want %d, %s", c.size, tf, got, err, c.tailFrom, c.want)
		}
	}
}
