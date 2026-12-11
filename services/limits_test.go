package services

import (
	"bytes"
	"crypto/sha1"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
)

// period is the content pattern i % 251 over a little more than 64 KiB.
var period = fill(251 * 256)

// genFile is a file of int64(g) bytes of i % 251 that is never in memory.
type genFile int64

func (g genFile) ReadAt(p []byte, off int64) (int, error) {
	if off >= int64(g) {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), int64(g)-off))
	for i := 0; i < n; {
		i += copy(p[i:n], period[(off+int64(i))%251:])
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// genSource is a source over genFile(size) under srcETag; sent counts the
// body bytes it wrote.
type genSource struct {
	size int64
	sent atomic.Int64
}

func (g *genSource) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("ETag", srcETag)
	http.ServeContent(countingWriter{w, &g.sent}, r, "", srcMTime, io.NewSectionReader(genFile(g.size), 0, g.size))
}

type countingWriter struct {
	http.ResponseWriter
	n *atomic.Int64
}

func (w countingWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.n.Add(int64(n))
	return n, err
}

// mkGen is the link of b.mp4 at src over genFile(size) under srcETag.
func mkGen(t *testing.T, src string, size int64) (string, []byte) {
	t.Helper()
	return mkLinkAt(t, src, "b.mp4", "video/mp4", genFile(size), size, srcETag, "")
}

// stallWriter is a client that takes limit bytes and stops reading: the
// next Write closes stalled and blocks until unblock, then fails.
type stallWriter struct {
	h       http.Header
	limit   int
	got     int
	code    int
	once    sync.Once
	stalled chan struct{}
	unblock chan struct{}
}

func newStallWriter(limit int) *stallWriter {
	return &stallWriter{h: http.Header{}, limit: limit, stalled: make(chan struct{}), unblock: make(chan struct{})}
}

func (w *stallWriter) Header() http.Header  { return w.h }
func (w *stallWriter) WriteHeader(code int) { w.code = code }
func (w *stallWriter) Write(p []byte) (int, error) {
	if w.got < w.limit {
		w.got += len(p)
		return len(p), nil
	}
	w.once.Do(func() { close(w.stalled) })
	<-w.unblock
	return 0, errors.New("client gone")
}

// waitStalled waits for w to stall.
func waitStalled(t *testing.T, w *stallWriter, d time.Duration) {
	t.Helper()
	select {
	case <-w.stalled:
	case <-time.After(d):
		t.Fatalf("the client did not get %d bytes in %v", w.limit, d)
	}
}

// leavingWriter is a client that takes left bytes and leaves: every write
// past them fails.
type leavingWriter struct {
	h         http.Header
	code      int
	got, left int
	first     func() // unless nil, run before the first write of a 206
}

func (w *leavingWriter) Header() http.Header  { return w.h }
func (w *leavingWriter) WriteHeader(code int) { w.code = code }
func (w *leavingWriter) Write(p []byte) (int, error) {
	if w.first != nil && w.code == http.StatusPartialContent {
		w.first()
		w.first = nil
	}
	n := min(len(p), w.left-w.got)
	w.got += n
	if n < len(p) {
		return n, errors.New("client gone")
	}
	return n, nil
}

// waitChunk waits until the download of key (ID.number) has all its bytes.
func waitChunk(t *testing.T, s *LinkSeeder, key string) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		s.mu.Lock()
		f := s.fetches[key]
		s.mu.Unlock()
		if f != nil {
			f.mu.Lock()
			in := f.written == f.size
			f.mu.Unlock()
			if in {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: the download is not in", key)
		}
	}
}

// isBusy fails t unless rec is 424 busy with Retry-After 30.
func isBusy(t *testing.T, what string, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec.Code != 424 || rec.Header().Get("X-Link-Error") != "busy" || rec.Header().Get("Retry-After") != "30" {
		t.Fatalf("%s: %d %q Retry-After %q, want 424 busy 30", what, rec.Code, rec.Header().Get("X-Link-Error"), rec.Header().Get("Retry-After"))
	}
}

func TestSixtyFourSlowSources(t *testing.T) {
	quietLog(t)
	const size = 1000 // one chunk: fp's tail is no request of its own, no second slot
	data := fill(size)
	release := make(chan struct{})
	var arrived atomic.Int64
	slow := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived.Add(1)
		w.Header().Set("ETag", srcETag)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", size-1, size))
		w.Header().Set("Content-Length", strconv.Itoa(size))
		w.WriteHeader(http.StatusPartialContent)
		w.(http.Flusher).Flush()
		select {
		case <-release:
			_, _ = w.Write(data)
		case <-r.Context().Done():
		}
	})
	sites := []string{"a.example.org", "b.example.net", "c.example.lan", "d.thp.test"}
	fast := &mediaSource{content: data}
	routes := map[string]http.Handler{"e.example.org.:80": slow, "192.0.2.10:80": fast}
	descs := map[string][]byte{}
	add := func(host, path string) string {
		id, desc := mkLink(t, "http://"+host+path, "b.mp4", "video/mp4", data, srcETag, "")
		descs[id] = desc
		return id
	}
	ids := map[string][]string{}
	for _, h := range sites {
		routes[h+":80"] = slow
		for i := range 16 {
			ids[h] = append(ids[h], add(h, fmt.Sprintf("/%d.mp4", i)))
		}
	}
	seventeenth := add("e.example.org.", "/16.mp4") // the site of a.example.org
	onDisk, fifth := add("192.0.2.10", "/disk.mp4"), add("192.0.2.10", "/65.mp4")
	s, _, _ := newTestSeeder(t, routes, descs)
	readAll(t, s, onDisk, data) // its chunk is on disk, the version confirmed
	n := len(fast.seen())

	var wg sync.WaitGroup
	free := sync.OnceFunc(func() { close(release) })
	t.Cleanup(func() { free(); wg.Wait() })
	results := make(chan *httptest.ResponseRecorder, 64)
	start := func(id string) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-"))
		}()
	}
	// answer is a read that has to be answered at once.
	answer := func(id string) *httptest.ResponseRecorder {
		t.Helper()
		res := make(chan *httptest.ResponseRecorder, 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			res <- serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-"))
		}()
		select {
		case rec := <-res:
			return rec
		case <-time.After(5 * time.Second):
			t.Fatal("no answer in 5 s: the read went to its slow source")
			return nil
		}
	}
	waitArrived := func(want int64) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); arrived.Load() != want; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%d requests at the slow sources, want %d", arrived.Load(), want)
			}
		}
	}

	for _, id := range ids[sites[0]] {
		start(id)
	}
	waitArrived(16)
	isBusy(t, "17th on site 1", answer(seventeenth))
	for _, h := range sites[1:] {
		for _, id := range ids[h] {
			start(id)
		}
	}
	waitArrived(64)
	isBusy(t, "65th on a fifth site", answer(fifth))
	if rec := answer(onDisk); rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("chunk on disk: %d %q, %d bytes; want 206 and the content", rec.Code, rec.Header().Get("X-Link-Error"), rec.Body.Len())
	}
	if seen := fast.seen(); len(seen) != n {
		t.Fatalf("the read from disk asked the source %q", seen[n:])
	}
	if got := arrived.Load(); got != 64 {
		t.Fatalf("%d requests at the slow sources, want 64", got)
	}

	free()
	wg.Wait()
	close(results)
	got := 0
	for rec := range results {
		if got++; rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), data) {
			t.Fatalf("a slow read once released: %d %q, %d bytes", rec.Code, rec.Header().Get("X-Link-Error"), rec.Body.Len())
		}
	}
	if got != 64 {
		t.Fatalf("%d slow reads answered, want 64", got)
	}
	// A download whose reader read its range closes its body as it ends,
	// after the response: the slots come back within a moment.
	sl := s.src.slots
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		sl.mu.Lock()
		used, bySite := sl.used, maps.Clone(sl.bySite)
		sl.mu.Unlock()
		if used == 0 && len(bySite) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("slots held after every body was closed: %d, %v", used, bySite)
		}
	}
}

// A hop onto another site gives the first site's slot back before it takes
// one of the new: one slot on the pod is enough for a CDN move.
func TestHopTradesSlot(t *testing.T) {
	quietLog(t)
	data := fill(1000)
	id, desc := mkMP4(t, data)
	s, _, _ := newTestSeeder(t, map[string]http.Handler{
		"files.example.org:80": redirectTo("http://cdn.example.net/b.mp4"), "cdn.example.net:80": &mediaSource{content: data},
	}, map[string][]byte{id: desc})
	s.src.slots = newSlots(1, 1)
	for i := range 2 {
		if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-0")); rec.Code != 206 {
			t.Fatalf("read %d: %d %q, want 206", i+1, rec.Code, rec.Header().Get("X-Link-Error"))
		}
	}
}

func TestThousandOneByteRanges(t *testing.T) {
	quietLog(t)
	const size = 1 << 30
	src := &genSource{size: size}
	id, desc := mkGen(t, srcURL, size)
	s, dataDir, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, map[string][]byte{id: desc})
	for range 1000 {
		n := rand.Int64N(size)
		rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", fmt.Sprintf("bytes=%d-%d", n, n)))
		if rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), []byte{byte(n % 251)}) {
			t.Fatalf("bytes=%d-%d: %d %q, body %v", n, n, rec.Code, rec.Header().Get("X-Link-Error"), rec.Body.Bytes())
		}
	}
	if got := src.sent.Load(); got != 1000 {
		t.Fatalf("the source sent %d bytes, want 1000 (at most 1000 × %d)", got, exactMax)
	}
	if files := linkFiles(t, dataDir); len(files) != 0 {
		t.Fatalf("files %q", files)
	}
}

func TestSessionBudget(t *testing.T) {
	quietLog(t)
	t.Run("unit", func(t *testing.T) {
		var b budgets
		now := time.Now()
		b.now = func() time.Time { return now }
		if !b.take("s", 16<<20) {
			t.Fatal("take 16 MiB: false")
		}
		b.sent("s", 1<<20)
		if !b.take("s", 1<<20) {
			t.Fatal("take 17 MiB in all after 1 MiB sent: false")
		}
		if b.take("s", 1) { // the control of 2.23: 1 MiB sent, 17 MiB from the source
			t.Fatal("take 1 byte over the slack: true")
		}
		// The gap closes by 1 MiB a second, and never below zero.
		now = now.Add(time.Second)
		if !b.take("s", 1<<20) {
			t.Fatal("take 1 MiB a second on: false")
		}
		if b.take("s", 1) {
			t.Fatal("take 1 byte over the slack a second on: true")
		}
		now = now.Add(time.Minute)
		if !b.take("s", 16<<20) {
			t.Fatal("take 16 MiB a minute on: false")
		}
		if b.take("s", 1) {
			t.Fatal("take 1 byte over 16 MiB a minute on: true, the gap went below zero")
		}
		now = time.Now()
		if !b.take("t", sessionSlack) {
			t.Fatal("another session: false")
		}
		b.refund("s", 1)
		if !b.take("s", 1) {
			t.Fatal("take after a refund: false")
		}
		b.sweep(time.Now().Add(59 * time.Minute))
		if len(b.m) != 2 {
			t.Fatalf("%d budgets after 59 min, want 2", len(b.m))
		}
		b.sweep(time.Now().Add(61 * time.Minute))
		if len(b.m) != 0 {
			t.Fatalf("%d budgets after 61 min, want 0", len(b.m))
		}
		// Only take makes a budget: a send or refund to an unknown session
		// leaves nothing behind.
		b.sent("u", 1<<20)
		b.refund("v", 1<<20)
		if len(b.m) != 0 {
			t.Fatalf("%d budgets after a send and a refund, want 0", len(b.m))
		}
		// The key is its sha1: a long one is kept in 20 bytes.
		long := strings.Repeat("x", 1<<20)
		b.take(long, 1)
		if e := b.m[sha1.Sum([]byte(long))]; e == nil || e.rx != 1 {
			t.Fatalf("budget of a 1 MiB key: %+v", e)
		}
	})
	// The decay closes the gap once: a refund or a send landing after it
	// does not count the same bytes again, while bytes really sent keep
	// their credit.
	t.Run("refund after decay", func(t *testing.T) {
		var b budgets
		now := time.Now()
		b.now = func() time.Time { return now }
		b.take("s", 4<<20)
		now = now.Add(5 * time.Second) // the decay closes the 4 MiB gap
		b.refund("s", 4<<20)           // the download was cut with 0 bytes written
		if b.take("s", sessionSlack+4<<20) {
			t.Fatal("take slack + 4 MiB after a refund that landed after the decay: true, the gap went below zero")
		}
		b.take("t", 4<<20)
		now = now.Add(5 * time.Second)
		b.sent("t", 4<<20)
		if b.take("t", sessionSlack+1) {
			t.Fatal("take slack + 1 after the decay and the send of the same 4 MiB: true")
		}
		// 4 MiB of cache sent past what the source gave: that credit stays.
		b.take("c", 1)
		b.sent("c", 4<<20)
		b.refund("c", 1)
		if !b.take("c", sessionSlack+4<<20) {
			t.Fatal("take slack + 4 MiB after 4 MiB sent: false")
		}
	})
	// A refused take is no move: a session refused for an hour goes.
	t.Run("refused swept", func(t *testing.T) {
		var b budgets
		at := time.Now()
		now := at
		b.now = func() time.Time { return now }
		b.take("r", 1<<20)
		for range 5 {
			now = now.Add(10 * time.Minute)
			if b.take("r", 2*sessionSlack) {
				t.Fatal("take twice the slack: true")
			}
		}
		b.sweep(at.Add(61 * time.Minute))
		if len(b.m) != 0 {
			t.Fatalf("%d budgets 61 min after the last take that passed, want 0", len(b.m))
		}
	})
	// At most budgetsMax budgets: a new session drops the one that moved
	// longest ago.
	t.Run("max", func(t *testing.T) {
		var b budgets
		b.take("first", 1)
		b.m[sha1.Sum([]byte("first"))].at = time.Now().Add(-time.Minute)
		for i := 1; i < budgetsMax; i++ {
			b.take(strconv.Itoa(i), 1)
		}
		b.take("new", 1)
		_, first := b.m[sha1.Sum([]byte("first"))]
		_, fresh := b.m[sha1.Sum([]byte("new"))]
		if len(b.m) != budgetsMax || first || !fresh {
			t.Fatalf("%d budgets, the oldest kept %v, the new one kept %v; want %d, false, true", len(b.m), first, fresh, budgetsMax)
		}
	})
	t.Run("key", func(t *testing.T) {
		for _, c := range []struct{ sid, uid, want string }{
			{"S", "u1", "S"}, {"", "u1", "uid:u1"}, {"", "", "anon:" + lsID},
		} {
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			if c.sid != "" {
				r.Header.Set("X-Session-ID", c.sid)
			}
			if c.uid != "" {
				r.Header.Set("X-Uid", c.uid)
			}
			if got := sessionKey(r, lsID); got != c.want {
				t.Errorf("X-Session-ID %q X-Uid %q: %q, want %q", c.sid, c.uid, got, c.want)
			}
		}
	})
	const size = 21 << 20
	read := func(s *LinkSeeder, id, session, rng string) *httptest.ResponseRecorder {
		r := linkReq(http.MethodGet, id, "b.mp4", rng)
		r.Header.Set("X-Session-ID", session)
		return serve(s, r)
	}
	t.Run("reads", func(t *testing.T) {
		id, desc := mkGen(t, srcURL, size)
		s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": &genSource{size: size}}, map[string][]byte{id: desc})
		s.cache = cacheOff(t)
		now := time.Now()
		s.budgets.now = func() time.Time { return now }
		// 300 KiB and a byte: over exactMax, so a chunk each. Its range read,
		// the chunk's download finishes: the source sent all of it.
		rng := func(k int) string { return fmt.Sprintf("bytes=%d-%d", k*chunkSize, k*chunkSize+300<<10) }
		for k := range 4 {
			if rec := read(s, id, "S", rng(k)); rec.Code != 206 || rec.Body.Len() != 300<<10+1 {
				t.Fatalf("chunk %d: %d %q, %d bytes", k, rec.Code, rec.Header().Get("X-Link-Error"), rec.Body.Len())
			}
		}
		isBusy(t, "chunk 4 of session S", read(s, id, "S", rng(4)))
		// The gap closes by 1 MiB a second: S reads on 4 s later.
		now = now.Add(4 * time.Second)
		if rec := read(s, id, "S", rng(4)); rec.Code != 206 || rec.Body.Len() != 300<<10+1 {
			t.Fatalf("chunk 4 of session S 4 s on: %d %q, %d bytes", rec.Code, rec.Header().Get("X-Link-Error"), rec.Body.Len())
		}
		if rec := read(s, id, "T", rng(4)); rec.Code != 206 || rec.Body.Len() != 300<<10+1 {
			t.Fatalf("session T: %d %q, %d bytes", rec.Code, rec.Header().Get("X-Link-Error"), rec.Body.Len())
		}
		// A viewer who reads what was fetched is never refused: 6 chunks.
		if rec := read(s, id, "U", ""); rec.Code != 200 || rec.Body.Len() != size {
			t.Fatalf("session U, the whole file: %d, %d bytes", rec.Code, rec.Body.Len())
		}
		s.sweep(time.Now().Add(2 * time.Hour))
		if len(s.budgets.m) != 0 {
			t.Fatalf("%d budgets left by a sweep 2 h on", len(s.budgets.m))
		}
	})
	// A player that seeks: 12 open ranges in 12 chunks, 512 KiB read of each
	// before the client leaves. A slow source has sent part of each chunk:
	// only that part counts. A fast one sent all of it: the gap closes while
	// the viewer watches, 3 s a seek.
	t.Run("seeks", func(t *testing.T) {
		const size = 64 << 20
		for _, fast := range []bool{false, true} {
			t.Run(fmt.Sprintf("fast=%v", fast), func(t *testing.T) {
				id, desc := mkGen(t, srcURL, size)
				gen := &genSource{size: size}
				src := http.Handler(gen)
				if !fast {
					src = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						var start, end int64
						if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end); err != nil || end-start+1 != chunkSize {
							gen.ServeHTTP(w, r)
							return
						}
						w.Header().Set("ETag", srcETag)
						w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, size))
						w.Header().Set("Content-Length", strconv.Itoa(chunkSize))
						w.WriteHeader(http.StatusPartialContent)
						_, _ = io.Copy(w, io.NewSectionReader(genFile(size), start, 1<<20))
						w.(http.Flusher).Flush()
						<-r.Context().Done()
					})
				}
				s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, map[string][]byte{id: desc})
				now := time.Now()
				s.budgets.now = func() time.Time { return now }
				for k := range 12 {
					w := &leavingWriter{h: http.Header{}, left: 512 << 10}
					if fast { // the whole chunk is in before the client leaves
						w.first = func() { waitChunk(t, s, id+"."+strconv.Itoa(k)) }
					}
					r := linkReq(http.MethodGet, id, "b.mp4", fmt.Sprintf("bytes=%d-", int64(k)*chunkSize+1000))
					r.Header.Set("X-Session-ID", "V")
					s.ServeHTTP(w, r)
					if w.code != 206 || w.got != 512<<10 {
						t.Fatalf("seek %d: %d %q, %d bytes", k+1, w.code, w.h.Get("X-Link-Error"), w.got)
					}
					if fast {
						now = now.Add(3 * time.Second)
					}
				}
			})
		}
	})
	// nginx-vod's reads: closed 4 MiB ranges, one after the other, not
	// aligned to chunks: each needs the rest of a chunk and the head of the
	// next, read whole by the next range.
	t.Run("nginx-vod", func(t *testing.T) {
		const size = 64 << 20
		id, desc := mkGen(t, srcURL, size)
		s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": &genSource{size: size}}, map[string][]byte{id: desc})
		now := time.Now()
		s.budgets.now = func() time.Time { return now }
		buf := make([]byte, chunkSize)
		for k := int64(0); 1000+(k+1)*chunkSize <= size; k++ {
			from := 1000 + k*chunkSize
			rec := read(s, id, "N", fmt.Sprintf("bytes=%d-%d", from, from+chunkSize-1))
			_, _ = genFile(size).ReadAt(buf, from)
			if rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), buf) {
				t.Fatalf("read %d: %d %q, %d bytes", k+1, rec.Code, rec.Header().Get("X-Link-Error"), rec.Body.Len())
			}
		}
	})
	// Exact reads count too: a client gone before the first byte is sent
	// nothing, so 64 × 256 KiB is its slack.
	// Readers without a session or a user share a budget per ID, not one
	// for the pod.
	t.Run("anonymous", func(t *testing.T) {
		a, descA := mkGen(t, srcURL, size)
		b, descB := mkGen(t, "http://files.example.org/c.mp4", size)
		s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": &genSource{size: size}}, map[string][]byte{a: descA, b: descB})
		exact := func(id string) string {
			w := &goneWriter{h: http.Header{}}
			s.ServeHTTP(w, linkReq(http.MethodGet, id, "b.mp4", fmt.Sprintf("bytes=0-%d", exactMax-1)))
			return w.h.Get("X-Link-Error")
		}
		for i := range 64 { // a client gone before the first byte: 64 × 256 KiB is the slack
			if class := exact(a); class != "" {
				t.Fatalf("read %d of A: %q", i+1, class)
			}
		}
		if class := exact(b); class != "" {
			t.Fatalf("anonymous read of B after A's budget is spent: %q, want served", class)
		}
		if class := exact(a); class != "busy" {
			t.Fatalf("anonymous read of A: %q, want busy", class)
		}
	})
	t.Run("exact reads", func(t *testing.T) {
		id, desc := mkGen(t, srcURL, size)
		s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": &genSource{size: size}}, map[string][]byte{id: desc})
		for i := range 65 {
			w := &goneWriter{h: http.Header{}}
			r := linkReq(http.MethodGet, id, "b.mp4", fmt.Sprintf("bytes=0-%d", exactMax-1))
			r.Header.Set("X-Session-ID", "E")
			s.ServeHTTP(w, r)
			if busy, last := w.h.Get("X-Link-Error") == "busy", i == 64; busy != last {
				t.Fatalf("read %d: X-Link-Error %q, want busy on the 65th alone", i+1, w.h.Get("X-Link-Error"))
			}
		}
	})
	// A read the source refused brought nothing, and costs nothing.
	t.Run("refused reads", func(t *testing.T) {
		id, desc := mkGen(t, srcURL, size)
		s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": statusSource(503)}, map[string][]byte{id: desc})
		for i := range 5 + 65 {
			rng := "bytes=0-"
			if i >= 5 {
				rng = fmt.Sprintf("bytes=0-%d", exactMax-1)
			}
			if rec := read(s, id, "R", rng); rec.Code != 424 || rec.Header().Get("X-Link-Error") != "unreachable" {
				t.Fatalf("read %d (%s): %d %q, want 424 unreachable", i+1, rng, rec.Code, rec.Header().Get("X-Link-Error"))
			}
		}
	})
	// Chunk 0 refused by its fp tail (429) cost only the head that came: once
	// the source answers it, the session reads.
	t.Run("fp tail refused", func(t *testing.T) {
		const size = chunkSize + 1000
		id, desc := mkGen(t, srcURL, size)
		gen := &genSource{size: size}
		var refuse atomic.Bool
		refuse.Store(true)
		_, tailFrom := fpEdges(size)
		src := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if refuse.Load() && r.Header.Get("Range") == fmt.Sprintf("bytes=%d-%d", tailFrom, size-1) {
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			gen.ServeHTTP(w, r)
		})
		s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, map[string][]byte{id: desc})
		for i := range 5 {
			isBusy(t, fmt.Sprintf("read %d, tail refused", i+1), read(s, id, "F", "bytes=0-"))
		}
		s.budgets.mu.Lock()
		rx := s.budgets.m[sha1.Sum([]byte("F"))].rx
		s.budgets.mu.Unlock()
		if head, _ := fpEdges(size); rx != 5*head {
			t.Fatalf("session F asked sources for %d bytes, want 5 heads of %d", rx, head)
		}
		refuse.Store(false)
		if rec := read(s, id, "F", "bytes=0-"); rec.Code != 206 || rec.Body.Len() != size {
			t.Fatalf("read once the tail is answered: %d %q, %d bytes; want 206, %d", rec.Code, rec.Header().Get("X-Link-Error"), rec.Body.Len(), size)
		}
	})
}

func TestNoReadahead(t *testing.T) {
	quietLog(t)
	data := fill(12 << 20)
	s, _, id, src := seedOne(t, data)
	s.stallTimeout = 0
	w := newStallWriter(1 << 20)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.ServeHTTP(w, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-"))
	}()
	defer func() { close(w.unblock); <-done }()
	waitStalled(t, w, 5*time.Second)
	time.Sleep(300 * time.Millisecond) // a download ahead would have asked by now
	if seen := chunkRanges(src.seen()); !slices.Equal(seen, []string{"bytes=0-4194303"}) {
		t.Fatalf("source saw chunks %q, want chunk 0 alone", seen)
	}
}

func TestChunkDeadline(t *testing.T) {
	quietLog(t)
	data := fill(chunkSize + 1000)
	// drip sends its headers, then a byte a second, for 3 s at most.
	drip := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var start, end int64
		_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
		w.Header().Set("ETag", srcETag)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
		w.WriteHeader(http.StatusPartialContent)
		for i := start; i < start+3; i++ {
			_, _ = w.Write(data[i : i+1])
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
				return
			case <-time.After(time.Second):
			}
		}
	})
	// mute sends nothing for 3 s at most.
	mute := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(3 * time.Second):
		}
	})
	fast := &mediaSource{content: data}
	mux := http.NewServeMux()
	mux.Handle("/drip.mp4", drip)
	mux.Handle("/mute.mp4", mute)
	mux.Handle("/fast.mp4", fast)
	descs := map[string][]byte{}
	ids := map[string]string{}
	for _, name := range []string{"drip", "mute", "fast"} {
		id, desc := mkLink(t, "http://files.example.org/"+name+".mp4", "b.mp4", "video/mp4", data, srcETag, "")
		ids[name], descs[id] = id, desc
	}
	s, dataDir, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": mux}, descs)
	s.chunkTimeout = 200 * time.Millisecond
	s.stallTimeout = 0
	s.src.slots = newSlots(1, 1)  // a slot left held refuses the next read
	s.fpMatched(ids["drip"], nil) // chunk 1's own deadline, not that of the check of the edges
	for _, c := range []struct {
		name, src, rng string
		code           int
		class          string
	}{
		{"chunk, slow body", "drip", fmt.Sprintf("bytes=%d-", chunkSize), 206, ""},
		{"exact, slow body", "drip", fmt.Sprintf("bytes=%d-%d", chunkSize, chunkSize+99), 206, ""},
		{"chunk, no headers", "mute", "bytes=0-", 424, "unreachable"},
		{"exact, no headers", "mute", "bytes=0-0", 424, "unreachable"},
	} {
		t.Run(c.name, func(t *testing.T) {
			at := time.Now()
			rec := serve(s, linkReq(http.MethodGet, ids[c.src], "b.mp4", c.rng))
			took := time.Since(at)
			if rec.Code != c.code || rec.Header().Get("X-Link-Error") != c.class {
				t.Fatalf("%d %q, want %d %q", rec.Code, rec.Header().Get("X-Link-Error"), c.code, c.class)
			}
			if c.code == 206 && rec.Body.Len() >= 3 {
				t.Fatalf("%d bytes: not cut", rec.Body.Len())
			}
			if took > 2*time.Second {
				t.Fatalf("answered in %v: the deadline is 200ms", took)
			}
			if files := linkFiles(t, dataDir); len(files) != 0 {
				t.Fatalf("files %q", files)
			}
			if rec := serve(s, linkReq(http.MethodGet, ids["fast"], "b.mp4", "bytes=0-0")); rec.Code != 206 {
				t.Fatalf("the next read on the site: %d %q, want 206", rec.Code, rec.Header().Get("X-Link-Error"))
			}
		})
	}
}

func TestSlowClientsHeap(t *testing.T) {
	if testing.Short() {
		t.Skip("reads 280 MiB through the loopback")
	}
	quietLog(t)
	const clients = 70
	const size = clients * chunkSize
	id, desc := mkGen(t, srcURL, size)
	s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": &genSource{size: size}}, map[string][]byte{id: desc})
	s.cache = cacheOff(t)
	s.stallTimeout = 0
	s.src.slots = newSlots(clients, clients)
	var wg sync.WaitGroup
	ws := make([]*stallWriter, 0, clients)
	defer func() {
		for _, w := range ws {
			close(w.unblock)
		}
		wg.Wait()
	}()
	for k := range clients {
		w := newStallWriter(64 << 10)
		ws = append(ws, w)
		r := linkReq(http.MethodGet, id, "b.mp4", fmt.Sprintf("bytes=%d-", k*chunkSize))
		r.Header.Set("X-Session-ID", strconv.Itoa(k)) // a budget each
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.ServeHTTP(w, r)
		}()
	}
	for k, w := range ws {
		waitStalled(t, w, 30*time.Second)
		if w.code != 206 {
			t.Fatalf("client %d: %d", k, w.code)
		}
	}
	// Every chunk is in by now: a chunk held in memory would be counted.
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		done := 0
		s.mu.Lock()
		for _, f := range s.fetches {
			f.mu.Lock()
			if f.done && f.err == nil && f.written == f.size {
				done++
			}
			f.mu.Unlock()
		}
		s.mu.Unlock()
		if done == clients {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d downloads complete", done, clients)
		}
	}
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	if m.HeapInuse >= 256<<20 {
		t.Fatalf("HeapInuse %d MiB with %d slow clients, want < 256", m.HeapInuse>>20, clients)
	}
	t.Logf("HeapInuse %d MiB with %d slow clients", m.HeapInuse>>20, clients)
}

// 16 cold reads of chunk 0 on one site, each file longer than a chunk: fp's
// tail runs under its chunk's slot, so none is refused busy.
func TestTailUsesChunkSlot(t *testing.T) {
	quietLog(t)
	const size = chunkSize + 1000
	data := fill(size)
	var heads atomic.Int64
	all := make(chan struct{})
	full := &mediaSource{content: data}
	src := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != fmt.Sprintf("bytes=0-%d", chunkSize-1) {
			full.ServeHTTP(w, r)
			return
		}
		if heads.Add(1) == hostSlots {
			close(all)
		}
		select { // every head holds its slot until all 16 are in
		case <-all:
		case <-time.After(2 * time.Second):
		}
		full.ServeHTTP(w, r)
	})
	descs := map[string][]byte{}
	var ids []string
	for i := range hostSlots {
		id, desc := mkLink(t, fmt.Sprintf("http://files.example.org/%d.mp4", i), "b.mp4", "video/mp4", data, srcETag, "")
		ids, descs[id] = append(ids, id), desc
	}
	s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, descs)
	var wg sync.WaitGroup
	recs := make([]*httptest.ResponseRecorder, len(ids))
	for i, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := linkReq(http.MethodGet, id, "b.mp4", fmt.Sprintf("bytes=0-%d", chunkSize-1))
			r.Header.Set("X-Session-ID", strconv.Itoa(i)) // a budget each
			recs[i] = serve(s, r)
		}()
	}
	wg.Wait()
	for i, rec := range recs {
		if rec.Code != 206 || rec.Body.Len() != chunkSize {
			t.Errorf("read %d: %d %q, %d bytes; want 206", i+1, rec.Code, rec.Header().Get("X-Link-Error"), rec.Body.Len())
		}
	}
}

// A budget spent mid-stream cuts the answer with one Info line, without the
// address or the session, and counts it busy, not ok.
func TestBudgetCutLogged(t *testing.T) {
	quietLog(t)
	hook := logtest.NewGlobal()
	defer hook.Reset()
	const size, session = 2 * chunkSize, "session-7f3a"
	id, desc := mkGen(t, srcURL, size)
	s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": &genSource{size: size}}, map[string][]byte{id: desc})
	now := time.Now()
	s.budgets.now = func() time.Time { return now }
	s.budgets.take(session, 10<<20) // chunk 0 fits the slack, chunk 1 does not
	before := series(t, prometheus.DefaultGatherer)
	r := linkReq(http.MethodGet, id, "b.mp4", fmt.Sprintf("bytes=%d-", chunkSize-1000))
	r.Header.Set("X-Session-ID", session)
	if rec := serve(s, r); rec.Code != 206 || rec.Body.Len() != 1000 {
		t.Fatalf("%d, %d bytes; want 206 cut after chunk 0's 1000", rec.Code, rec.Body.Len())
	}
	d := delta(t, before)
	if d["link_seeder_requests_total{outcome=busy}"] != 1 || d["link_seeder_requests_total{outcome=ok}"] != 0 {
		t.Fatalf("requests_total moved %v, want busy +1", d)
	}
	var lines []string
	for _, e := range hook.AllEntries() {
		line := e.Message + fmt.Sprint(e.Data)
		if strings.Contains(line, session) || strings.Contains(line, "files.example.org") || strings.Contains(line, "/a/b.mp4") {
			t.Errorf("log line carries the session or the address: %s", line)
		}
		if e.Level == logrus.InfoLevel {
			lines = append(lines, line)
		}
	}
	if len(lines) != 1 || !strings.Contains(lines[0], "busy") {
		t.Fatalf("Info lines %q, want one of busy", lines)
	}
}
