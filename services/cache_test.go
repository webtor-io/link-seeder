package services

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// cacheOff is a cache switch whose file says off.
func cacheOff(t *testing.T) *cacheSwitch {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cache")
	if err := os.WriteFile(path, []byte("off"), 0o644); err != nil {
		t.Fatal(err)
	}
	return newCacheSwitch(path, nil)
}

// linkDir is the dir of link id under the shards of dataDir.
func linkDir(t *testing.T, dataDir, id string) string {
	t.Helper()
	dir, err := GetDir(filepath.Join(dataDir, testShards), id)
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

// chunkSizes is every file in <dir>/link by name, with its size.
func chunkSizes(t *testing.T, dir string) map[string]int64 {
	t.Helper()
	ents, err := os.ReadDir(filepath.Join(dir, "link"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	m := map[string]int64{}
	for _, e := range ents {
		fi, err := e.Info()
		if err != nil {
			t.Fatal(err)
		}
		m[e.Name()] = fi.Size()
	}
	return m
}

// vk8 is the version part of the chunk names of link id.
func vk8(t *testing.T, s *LinkSeeder, id string) string {
	t.Helper()
	l, err := s.lsm.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	return l.VK8
}

// readAll is a GET of the whole file b.mp4 of link id: 200 and the content.
func readAll(t *testing.T, s *LinkSeeder, id string, data []byte) {
	t.Helper()
	if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "")); rec.Code != 200 || !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("%d, %d bytes, want 200, %d", rec.Code, rec.Body.Len(), len(data))
	}
}

// waitReaders waits until the download of key (ID.number) has n readers.
func waitReaders(t *testing.T, s *LinkSeeder, key string, n int) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		s.mu.Lock()
		got := 0
		if f := s.fetches[key]; f != nil {
			got = f.readers
		}
		s.mu.Unlock()
		if got == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: %d readers, want %d", key, got, n)
		}
	}
}

// heldWriter is a client that holds its first Write until unblock, then
// takes the rest of the body.
type heldWriter struct {
	h       http.Header
	once    sync.Once
	writing chan struct{}
	unblock chan struct{}
	body    bytes.Buffer
}

func newHeldWriter() *heldWriter {
	return &heldWriter{h: http.Header{}, writing: make(chan struct{}), unblock: make(chan struct{})}
}

func (w *heldWriter) Header() http.Header { return w.h }
func (w *heldWriter) WriteHeader(int)     {}
func (w *heldWriter) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.writing); <-w.unblock })
	return w.body.Write(p)
}

// holdRead starts a GET of b.mp4 of link id, Range rng unless "", into a
// heldWriter and returns once its first Write is held; done is closed when
// it ends.
func holdRead(s *LinkSeeder, id, rng string) (w *heldWriter, done chan struct{}) {
	w, done = newHeldWriter(), make(chan struct{})
	go func() {
		defer close(done)
		s.ServeHTTP(w, linkReq(http.MethodGet, id, "b.mp4", rng))
	}()
	<-w.writing
	return w, done
}

func TestSecondViewerNoSource(t *testing.T) {
	quietLog(t)
	data := fill(6 << 20)
	s, dataDir, id, src := seedOne(t, data)
	readAll(t, s, id, data)
	v := vk8(t, s, id)
	if got, want := chunkSizes(t, linkDir(t, dataDir, id)), map[string]int64{v + ".0": 4194304, v + ".1": 2097152}; !maps.Equal(got, want) {
		t.Fatalf("chunks %v, want %v", got, want)
	}
	n := len(src.seen())
	readAll(t, s, id, data)
	if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-0")); rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), data[:1]) {
		t.Fatalf("bytes=0-0: %d, %d bytes", rec.Code, rec.Body.Len())
	}
	if seen := src.seen(); len(seen) != n {
		t.Fatalf("the second viewer asked the source %q", seen[n:])
	}
}

func TestSingleflight(t *testing.T) {
	quietLog(t)
	data := fill(1 << 20)
	id, desc := mkMP4(t, data)
	full := &mediaSource{content: data}
	gate := make(chan struct{})
	src := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-gate:
			full.ServeHTTP(w, r)
		case <-r.Context().Done():
		}
	})
	s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, map[string][]byte{id: desc})
	res := make(chan *httptest.ResponseRecorder, 2)
	for range 2 {
		go func() { res <- serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-")) }()
	}
	waitReaders(t, s, id+".0", 2)
	close(gate)
	for range 2 {
		if rec := <-res; rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), data) {
			t.Fatalf("%d, %d bytes", rec.Code, rec.Body.Len())
		}
	}
	if seen := full.seen(); len(seen) != 1 {
		t.Fatalf("source saw %q, want one request", seen)
	}
}

// The source sends chunk 0 in two halves with a gate between them. The file
// is longer than the chunk, so fp's tail is a request of its own and chunk 0
// is ready once its head is in.
func TestFetchOutlivesFirstReader(t *testing.T) {
	quietLog(t)
	data := fill(chunkSize + 1000)
	id, desc := mkMP4(t, data)
	const half, mid = chunkSize / 2, 1 << 20
	chunk0 := fmt.Sprintf("bytes=0-%d", chunkSize-1)
	for _, both := range []bool{false, true} {
		t.Run(fmt.Sprintf("both leave=%v", both), func(t *testing.T) {
			gate, srcCancelled := make(chan struct{}), make(chan struct{})
			full := &mediaSource{content: data}
			src := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Range") != chunk0 {
					full.ServeHTTP(w, r)
					return
				}
				w.Header().Set("ETag", srcETag)
				w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", chunkSize-1, len(data)))
				w.Header().Set("Content-Length", strconv.Itoa(chunkSize))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(data[:half])
				w.(http.Flusher).Flush()
				select {
				case <-gate:
					_, _ = w.Write(data[half:chunkSize])
				case <-r.Context().Done():
					close(srcCancelled)
				}
			})
			s, dataDir, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, map[string][]byte{id: desc})
			srv := httptest.NewServer(s)
			defer srv.Close()
			viewer := func() (*http.Response, []byte, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/"+id+"/b.mp4", nil)
				req.Header.Set("X-Info-Hash", id)
				req.Header.Set("Range", chunk0)
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				head := make([]byte, mid) // mid-chunk: inside the half the source has sent
				if _, err := io.ReadFull(resp.Body, head); err != nil {
					t.Fatal(err)
				}
				return resp, head, cancel
			}
			a, _, cancelA := viewer()
			b, head, cancelB := viewer()
			defer cancelB()
			waitReaders(t, s, id+".0", 2)
			cancelA()
			_ = a.Body.Close()
			waitReaders(t, s, id+".0", 1)
			if !both {
				close(gate)
				rest, err := io.ReadAll(b.Body)
				if err != nil || !bytes.Equal(append(head, rest...), data[:chunkSize]) {
					t.Fatalf("B: %d bytes, %v; want the whole chunk", mid+len(rest), err)
				}
				srv.Close() // the seeder's handlers are over: the chunk is renamed by then
				v := vk8(t, s, id)
				if got := chunkSizes(t, linkDir(t, dataDir, id)); !maps.Equal(got, map[string]int64{v + ".0": chunkSize}) {
					t.Fatalf("chunks %v", got)
				}
				return
			}
			cancelB()
			_ = b.Body.Close()
			select {
			case <-srcCancelled:
			case <-time.After(5 * time.Second):
				t.Fatal("the download went on after both viewers left")
			}
			srv.Close()
			if files := linkFiles(t, dataDir); len(files) != 0 {
				t.Fatalf("files %q", files)
			}
		})
	}
}

func TestForeignValidatorNotWritten(t *testing.T) {
	quietLog(t)
	data := fill(1 << 20)
	id, desc := mkMP4(t, data)
	// A 206 of the right bytes under another ETag: If-Match is ignored.
	src := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Del("If-Match")
		w.Header().Set("ETag", `"other"`)
		http.ServeContent(w, r, "", srcMTime, bytes.NewReader(data))
	})
	s, dataDir, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, map[string][]byte{id: desc})
	rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", ""))
	if rec.Code != 404 || rec.Header().Get("X-Link-Error") != "changed" {
		t.Fatalf("%d %q, want 404 changed", rec.Code, rec.Header().Get("X-Link-Error"))
	}
	if got := chunkSizes(t, linkDir(t, dataDir, id)); len(got) != 0 {
		t.Fatalf("files %v", got)
	}
}

func TestCeiling(t *testing.T) {
	quietLog(t)
	for v, want := range map[string]int64{"50GB": 50 << 30, "0": 0, "": 0, "4MiB": 4 << 20} {
		if got, err := cacheBudget(v); err != nil || got != want {
			t.Errorf("cacheBudget(%q) = %d, %v; want %d", v, got, err, want)
		}
	}
	if _, err := cacheBudget("lots"); err == nil {
		t.Error(`cacheBudget("lots"): no error`)
	}
	data := fill(6 << 20)
	s, dataDir, id, src := seedOne(t, data)
	var err error
	if s.budget, err = cacheBudget("4MiB"); err != nil {
		t.Fatal(err)
	}
	readAll(t, s, id, data)
	v := vk8(t, s, id)
	if got := chunkSizes(t, linkDir(t, dataDir, id)); !maps.Equal(got, map[string]int64{v + ".0": chunkSize}) {
		t.Fatalf("chunks %v, want chunk 0 alone", got)
	}
	n := len(src.seen())
	readAll(t, s, id, data)
	if seen := src.seen()[n:]; !slices.Equal(seen, []string{"bytes=4194304-6291455"}) {
		t.Fatalf("the second read asked the source %q, want chunk 1 alone", seen)
	}
}

func TestShortChunkRefetched(t *testing.T) {
	quietLog(t)
	data := fill(6 << 20)
	s, dataDir, id, src := seedOne(t, data)
	readAll(t, s, id, data)
	p := filepath.Join(linkDir(t, dataDir, id), "link", vk8(t, s, id)+".0")
	if err := os.Truncate(p, 1<<20); err != nil {
		t.Fatal(err)
	}
	n := len(src.seen())
	readAll(t, s, id, data)
	if seen := chunkRanges(src.seen()[n:]); !slices.Equal(seen, []string{"bytes=0-4194303"}) {
		t.Fatalf("source saw chunks %q, want chunk 0 alone", seen)
	}
	if fi, err := os.Stat(p); err != nil || fi.Size() != chunkSize {
		t.Fatalf("chunk 0: %v, %v", fi, err)
	}
}

func TestVaultRoleNoWrite(t *testing.T) {
	quietLog(t)
	data := fill(1 << 20)
	s, dataDir, id, src := seedOne(t, data)
	vault := func() {
		t.Helper()
		r := linkReq(http.MethodGet, id, "b.mp4", "")
		r.Header.Set("X-Role", "vault")
		if rec := serve(s, r); rec.Code != 200 || !bytes.Equal(rec.Body.Bytes(), data) {
			t.Fatalf("vault: %d, %d bytes", rec.Code, rec.Body.Len())
		}
	}
	vault()
	if files := linkFiles(t, dataDir); len(files) != 0 {
		t.Fatalf("a miss of vault wrote %q", files)
	}
	readAll(t, s, id, data) // a viewer's miss writes the chunk
	n := len(src.seen())
	vault()
	if seen := src.seen(); len(seen) != n {
		t.Fatalf("vault asked the source %q for a chunk on disk", seen[n:])
	}
}

func TestCacheOff(t *testing.T) {
	quietLog(t)
	data := fill(1 << 20)
	s, dataDir, id, src := seedOne(t, data)
	s.cache = cacheOff(t)
	readAll(t, s, id, data)
	if files := linkFiles(t, dataDir); len(files) != 0 {
		t.Fatalf("cache off wrote %q", files)
	}
	s.cache = nil
	readAll(t, s, id, data) // the chunk is on disk now
	n := len(src.seen())
	s.cache = cacheOff(t)
	readAll(t, s, id, data)
	if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-0")); rec.Code != 206 {
		t.Fatalf("bytes=0-0: %d", rec.Code)
	}
	if seen := src.seen()[n:]; !slices.Equal(seen, []string{"bytes=0-1048575", "bytes=0-0"}) {
		t.Fatalf("cache off: source saw %q, want both reads", seen)
	}
}

// The cleaner's drop without its lock: a response reading a chunk from disk
// reads on through its descriptor.
func TestReadThroughDescriptor(t *testing.T) {
	quietLog(t)
	data := fill(1 << 20)
	s, dataDir, id, src := seedOne(t, data)
	readAll(t, s, id, data)
	n := len(src.seen())
	w, done := holdRead(s, id, "")
	dir := linkDir(t, dataDir, id)
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dir + ".touch"); err != nil {
		t.Fatal(err)
	}
	close(w.unblock)
	<-done
	if !bytes.Equal(w.body.Bytes(), data) {
		t.Fatalf("%d bytes, want the content", w.body.Len())
	}
	if seen := src.seen(); len(seen) != n {
		t.Fatalf("source saw %q", seen[n:])
	}
}

// A chunk read and an exact read from disk both hold the dir's .lock.
func TestCleanerSkipsHeldDir(t *testing.T) {
	quietLog(t)
	data := fill(1 << 20)
	for _, rng := range []string{"", "bytes=0-1023"} {
		t.Run("Range "+rng, func(t *testing.T) {
			s, dataDir, id, src := seedOne(t, data)
			readAll(t, s, id, data)
			n := len(src.seen())
			dir := linkDir(t, dataDir, id)
			w, done := holdRead(s, id, rng)
			if cleanerDrop(t, dir) {
				t.Fatal("the cleaner dropped a dir a response reads")
			}
			close(w.unblock)
			<-done
			if !cleanerDrop(t, dir) {
				t.Fatal("the cleaner could not drop the dir after the response")
			}
			if seen := src.seen(); len(seen) != n {
				t.Fatalf("source saw %q", seen[n:])
			}
		})
	}
}

func TestSweepTmp(t *testing.T) {
	now := time.Now()
	mk := func(t *testing.T, p string, age time.Duration) string {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, now.Add(-age), now.Add(-age)); err != nil {
			t.Fatal(err)
		}
		return p
	}
	exists := func(p string) bool { _, err := os.Stat(p); return err == nil }
	const torrent = "0123456789abcdef0123456789abcdef01234567"
	other := "a71016d62482" + "fedcba9876543210fedcba98"

	t.Run("shards", func(t *testing.T) {
		s, dataDir, _ := newTestSeeder(t, nil, nil)
		old := mk(t, filepath.Join(dataDir, "data1", lsID, "link", ".tmp-a"), 11*time.Minute)
		young := mk(t, filepath.Join(dataDir, "data1", lsID, "link", ".tmp-b"), time.Minute)
		chunk := mk(t, filepath.Join(dataDir, "data1", lsID, "link", "0123abcd.0"), 11*time.Minute)
		second := mk(t, filepath.Join(dataDir, "data2", other, "link", ".tmp-c"), 11*time.Minute)
		ofTorrent := mk(t, filepath.Join(dataDir, "data2", torrent, "link", ".tmp-d"), 11*time.Minute)
		s.sweep(now)
		for p, want := range map[string]bool{old: false, young: true, chunk: true, second: false, ofTorrent: true} {
			if exists(p) != want {
				t.Errorf("%s: exists %v, want %v", p, !want, want)
			}
		}
	})
	// "At most a day" (ToS, link.note): a chunk nobody read again goes on
	// the sweep after chunkMaxAge, not when the shard fills (W2-24).
	t.Run("chunks a day old", func(t *testing.T) {
		s, dataDir, _ := newTestSeeder(t, nil, nil)
		old := mk(t, filepath.Join(dataDir, "data1", lsID, "link", "0123abcd.1"), 25*time.Hour)
		young := mk(t, filepath.Join(dataDir, "data1", lsID, "link", "0123abcd.2"), 23*time.Hour)
		ofTorrent := mk(t, filepath.Join(dataDir, "data2", torrent, "link", "0123abcd.1"), 25*time.Hour)
		s.sweep(now)
		for p, want := range map[string]bool{old: false, young: true, ofTorrent: true} {
			if exists(p) != want {
				t.Errorf("%s: exists %v, want %v", p, !want, want)
			}
		}
	})
	t.Run("one dir", func(t *testing.T) {
		dataDir := t.TempDir()
		c := testContext(t, dataDir)
		s, err := NewLinkSeeder(c, NewTouchMap(c), nil, nil, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		old := mk(t, filepath.Join(dataDir, lsID, "link", ".tmp-a"), 11*time.Minute)
		s.sweep(now)
		if exists(old) {
			t.Errorf("%s left", old)
		}
	})
	t.Run("Serve until Close", func(t *testing.T) {
		s, _, _ := newTestSeeder(t, nil, nil)
		errc := make(chan error, 1)
		go func() { errc <- s.Serve() }()
		s.Close()
		select {
		case err := <-errc:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Serve did not return after Close")
		}
		if sweepEvery != 10*time.Minute {
			t.Fatalf("sweepEvery %v", sweepEvery)
		}
	})
}

// waitFetches waits until no chunk download runs on s.
func waitFetches(t *testing.T, s *LinkSeeder) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
		s.mu.Lock()
		n := len(s.fetches)
		s.mu.Unlock()
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d chunk downloads still run", n)
		}
	}
}

// A closed range read to its end inside chunk 1 leaves the chunk's download
// running: it is kept, and the next viewer of the range costs the source
// nothing.
func TestFinishedRangeKeepsDownload(t *testing.T) {
	quietLog(t)
	data := fill(12 << 20)
	s, dataDir, id, src := seedOne(t, data)
	const from, to = chunkSize, chunkSize + 1<<20 - 1
	for _, session := range []string{"A", "B"} {
		r := linkReq(http.MethodGet, id, "b.mp4", fmt.Sprintf("bytes=%d-%d", from, to))
		r.Header.Set("X-Session-ID", session)
		if rec := serve(s, r); rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), data[from:to+1]) {
			t.Fatalf("viewer %s: %d, %d bytes", session, rec.Code, rec.Body.Len())
		}
	}
	waitFetches(t, s)
	if seen := chunkRanges(src.seen()); !slices.Equal(seen, []string{"bytes=4194304-8388607"}) {
		t.Fatalf("source saw chunks %q, want chunk 1 once", seen)
	}
	v := vk8(t, s, id)
	if got := chunkSizes(t, linkDir(t, dataDir, id)); !maps.Equal(got, map[string]int64{v + ".1": chunkSize}) {
		t.Fatalf("chunks %v, want chunk 1", got)
	}
}

// The response whose range is read returns at once, though its chunk's
// download runs on; the download holds the dir's .lock of its own, so the
// cleaner takes the dir only once it is over.
func TestFinishedRangeDownloadHoldsDir(t *testing.T) {
	quietLog(t)
	data := fill(12 << 20)
	id, desc := mkMP4(t, data)
	gate := make(chan struct{})
	full := &mediaSource{content: data}
	src := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "bytes=4194304-8388607" {
			full.ServeHTTP(w, r)
			return
		}
		w.Header().Set("ETag", srcETag)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 4194304-8388607/%d", len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(chunkSize))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(data[chunkSize : chunkSize+1<<20])
		w.(http.Flusher).Flush()
		select {
		case <-gate:
			_, _ = w.Write(data[chunkSize+1<<20 : 2*chunkSize])
		case <-r.Context().Done():
		}
	})
	s, dataDir, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, map[string][]byte{id: desc})
	defer func() {
		select {
		case <-gate:
		default:
			close(gate)
		}
	}()
	res := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		res <- serve(s, linkReq(http.MethodGet, id, "b.mp4", fmt.Sprintf("bytes=%d-%d", chunkSize, chunkSize+512<<10-1)))
	}()
	select {
	case rec := <-res:
		if rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), data[chunkSize:chunkSize+512<<10]) {
			t.Fatalf("%d, %d bytes", rec.Code, rec.Body.Len())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the response waited for its chunk's download")
	}
	dir := linkDir(t, dataDir, id)
	if cleanerDrop(t, dir) {
		t.Fatal("the cleaner dropped the dir of a running download")
	}
	close(gate)
	waitFetches(t, s)
	v := vk8(t, s, id)
	if got := chunkSizes(t, dir); !maps.Equal(got, map[string]int64{v + ".1": chunkSize}) {
		t.Fatalf("chunks %v, want chunk 1", got)
	}
	if !cleanerDrop(t, dir) {
		t.Fatal("the cleaner could not drop the dir after the download")
	}
}

// holdCreateTemp makes createTemp wait for release once n calls are in it,
// or for 2 s; entered gets one value per call.
func holdCreateTemp(t *testing.T, n int) (entered chan struct{}, release func()) {
	t.Helper()
	entered, gate := make(chan struct{}, 16), make(chan struct{})
	var mu sync.Mutex
	in := 0
	release = sync.OnceFunc(func() { close(gate) })
	createTemp = func(dir, pattern string) (*os.File, error) {
		entered <- struct{}{}
		mu.Lock()
		if in++; in == n {
			release()
		}
		mu.Unlock()
		select {
		case <-gate:
		case <-time.After(2 * time.Second):
		}
		return os.CreateTemp(dir, pattern)
	}
	t.Cleanup(func() { release(); createTemp = os.CreateTemp })
	return entered, release
}

// A new download makes its temp file without the pod's lock: the answers of
// other IDs enter and leave meanwhile.
func TestJoinDiskOutsideLock(t *testing.T) {
	quietLog(t)
	data := fill(1 << 20)
	s, _, id, _ := seedOne(t, data)
	entered, release := holdCreateTemp(t, 2) // one call: held for 2 s or release
	done := make(chan *httptest.ResponseRecorder)
	go func() { done <- serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-")) }()
	<-entered
	locked := make(chan struct{})
	go func() { s.enter("other"); s.exit("other"); close(locked) }()
	select {
	case <-locked:
	case <-time.After(time.Second):
		t.Error("the pod's lock is held while a temp file is made")
	}
	release()
	if rec := <-done; rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("%d, %d bytes", rec.Code, rec.Body.Len())
	}
}

// Two readers of a chunk nobody downloads, both past the first look at the
// running downloads: the second to register joins the first's download and
// removes its own temp file.
func TestJoinRaceOneDownload(t *testing.T) {
	quietLog(t)
	data := fill(1 << 20)
	s, dataDir, id, src := seedOne(t, data)
	entered, _ := holdCreateTemp(t, 2)
	var wg sync.WaitGroup
	recs := make([]*httptest.ResponseRecorder, 2)
	for i := range recs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			recs[i] = serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-"))
		}()
	}
	wg.Wait()
	if len(entered) != 2 {
		t.Fatalf("%d temp files made, want 2: both readers past the first look", len(entered))
	}
	for i, rec := range recs {
		if rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), data) {
			t.Fatalf("reader %d: %d, %d bytes", i, rec.Code, rec.Body.Len())
		}
	}
	if seen := src.seen(); !slices.Equal(seen, []string{"bytes=0-1048575"}) {
		t.Fatalf("source saw %q, want one download", seen)
	}
	waitFetches(t, s)
	for _, p := range linkFiles(t, dataDir) {
		if strings.HasPrefix(filepath.Base(p), ".tmp-") {
			t.Fatalf("%s left", p)
		}
	}
}
