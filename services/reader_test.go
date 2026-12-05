package services

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
)

func TestHeadNoSource(t *testing.T) {
	quietLog(t)
	s, dataDir, id, src := seedOne(t, fill(1000))
	rec := serve(s, linkReq(http.MethodHead, id, "b.mp4", ""))
	if rec.Code != 200 {
		t.Fatalf("%d", rec.Code)
	}
	for k, v := range map[string]string{"Content-Length": "1000", "Content-Type": "video/mp4", "Accept-Ranges": "bytes"} {
		if rec.Header().Get(k) != v {
			t.Errorf("%s %q, want %q", k, rec.Header().Get(k), v)
		}
	}
	if n := len(src.seen()); n != 0 {
		t.Errorf("%d source requests", n)
	}
	if ents, _ := os.ReadDir(dataDir); len(ents) != 0 {
		t.Errorf("HEAD made %d entries in DATA_DIR", len(ents))
	}
}

func TestRangeOnlyFirst(t *testing.T) {
	quietLog(t)
	data := fill(1000)
	s, _, id, src := seedOne(t, data)
	var specs []string
	for i := range 200 {
		specs = append(specs, fmt.Sprintf("%d-%d", 2*i, 2*i))
	}
	rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes="+strings.Join(specs, ",")))
	if rec.Code != 206 || rec.Header().Get("Content-Range") != "bytes 0-0/1000" || !bytes.Equal(rec.Body.Bytes(), data[:1]) {
		t.Fatalf("%d %q, %d bytes", rec.Code, rec.Header().Get("Content-Range"), rec.Body.Len())
	}
	if seen := src.seen(); !slices.Equal(seen, []string{"bytes=0-0"}) {
		t.Fatalf("source saw %q", seen)
	}
}

func TestExactRanges(t *testing.T) {
	quietLog(t)
	data := fill(1 << 20)
	for _, c := range []struct {
		rng, want  string
		start, end int
	}{
		{"bytes=0-0", "bytes=0-0", 0, 0},
		{"bytes=-5", "bytes=1048571-1048575", 1048571, 1048575},
		{"bytes=100-262243", "bytes=100-262243", 100, 262243}, // exactMax bytes
	} {
		t.Run(c.rng, func(t *testing.T) {
			s, dataDir, id, src := seedOne(t, data)
			rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", c.rng))
			if rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), data[c.start:c.end+1]) {
				t.Fatalf("%d, %d bytes", rec.Code, rec.Body.Len())
			}
			if seen := src.seen(); !slices.Equal(seen, []string{c.want}) {
				t.Fatalf("source saw %q, want %q", seen, c.want)
			}
			// No link dir and no orphan .touch in any shard. GetDir may make
			// the first shard, as the seeder's does, to look for a chunk on
			// disk.
			if ents, _ := filepath.Glob(filepath.Join(dataDir, "*", "*")); len(ents) != 0 {
				t.Fatalf("an exact read made %q", ents)
			}
		})
	}
}

// An If-Range that is not our ETag drops the Range: the whole file is
// served, and the source is asked for the chunk, not for the range.
func TestIfRange(t *testing.T) {
	quietLog(t)
	data := fill(1000)
	for _, c := range []struct {
		name, ifRange string
		code          int
		want          []string
	}{
		{"other", `"other"`, 200, []string{"bytes=0-999"}},
		{"ours", "", 206, []string{"bytes=0-0"}}, // "" is replaced by our ETag
	} {
		t.Run(c.name, func(t *testing.T) {
			s, _, id, src := seedOne(t, data)
			r := linkReq(http.MethodGet, id, "b.mp4", "bytes=0-0")
			if c.ifRange == "" {
				c.ifRange = serve(s, linkReq(http.MethodHead, id, "b.mp4", "")).Header().Get("Etag")
			}
			r.Header.Set("If-Range", c.ifRange)
			rec := serve(s, r)
			if rec.Code != c.code || !bytes.Equal(rec.Body.Bytes(), data[:rec.Body.Len()]) {
				t.Fatalf("%d, %d bytes", rec.Code, rec.Body.Len())
			}
			if seen := src.seen(); !slices.Equal(seen, c.want) {
				t.Fatalf("source saw %q, want %q", seen, c.want)
			}
		})
	}
}

func TestUnsatisfiable(t *testing.T) {
	quietLog(t)
	s, _, id, src := seedOne(t, fill(1000))
	if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=1000-")); rec.Code != 416 {
		t.Fatalf("%d", rec.Code)
	}
	if n := len(src.seen()); n != 0 {
		t.Fatalf("%d source requests", n)
	}
}

// chunkRanges is the Range of each request of chunkSize bytes: a chunk's,
// not an exact read's or the tail of fp.
func chunkRanges(seen []string) []string {
	var out []string
	for _, r := range seen {
		var start, end int64
		if _, err := fmt.Sscanf(r, "bytes=%d-%d", &start, &end); err == nil && end-start+1 == chunkSize {
			out = append(out, r)
		}
	}
	return out
}

// Streaming through temp files, with the cache off: nothing stays on disk.
func TestOpenRangeStreams(t *testing.T) {
	quietLog(t)
	data := fill(12 << 20)
	s, dataDir, id, src := seedOne(t, data)
	s.cache = cacheOff(t)
	rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=1000-"))
	if rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), data[1000:]) {
		t.Fatalf("%d, %d bytes", rec.Code, rec.Body.Len())
	}
	want := []string{"bytes=0-4194303", "bytes=4194304-8388607", "bytes=8388608-12582911"}
	if seen := chunkRanges(src.seen()); !slices.Equal(seen, want) {
		t.Fatalf("source saw %q", seen)
	}
	dir, err := GetDir(filepath.Join(dataDir, testShards), id)
	if err != nil {
		t.Fatal(err)
	}
	if ents, err := os.ReadDir(filepath.Join(dir, "link")); err != nil || len(ents) != 0 {
		t.Fatalf("%s/link: %d entries, %v", dir, len(ents), err)
	}
	if _, err := os.Stat(dir + ".touch"); err != nil {
		t.Fatal(err)
	}
}

func TestSourceFailureCodes(t *testing.T) {
	quietLog(t)
	for _, c := range []struct {
		name  string
		org   http.Handler
		deny  string
		code  int
		class string
		retry string
	}{
		{name: "404", org: statusSource(404), code: 404, class: "gone"},
		{name: "403", org: statusSource(403), code: 404, class: "denied"},
		{name: "500", org: statusSource(500), code: 424, class: "unreachable", retry: "30"},
		{name: "200", org: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("ETag", srcETag)
			_, _ = w.Write(fill(1000))
		}), code: 404, class: "no_range"},
		{name: "302 to a denied host", org: redirectTo("http://cdn.example.net/b.mp4"), deny: "example.net",
			code: 424, class: "off", retry: "30"},
	} {
		// bytes=0-0 is read exactly, bytes=0- and no Range by chunks.
		for _, rng := range []string{"bytes=0-0", "bytes=0-", ""} {
			t.Run(c.name+" "+rng, func(t *testing.T) {
				id, desc := mkMP4(t, fill(1000))
				s, _, _ := newTestSeeder(t, map[string]http.Handler{
					"files.example.org:80": c.org, "cdn.example.net:80": &mediaSource{content: fill(1000)},
				}, map[string][]byte{id: desc})
				s.src.deny = denyFile(t, c.deny)
				rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", rng))
				if rec.Code != c.code || rec.Header().Get("X-Link-Error") != c.class || rec.Header().Get("Retry-After") != c.retry {
					t.Fatalf("%d %q %q, want %d %q %q", rec.Code, rec.Header().Get("X-Link-Error"),
						rec.Header().Get("Retry-After"), c.code, c.class, c.retry)
				}
			})
		}
	}
}

func TestCDNMove(t *testing.T) {
	quietLog(t)
	data := fill(1000)
	id, desc := mkMP4(t, data)
	s, _, _ := newTestSeeder(t, map[string]http.Handler{
		"files.example.org:80": redirectTo("http://cdn.example.net/b.mp4"), "cdn.example.net:80": &mediaSource{content: data},
	}, map[string][]byte{id: desc})
	rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-"))
	if rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("%d, %d bytes", rec.Code, rec.Body.Len())
	}
}

// cutInChunk1 is a source that stops 1000 bytes into chunk 1: abort drops
// the connection, else the body ends cleanly, short (no Content-Length).
func cutInChunk1(data []byte, abort bool) http.Handler {
	full := &mediaSource{content: data}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Range"), "bytes="+strconv.Itoa(chunkSize)+"-") {
			full.ServeHTTP(w, r)
			return
		}
		w.Header().Set("ETag", srcETag)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", chunkSize, len(data)-1, len(data)))
		if abort {
			w.Header().Set("Content-Length", strconv.Itoa(len(data)-chunkSize))
		}
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(data[chunkSize : chunkSize+1000])
		w.(http.Flusher).Flush()
		if abort {
			panic(http.ErrAbortHandler)
		}
	})
}

func TestMidStreamCut(t *testing.T) {
	quietLog(t)
	data := fill(6 << 20)
	id, desc := mkMP4(t, data)
	for _, abort := range []bool{true, false} {
		t.Run(fmt.Sprintf("abort=%v", abort), func(t *testing.T) {
			hook := logtest.NewGlobal()
			defer hook.Reset()
			s, dataDir, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": cutInChunk1(data, abort)},
				map[string][]byte{id: desc})
			s.cache = cacheOff(t) // chunk 0 stays off the disk: no file at all is left
			srv := httptest.NewServer(s)
			defer srv.Close()
			req, _ := http.NewRequest(http.MethodGet, srv.URL+"/"+id+"/b.mp4", nil)
			req.Header.Set("X-Info-Hash", id)
			req.Header.Set("Range", "bytes=0-")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != 206 {
				t.Fatalf("%d", resp.StatusCode)
			}
			body, err := io.ReadAll(resp.Body)
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("read %d bytes, %v; want io.ErrUnexpectedEOF", len(body), err)
			}
			if !bytes.Equal(body, data[:len(body)]) {
				t.Fatal("body differs from the content")
			}
			if files := linkFiles(t, dataDir); len(files) != 0 {
				t.Fatalf("files %q", files)
			}
			cuts := 0
			for _, e := range hook.AllEntries() {
				if e.Message == "link chunk cut" {
					cuts++
				}
			}
			if cuts != 1 {
				t.Fatalf("%d lines of a cut chunk, want 1", cuts)
			}
		})
	}
}

// A chunk download cut partway takes no new readers while an earlier one
// still holds it: THP's resume bytes=N- starts a fresh download instead of
// getting 206 with no bytes.
func TestFailedChunkNotJoined(t *testing.T) {
	quietLog(t)
	hook := logtest.NewGlobal()
	defer hook.Reset()
	data := fill(100000)
	id, desc := mkMP4(t, data)
	full := &mediaSource{content: data}
	var calls atomic.Int64
	src := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) > 1 {
			full.ServeHTTP(w, r)
			return
		}
		w.Header().Set("ETag", srcETag)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(data)-1, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(data[:1000])
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	})
	s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, map[string][]byte{id: desc})
	slow := &stuckWriter{h: http.Header{}, writing: make(chan struct{}), unblock: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.ServeHTTP(slow, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-"))
	}()
	defer func() { close(slow.unblock); <-done }()
	<-slow.writing // the slow reader holds chunk 0
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if slices.ContainsFunc(hook.AllEntries(), func(e *logrus.Entry) bool { return e.Message == "link chunk cut" }) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("chunk 0 was not cut")
		}
	}
	rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=1000-"))
	if rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), data[1000:]) || calls.Load() != 2 {
		t.Fatalf("%d, %d bytes, source calls %d; want 206, %d bytes, 2", rec.Code, rec.Body.Len(), calls.Load(), len(data)-1000)
	}
}

// goneWriter is a client that has left: every write fails.
type goneWriter struct{ h http.Header }

func (w *goneWriter) Header() http.Header       { return w.h }
func (w *goneWriter) WriteHeader(int)           {}
func (w *goneWriter) Write([]byte) (int, error) { return 0, errors.New("client gone") }

// The last reader to leave a chunk cancels its download and its temp file
// goes. The file is longer than the chunk: chunk 0 is ready once fp's head
// is in, and its tail is a request of its own.
func TestLastReaderCancels(t *testing.T) {
	quietLog(t)
	data := fill(chunkSize + 1000)
	id, desc := mkMP4(t, data)
	cancelled := make(chan struct{})
	full := &mediaSource{content: data}
	src := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != fmt.Sprintf("bytes=0-%d", chunkSize-1) {
			full.ServeHTTP(w, r)
			return
		}
		w.Header().Set("ETag", srcETag)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", chunkSize-1, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(chunkSize))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(data[:100000])
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(cancelled)
	})
	s, dataDir, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, map[string][]byte{id: desc})
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.ServeHTTP(&goneWriter{h: http.Header{}}, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-"))
	}()
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("the download went on after its last reader left")
	}
	<-done
	if files := linkFiles(t, dataDir); len(files) != 0 {
		t.Fatalf("files %q", files)
	}
}

// The cleaner drops the dir while a read waits for its .lock: the read makes
// the dir again and is served.
func TestDirGoneWhileLocking(t *testing.T) {
	quietLog(t)
	data := fill(1000)
	s, dataDir, id, _ := seedOne(t, data)
	dir, err := GetDir(filepath.Join(dataDir, testShards), id)
	if err != nil {
		t.Fatal(err)
	}
	if err := prepareDir(dir); err != nil {
		t.Fatal(err)
	}
	lock, err := os.Open(filepath.Join(dir, ".lock"))
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	res := make(chan *httptest.ResponseRecorder)
	go func() { res <- serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-")) }()
	time.Sleep(200 * time.Millisecond) // the read has opened .lock and waits for it
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(dir + ".touch")
	_ = lock.Close()
	if rec := <-res; rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("%d, %d bytes", rec.Code, rec.Body.Len())
	}
}

// A write to the chunk's temp file that fails (a full or failing disk) is
// this pod's failure: 500 with one Error line, not the source's unreachable.
// Chunk 1 writes its first byte before its 206 goes out.
func TestLocalWriteFails(t *testing.T) {
	quietLog(t)
	data := fill(6 << 20)
	for _, rng := range []string{"bytes=0-", "bytes=4194304-"} {
		t.Run(rng, func(t *testing.T) {
			hook := logtest.NewGlobal()
			defer hook.Reset()
			s, dataDir, id, _ := seedOne(t, data)
			before := series(t, prometheus.DefaultGatherer)
			writeFile = func(*os.File, []byte) (int, error) { return 0, syscall.ENOSPC }
			rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", rng))
			writeFile = (*os.File).Write
			if rec.Code != 500 || rec.Header().Get("X-Link-Error") != "" {
				t.Fatalf("%d %q, want 500 without X-Link-Error", rec.Code, rec.Header().Get("X-Link-Error"))
			}
			if d := delta(t, before); d["link_seeder_requests_total{outcome=error}"] != 1 || d["link_seeder_requests_total{outcome=ok}"] != 0 {
				t.Fatalf("requests_total moved %v, want error +1", d)
			}
			var errs, warns []string
			for _, e := range hook.AllEntries() {
				switch e.Level {
				case logrus.ErrorLevel:
					errs = append(errs, e.Message)
				case logrus.WarnLevel:
					warns = append(warns, e.Message)
				}
			}
			if !slices.Equal(errs, []string{"failed to write a link chunk"}) || len(warns) != 0 {
				t.Fatalf("Error lines %q, Warn lines %q; want one Error line", errs, warns)
			}
			if files := linkFiles(t, dataDir); len(files) != 0 {
				t.Fatalf("files %q", files)
			}
		})
	}
}
