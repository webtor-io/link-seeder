package services

import (
	"context"
	"errors"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	log "github.com/sirupsen/logrus"
	"github.com/urfave/cli"
)

// lsID is a link ID: 40 hex, of the links class.
const lsID = "a71016d62482" + "0123456789abcdef0123456789ab"

// Copied from torrent-web-seeder 8715643 server/services/upload_test.go:93-160.
//
// cleanerDrop is the cleaner's drop (torrent-web-seeder-cleaner 0965d3f,
// services/cleaner.go:146-170) without the eviction gate: .lock opened
// O_RDONLY|O_CREATE and taken LOCK_EX|LOCK_NB (busy: false), the dir removed,
// then its .touch.
func cleanerDrop(t *testing.T, dir string) bool {
	t.Helper()
	lock, err := os.OpenFile(filepath.Join(dir, ".lock"), os.O_RDONLY|os.O_CREATE, 0o644)
	if err == nil {
		defer lock.Close()
		if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); errors.Is(err, syscall.EWOULDBLOCK) {
			return false
		} else if err != nil {
			t.Fatal(err)
		}
		if err := os.RemoveAll(dir); err != nil {
			t.Fatal(err)
		}
	} else if !os.IsNotExist(err) { // not there: only the .touch is left
		t.Fatal(err)
	}
	if err := os.RemoveAll(dir + ".touch"); err != nil {
		t.Fatal(err)
	}
	return true
}

// serve runs r through h and cancels r's context once the handler returns,
// as net/http does: that ends the response's watchStall.
func serve(h http.Handler, r *http.Request) *httptest.ResponseRecorder {
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r.WithContext(ctx))
	return rec
}

// ageTouch sets <dir>.touch's mtime to an hour ago, truncated to the second,
// and returns it.
func ageTouch(t *testing.T, dir string) time.Time {
	t.Helper()
	past := time.Now().Add(-time.Hour).Truncate(time.Second)
	if err := os.Chtimes(dir+".touch", past, past); err != nil {
		t.Fatal(err)
	}
	return past
}

// stuckWriter is a client that stopped reading: Write blocks until unblocked.
// Copied from torrent-web-seeder 8715643 server/services/dir_lock_test.go:89-.
type stuckWriter struct {
	h       http.Header
	once    sync.Once
	writing chan struct{}
	unblock chan struct{}
}

func (w *stuckWriter) Header() http.Header { return w.h }
func (w *stuckWriter) WriteHeader(int)     {}
func (w *stuckWriter) Write([]byte) (int, error) {
	w.once.Do(func() { close(w.writing) })
	<-w.unblock
	return 0, errors.New("client gone")
}

// testContext is a cli.Context over DATA_DIR dir.
func testContext(t *testing.T, dir string) *cli.Context {
	t.Helper()
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.String(DataDirFlag, dir, "")
	fs.Duration(StreamStallTimeoutFlag, time.Second, "")
	return cli.NewContext(nil, fs, nil)
}

// testTouchMap is a TouchMap over dir (copied from private_http_test.go:15-).
func testTouchMap(t *testing.T, dir string) *TouchMap {
	t.Helper()
	return NewTouchMap(testContext(t, dir))
}

// noStoreSeeder is a seeder without a store (TORRENT_STORE_SERVICE_HOST not
// set) over DATA_DIR data.
func noStoreSeeder(t *testing.T) (s *LinkSeeder, data string) {
	t.Helper()
	data = t.TempDir()
	s, err := NewLinkSeeder(testContext(t, data), testTouchMap(t, data), nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return s, data
}

// quietLog keeps the log out of the test's output until the test ends.
func quietLog(t *testing.T) {
	t.Helper()
	std := log.StandardLogger()
	out := std.Out
	std.SetOutput(io.Discard)
	t.Cleanup(func() { std.SetOutput(out) })
}
