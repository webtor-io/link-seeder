package services

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/webtor-io/torrent-store/links"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// testShards is DATA_DIR of newTestSeeder under its dataDir: shards as in the
// pod (/webtor/data*), so a link dir is <dataDir>/data1/<id>.
const testShards = "data*"

// fill is n bytes of i % 251.
func fill(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i % 251)
	}
	return b
}

// mkLink is the descriptor rest-api stores for content at src, and its ID.
func mkLink(t *testing.T, src, name, typ string, content []byte, etag, mtime string) (id string, desc []byte) {
	t.Helper()
	return mkLinkAt(t, src, name, typ, bytes.NewReader(content), int64(len(content)), etag, mtime)
}

// mkLinkAt is mkLink of size bytes read from content.
func mkLinkAt(t *testing.T, src, name, typ string, content io.ReaderAt, size int64, etag, mtime string) (id string, desc []byte) {
	t.Helper()
	norm, err := links.Normalize(src)
	if err != nil {
		t.Fatal(err)
	}
	read := func(off, n int64) []byte {
		b := make([]byte, n)
		if got, err := content.ReadAt(b, off); int64(got) != n {
			t.Fatal(err)
		}
		return b
	}
	head := read(0, min(size, links.Edge))
	tailLen := min(links.Edge, size-int64(len(head)))
	tail := read(size-tailLen, tailLen)
	fp, err := links.ContentFP(size, head, tail)
	if err != nil {
		t.Fatal(err)
	}
	sk := links.SourceKey(norm)
	id = links.ID(sk, links.VersionKey(size, links.Validator(etag, mtime), typ))
	desc, err = links.Encode(&links.Descriptor{V: 1, K: links.KindDirect, SK: sk, Src: norm, Size: size,
		Type: typ, Name: name, ETag: etag, MTime: mtime, FP: fp})
	if err != nil {
		t.Fatal(err)
	}
	return id, desc
}

// mkMP4 is mkLink of b.mp4 at srcURL under srcETag.
func mkMP4(t *testing.T, content []byte) (string, []byte) {
	t.Helper()
	return mkLink(t, srcURL, "b.mp4", "video/mp4", content, srcETag, "")
}

// mediaSource is a source: http.ServeContent over content under srcETag and
// srcMTime; it records the Range of each request.
type mediaSource struct {
	content []byte

	mu     sync.Mutex
	ranges []string
}

func (m *mediaSource) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	m.ranges = append(m.ranges, r.Header.Get("Range"))
	m.mu.Unlock()
	w.Header().Set("ETag", srcETag)
	http.ServeContent(w, r, "", srcMTime, bytes.NewReader(m.content))
}

// seen is the Range of every request so far.
func (m *mediaSource) seen() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.ranges...)
}

// newTestSeeder is a seeder whose sources are routes (host:port → handler;
// a host:443 is served over TLS) and whose store holds descs (ID →
// descriptor; NotFound otherwise). pulls counts the store's PullLink calls.
func newTestSeeder(t *testing.T, routes map[string]http.Handler, descs map[string][]byte) (s *LinkSeeder, dataDir string, pulls *atomic.Int64) {
	t.Helper()
	dataDir = t.TempDir()
	// After the sources are closed, before dataDir goes: a download that
	// outlived its readers, and a stream's check of its source, are over.
	t.Cleanup(func() {
		if s != nil {
			waitFetches(t, s)
			s.checks.Wait()
		}
	})
	addrs := map[string]string{}
	var roots *x509.CertPool
	for host, h := range routes {
		newServer := httptest.NewServer
		if strings.HasSuffix(host, ":443") {
			newServer = httptest.NewTLSServer
		}
		srv := newServer(h)
		t.Cleanup(srv.Close)
		addrs[host] = srv.Listener.Addr().String()
		if srv.TLS != nil {
			roots = srv.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
		}
	}
	var dialed []string
	var mu sync.Mutex
	src := newSourceClient(nil, nil, false, routedDial(addrs, &dialed, &mu))
	if roots != nil {
		// Every test server has one certificate, of loopback, not of the routed hosts.
		src.http.Transport.(*http.Transport).TLSClientConfig = &tls.Config{RootCAs: roots, ServerName: "127.0.0.1"}
	}
	lsm := newLinkStoreMap(linkStoreTTL)
	pulls = new(atomic.Int64)
	lsm.pull = func(_ context.Context, id string) ([]byte, error) {
		pulls.Add(1)
		if d, ok := descs[id]; ok {
			return d, nil
		}
		return nil, status.Error(codes.NotFound, "no link")
	}
	c := testContext(t, filepath.Join(dataDir, testShards))
	s, err := NewLinkSeeder(c, NewTouchMap(c), lsm, src, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return s, dataDir, pulls
}

// seedOne is a seeder with one link of b.mp4 over content at
// files.example.org.
func seedOne(t *testing.T, content []byte) (s *LinkSeeder, dataDir, id string, src *mediaSource) {
	t.Helper()
	id, desc := mkMP4(t, content)
	src = &mediaSource{content: content}
	s, dataDir, _ = newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, map[string][]byte{id: desc})
	return s, dataDir, id, src
}

// linkReq is a THP request for the file name of link id: X-Info-Hash set,
// the path /<id>/<name> escaped as on the wire, Range rng unless "".
func linkReq(method, id, name, rng string) *http.Request {
	r := httptest.NewRequest(method, "/"+id+"/"+url.PathEscape(name), nil)
	r.Header.Set("X-Info-Hash", id)
	if rng != "" {
		r.Header.Set("Range", rng)
	}
	return r
}

// linkFiles is every file under <dataDir>/*/*/link.
func linkFiles(t *testing.T, dataDir string) []string {
	t.Helper()
	m, err := filepath.Glob(filepath.Join(dataDir, "*", "*", "link", "*"))
	if err != nil {
		t.Fatal(err)
	}
	return m
}
