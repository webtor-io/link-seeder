package services

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/pkg/errors"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestQueries: the seeder without a store (TORRENT_STORE_SERVICE_HOST not
// set) answers every read 424 off and touches nothing.
func TestQueries(t *testing.T) {
	quietLog(t)
	for _, c := range []struct {
		name, target string
		code         int
		ctype, body  string
		linkErr      string
	}{
		{"warmup", "/" + lsID + "/b.mp4?warmup", 200, "text/event-stream", "", ""},
		{"done", "/" + lsID + "/b.mp4?done", 404, "", "", ""},
		{"read", "/" + lsID + "/b.mp4", 424, "", "", "off"},
		{"read by header", "/b.mp4", 424, "", "", "off"},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, data := noStoreSeeder(t)
			r := httptest.NewRequest(http.MethodGet, c.target, nil)
			r.Header.Set("X-Info-Hash", lsID)
			rec := serve(s, r)
			if rec.Code != c.code {
				t.Fatalf("%d, want %d", rec.Code, c.code)
			}
			if c.ctype != "" && rec.Header().Get("Content-Type") != c.ctype {
				t.Errorf("Content-Type %q", rec.Header().Get("Content-Type"))
			}
			if c.body != "" || c.code == 200 {
				if rec.Body.String() != c.body {
					t.Errorf("body %q", rec.Body.String())
				}
			}
			if rec.Header().Get("X-Link-Error") != c.linkErr {
				t.Errorf("X-Link-Error %q", rec.Header().Get("X-Link-Error"))
			}
			if c.code == 424 && rec.Header().Get("Retry-After") != "30" {
				t.Errorf("Retry-After %q", rec.Header().Get("Retry-After"))
			}
			if ents, _ := os.ReadDir(data); len(ents) != 0 {
				t.Errorf("a request made %d entries in DATA_DIR", len(ents))
			}
		})
	}
}

// hostDenied is the refusal torrent-store gives a link of a host in
// LINK_DENY_HOSTS; domain other than torrent-store makes it a plain refusal.
func hostDenied(domain string) error {
	st, err := status.New(codes.PermissionDenied, "links of this host are turned off").
		WithDetails(&errdetails.ErrorInfo{Domain: domain, Reason: "host_denied"})
	if err != nil {
		panic(err)
	}
	return st.Err()
}

func TestVerdictCodes(t *testing.T) {
	quietLog(t)
	data := fill(1000)
	id, desc := mkMP4(t, data)
	_, other := mkLink(t, "http://files.example.org/other.mp4", "b.mp4", "video/mp4", data, srcETag, "")
	rows := []struct {
		name       string
		err        error  // of the pull, wrapped as TorrentStore's client does
		desc       []byte // of the pull when err is nil
		noStore    bool
		code       int
		class, ra  string
		unimplLogs int
	}{
		{name: "NotFound", err: status.Error(codes.NotFound, "no link"), code: 404},
		{name: "PermissionDenied", err: status.Error(codes.PermissionDenied, "banned"), code: 404, class: "blocked"},
		{name: "host_denied", err: hostDenied("torrent-store"), code: 424, class: "off", ra: "30"},
		{name: "host_denied of another domain", err: hostDenied("example.org"), code: 404, class: "blocked"},
		{name: "Unimplemented", err: status.Error(codes.Unimplemented, "unknown method PullLink"), code: 424, class: "off", ra: "30", unimplLogs: 1},
		{name: "Unavailable", err: status.Error(codes.Unavailable, "store down"), code: 424, class: "verdict", ra: "30"},
		{name: "DeadlineExceeded", err: status.Error(codes.DeadlineExceeded, "slow"), code: 424, class: "verdict", ra: "30"},
		{name: "Unknown (abuse-store down)", err: status.Error(codes.Unknown, "abuse-store"), code: 424, class: "verdict", ra: "30"},
		{name: "InvalidArgument (the store's own Verify)", err: status.Error(codes.InvalidArgument, "descriptor"), code: 404, class: "refused"},
		{name: "descriptor of another src", desc: other, code: 404, class: "refused"},
		{name: `"v":2`, desc: bytes.Replace(desc, []byte(`"v":1`), []byte(`"v":2`), 1), code: 424, class: "off", ra: "30"},
		{name: "k of a later build", desc: bytes.Replace(desc, []byte(`"k":"direct"`), []byte(`"k":"next"`), 1), code: 424, class: "off", ra: "30"},
		{name: "lsm == nil", noStore: true, code: 424, class: "off", ra: "30"},
	}
	for _, c := range rows {
		t.Run(c.name, func(t *testing.T) {
			hook := logtest.NewGlobal()
			defer hook.Reset()
			src := &mediaSource{content: data}
			s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": src}, nil)
			s.lsm.pull = func(context.Context, string) ([]byte, error) {
				if c.err != nil {
					return nil, errors.Wrap(c.err, "failed to pull link from the torrent store")
				}
				return c.desc, nil
			}
			if c.noStore {
				s.lsm = nil
			}
			for range 2 {
				rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-0"))
				if rec.Code != c.code || rec.Header().Get("X-Link-Error") != c.class || rec.Header().Get("Retry-After") != c.ra {
					t.Fatalf("%d %q %q, want %d %q %q", rec.Code, rec.Header().Get("X-Link-Error"),
						rec.Header().Get("Retry-After"), c.code, c.class, c.ra)
				}
			}
			logs := 0
			for _, e := range hook.AllEntries() {
				if e.Message == "torrent-store has no PullLink, links are off" {
					logs++
				}
			}
			if logs != c.unimplLogs {
				t.Errorf("%d lines of a store without PullLink, want %d", logs, c.unimplLogs)
			}
			if n := len(src.seen()); n != 0 {
				t.Errorf("%d source requests", n)
			}
		})
	}
}

func TestNotLinkClass(t *testing.T) {
	quietLog(t)
	id, desc := mkMP4(t, fill(1000))
	s, _, pulls := newTestSeeder(t, nil, map[string][]byte{id: desc})
	torrent := linkReq(http.MethodGet, "0123456789abcdef0123456789abcdef01234567", "b.mp4", "")
	hop := linkReq(http.MethodGet, id, "b.mp4", "")
	hop.Header.Set(hopHeader, "1")
	statsReq := func(id string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/?stats=true", nil)
		r.Header.Set("X-Info-Hash", id)
		return r
	}
	statsHop := statsReq(id)
	statsHop.Header.Set(hopHeader, "1")
	for name, r := range map[string]*http.Request{"torrent ID": torrent, "hop": hop,
		"stats of a torrent ID": statsReq("0123456789abcdef0123456789abcdef01234567"), "stats with hop": statsHop} {
		if rec := serve(s, r); rec.Code != 404 || rec.Header().Get("X-Link-Error") != "refused" {
			t.Errorf("%s: %d %q", name, rec.Code, rec.Header().Get("X-Link-Error"))
		}
	}
	if pulls.Load() != 0 {
		t.Errorf("%d pulls", pulls.Load())
	}
}

func TestQueriesNoVerdict(t *testing.T) {
	quietLog(t)
	s, _, pulls := newTestSeeder(t, nil, nil)
	for q, code := range map[string]int{"warmup": 200, "done": 404} {
		r := httptest.NewRequest(http.MethodGet, "/"+lsID+"/b.mp4?"+q, nil)
		r.Header.Set("X-Info-Hash", lsID)
		rec := serve(s, r)
		if rec.Code != code {
			t.Errorf("?%s: %d, want %d", q, rec.Code, code)
		}
	}
	if rec := serve(s, linkReq(http.MethodPost, lsID, "b.mp4", "")); rec.Code != 405 {
		t.Errorf("POST: %d, want 405", rec.Code)
	}
	if pulls.Load() != 0 {
		t.Errorf("%d pulls", pulls.Load())
	}
}

func TestPathIsNameAsDecoded(t *testing.T) {
	quietLog(t)
	const name = "Мой файл 100%.mp4"
	data := fill(1000)
	id, desc := mkLink(t, srcURL, name, "video/mp4", data, srcETag, "")
	s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": &mediaSource{content: data}},
		map[string][]byte{id: desc})
	byPath := httptest.NewRequest(http.MethodGet, "/"+id+"/%D0%9C%D0%BE%D0%B9%20%D1%84%D0%B0%D0%B9%D0%BB%20100%25.mp4", nil)
	byPath.Header.Set("Range", "bytes=0-0")
	byHeader := func(path string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.URL = &url.URL{Path: path} // THP sends the decoded path
		r.Header.Set("X-Info-Hash", id)
		r.Header.Set("Range", "bytes=0-0")
		return r
	}
	for _, c := range []struct {
		name string
		r    *http.Request
		code int
	}{
		{"escaped path", byPath, 206},
		{"decoded path", byHeader("/" + name), 206},
		{"other name", byHeader("/other.mp4"), 404},
		{"root", byHeader("/"), 404},
	} {
		rec := serve(s, c.r)
		if rec.Code != c.code || rec.Header().Get("X-Link-Error") != "" {
			t.Errorf("%s: %d %q, want %d", c.name, rec.Code, rec.Header().Get("X-Link-Error"), c.code)
		}
	}
}

func TestBusyPerID(t *testing.T) {
	quietLog(t)
	data := fill(1000)
	a, descA := mkMP4(t, data)
	b, descB := mkLink(t, "http://files.example.org/c.mp4", "c.mp4", "video/mp4", data, srcETag, "")
	s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": &mediaSource{content: data}},
		map[string][]byte{a: descA, b: descB})
	s.busyPerID = 2
	var stuck []*stuckWriter
	done := make(chan struct{})
	for range 2 {
		w := &stuckWriter{h: http.Header{}, writing: make(chan struct{}), unblock: make(chan struct{})}
		stuck = append(stuck, w)
		go func() {
			defer func() { done <- struct{}{} }()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			s.ServeHTTP(w, linkReq(http.MethodGet, a, "b.mp4", "bytes=0-9").WithContext(ctx))
		}()
		<-w.writing
	}
	rec := serve(s, linkReq(http.MethodGet, a, "b.mp4", "bytes=0-9"))
	if rec.Code != 503 || rec.Header().Get("X-Seeder-Reason") != "busy" {
		t.Fatalf("third: %d %q", rec.Code, rec.Header().Get("X-Seeder-Reason"))
	}
	if rec := serve(s, linkReq(http.MethodGet, b, "c.mp4", "bytes=0-9")); rec.Code != 206 {
		t.Fatalf("another ID: %d", rec.Code)
	}
	for _, w := range stuck {
		close(w.unblock)
		<-done
	}
	if rec := serve(s, linkReq(http.MethodGet, a, "b.mp4", "bytes=0-9")); rec.Code != 206 {
		t.Fatalf("after release: %d", rec.Code)
	}
}

// The log of a refusal names the ID, not the path: a name may come from the
// address.
func TestRefusalLogHasNoPath(t *testing.T) {
	quietLog(t)
	hook := logtest.NewGlobal()
	defer hook.Reset()
	s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": statusSource(404)}, nil)
	id, desc := mkMP4(t, fill(1000))
	s.lsm.pull = func(context.Context, string) ([]byte, error) { return desc, nil }
	if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-0")); rec.Code != 404 {
		t.Fatalf("%d", rec.Code)
	}
	var found bool
	for _, e := range hook.AllEntries() {
		if line := e.Message + fmt.Sprint(e.Data); strings.Contains(line, "b.mp4") {
			t.Errorf("log carries the name: %s %v", e.Message, e.Data)
		}
		if e.Data["id"] == id && e.Data["class"] == classGone && e.Data["status"] == 404 {
			found = true
		}
	}
	if !found {
		t.Error("no refusal line with id, class and status")
	}
}
