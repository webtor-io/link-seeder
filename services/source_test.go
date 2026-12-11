package services

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/urfave/cli"
	"github.com/webtor-io/torrent-store/links"
)

const (
	srcURL  = "http://files.example.org/a/b.mp4"
	srcETag = `"5f3a"`
)

var (
	srcMTime = time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	srcData  = func() []byte {
		b := make([]byte, 1000)
		for i := range b {
			b[i] = byte(i % 251)
		}
		return b
	}()
)

// rangeSource is a source: http.ServeContent over srcData under etag and
// mtime. ignore drops If-Match and If-Unmodified-Since first: a source that
// does not judge them. seen records the headers of each request.
type rangeSource struct {
	etag   string
	mtime  time.Time
	ignore bool

	mu   sync.Mutex
	seen []http.Header
}

func (s *rangeSource) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.seen = append(s.seen, r.Header.Clone())
	s.mu.Unlock()
	if s.ignore {
		r.Header.Del("If-Match")
		r.Header.Del("If-Unmodified-Since")
	}
	if s.etag != "" {
		w.Header().Set("ETag", s.etag)
	}
	http.ServeContent(w, r, "", s.mtime, bytes.NewReader(srcData))
}

func (s *rangeSource) requests() []http.Header {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seen
}

func goodSource() *rangeSource { return &rangeSource{etag: srcETag, mtime: srcMTime} }

func statusSource(code int) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(code) })
}

func redirectTo(loc string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if loc != "" {
			w.Header().Set("Location", loc)
		}
		w.WriteHeader(http.StatusFound)
	})
}

// partial answers 206 with Content-Range cr under srcETag, whatever was asked.
func partial(cr string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("ETag", srcETag)
		w.Header().Set("Content-Range", cr)
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(srcData[:10])
	})
}

// redirects answers n redirects (/r/1 … /r/n) before s.
func redirects(n int, s http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		k := 0
		if rest, ok := strings.CutPrefix(r.URL.Path, "/r/"); ok {
			k, _ = strconv.Atoi(rest)
		}
		if k < n {
			w.Header().Set("Location", "/r/"+strconv.Itoa(k+1))
			w.WriteHeader(http.StatusFound)
			return
		}
		s.ServeHTTP(w, r)
	})
}

type fetchRow struct {
	name     string
	src      source       // zero: srcURL, 1000 bytes, srcETag
	org, cdn http.Handler // files.example.org:80, cdn.example.net:80; nil: no route
	deny     string       // LINK_DENY_HOSTS; "": no file
	own      []string
	timeout  time.Duration // of the fetch; 0: 5s
	want     string
	check    func(t *testing.T, resp *http.Response, dialed []string)
}

func fetchRows() []fetchRow {
	ok := goodSource()
	noETag := &rangeSource{etag: `W/"5f3a"`, mtime: srcMTime}
	byMTime := source{URL: srcURL, Size: 1000, MTime: srcMTime.Format(http.TimeFormat)}
	notDialed := func(addr string) func(*testing.T, *http.Response, []string) {
		return func(t *testing.T, _ *http.Response, dialed []string) {
			for _, a := range dialed {
				if a == addr {
					t.Errorf("dialed %s", addr)
				}
			}
		}
	}
	rows := []fetchRow{
		{name: "ok", org: ok, want: "", check: func(t *testing.T, resp *http.Response, _ []string) {
			if b, err := io.ReadAll(resp.Body); err != nil || !bytes.Equal(b, srcData[10:20]) {
				t.Errorf("body %v, %v", b, err)
			}
			h := ok.requests()[0]
			for k, v := range map[string]string{
				"Range": "bytes=10-19", "User-Agent": sourceUA, hopHeader: "1",
				"If-Match": srcETag, "If-Unmodified-Since": "",
			} {
				if h.Get(k) != v {
					t.Errorf("%s %q, want %q", k, h.Get(k), v)
				}
			}
		}},
		{name: "no strong etag", src: byMTime, org: noETag, want: "", check: func(t *testing.T, _ *http.Response, _ []string) {
			h := noETag.requests()[0]
			if h.Get("If-Unmodified-Since") != byMTime.MTime || h.Get("If-Match") != "" {
				t.Errorf("If-Unmodified-Since %q, If-Match %q", h.Get("If-Unmodified-Since"), h.Get("If-Match"))
			}
		}},
		{name: "200 whole", org: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("ETag", srcETag)
			_, _ = w.Write(srcData)
		}), want: classNoRange},
		{name: "wrong start", org: partial("bytes 0-9/1000"), want: classNoRange},
		{name: "wrong end", org: partial("bytes 10-18/1000"), want: classNoRange},
		{name: "no content-range", org: partial(""), want: classNoRange},
		{name: "other total", org: partial("bytes 10-19/1001"), want: classChanged},
		{name: "other etag", org: &rangeSource{etag: `"other"`, mtime: srcMTime}, want: classChanged},
		{name: "weak etag", org: &rangeSource{etag: `W/"5f3a"`, mtime: srcMTime}, want: classChanged},
		{name: "other etag, If-Match ignored", org: &rangeSource{etag: `"other"`, mtime: srcMTime, ignore: true}, want: classChanged},
		{name: "other mtime, If-Unmodified-Since ignored", src: byMTime,
			org: &rangeSource{mtime: srcMTime.Add(time.Hour), ignore: true}, want: classChanged},
		{name: "no route", want: classUnreachable},
		{name: "headers after the deadline", timeout: 200 * time.Millisecond, want: classUnreachable,
			org: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				select {
				case <-r.Context().Done():
				case <-time.After(10 * time.Second):
				}
			})},
		{name: "CDN move", org: redirectTo("http://cdn.example.net/b.mp4"), cdn: goodSource(), want: ""},
		{name: "redirect to a port", org: redirectTo("http://192.0.2.1:10250/x"), want: classRefused,
			check: notDialed("192.0.2.1:10250")},
		{name: "redirect with userinfo", org: redirectTo("http://u:p@cdn.example.net/b.mp4"), cdn: goodSource(),
			want: classRefused, check: notDialed("cdn.example.net:80")},
		{name: "redirect to ftp", org: redirectTo("ftp://cdn.example.net/"), want: classRefused},
		{name: "redirect to magnet", org: redirectTo("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567"), want: classRefused},
		{name: "redirect without location", org: redirectTo(""), want: classRefused},
		{name: "5 redirects", org: redirects(5, goodSource()), want: ""},
		{name: "6 redirects", org: redirects(6, goodSource()), want: classRefused},
		{name: "redirect to own host", org: redirectTo("http://a.thp.test/x"), own: []string{"thp.test"}, want: classRefused,
			check: notDialed("a.thp.test:80")},
		{name: "redirect to a denied host", org: redirectTo("http://cdn.example.net/b.mp4"), cdn: goodSource(),
			deny: "example.net", want: classOff, check: notDialed("cdn.example.net:80")},
		{name: "source denied", org: goodSource(), deny: "example.org", want: classOff, check: notDialed("files.example.org:80")},
	}
	for _, c := range []struct {
		code int
		want string
	}{
		{412, classChanged}, {416, classChanged}, {404, classGone}, {410, classGone},
		{401, classDenied}, {403, classDenied}, {400, classDenied}, {429, classBusy},
		{500, classUnreachable}, {503, classUnreachable},
	} {
		rows = append(rows, fetchRow{name: strconv.Itoa(c.code), org: statusSource(c.code), want: c.want})
	}
	return rows
}

// routedDial dials host:port through routes to the address of a test server;
// dialed gets every address asked for.
func routedDial(routes map[string]string, dialed *[]string, mu *sync.Mutex) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		mu.Lock()
		*dialed = append(*dialed, addr)
		mu.Unlock()
		to, ok := routes[addr]
		if !ok {
			return nil, errors.New("no route")
		}
		return (&net.Dialer{}).DialContext(ctx, network, to)
	}
}

func denyFile(t *testing.T, hosts string) *links.DenyFile {
	t.Helper()
	if hosts == "" {
		return nil
	}
	path := filepath.Join(t.TempDir(), "LINK_DENY_HOSTS")
	if err := os.WriteFile(path, []byte(hosts), 0o644); err != nil {
		t.Fatal(err)
	}
	return links.NewDenyFile(path, nil)
}

// runFetch serves r.org and r.cdn on their host's port 80, and over TLS on
// its port 443.
func runFetch(t *testing.T, r fetchRow) (*http.Response, string, []string) {
	t.Helper()
	routes := map[string]string{}
	var roots *x509.CertPool
	for host, h := range map[string]http.Handler{"files.example.org": r.org, "cdn.example.net": r.cdn} {
		if h != nil {
			srv, tlsSrv := httptest.NewServer(h), httptest.NewTLSServer(h)
			t.Cleanup(srv.Close)
			t.Cleanup(tlsSrv.Close)
			routes[host+":80"], routes[host+":443"] = srv.Listener.Addr().String(), tlsSrv.Listener.Addr().String()
			roots = tlsSrv.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
		}
	}
	var dialed []string
	var mu sync.Mutex
	c := newSourceClient(denyFile(t, r.deny), r.own, false, routedDial(routes, &dialed, &mu))
	// Every test server has one certificate, of example.com, not of the routed hosts.
	c.http.Transport.(*http.Transport).TLSClientConfig = &tls.Config{RootCAs: roots, ServerName: "example.com"}
	timeout := r.timeout
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	t.Cleanup(cancel)
	src := r.src
	if src.URL == "" {
		src = source{URL: srcURL, Size: 1000, ETag: srcETag}
	}
	resp, class := c.fetch(ctx, "chunk", src, 10, 19)
	if resp != nil {
		t.Cleanup(func() { _ = resp.Body.Close() })
	}
	mu.Lock()
	defer mu.Unlock()
	return resp, class, append([]string(nil), dialed...)
}

func TestFetch(t *testing.T) {
	quietLog(t)
	for _, r := range fetchRows() {
		t.Run(r.name, func(t *testing.T) {
			resp, class, dialed := runFetch(t, r)
			if class != r.want {
				t.Fatalf("class %q, want %q", class, r.want)
			}
			if (resp != nil) != (class == "") {
				t.Fatalf("response %v with class %q", resp != nil, class)
			}
			if resp != nil && resp.StatusCode != http.StatusPartialContent {
				t.Fatalf("status %d", resp.StatusCode)
			}
			if r.check != nil {
				r.check(t, resp, dialed)
			}
		})
	}
}

// srcTLS is srcURL over https, where a locator's cookie may go (ruling R2).
const srcTLS = "https://files.example.org/a/b.mp4"

func TestFetchLocator(t *testing.T) {
	quietLog(t)
	const clipUA = "Webtor/1 clips (+https://webtor.io)" // not sourceUA, so a request that drops it is seen
	loc := &locator{url: srcTLS, host: "Files.Example.ORG", cookie: "sess=s3cret",
		header: http.Header{"User-Agent": {clipUA}, "Referer": {clipPage}}}
	src := source{URL: srcTLS, Size: 1000, ETag: srcETag, Loc: loc}
	first := func(s *swapSource) http.Header { s.mu.Lock(); defer s.mu.Unlock(); return s.reqs[0] }
	t.Run("the locator's host", func(t *testing.T) {
		org := goodSource()
		if _, class, _ := runFetch(t, fetchRow{src: src, org: org}); class != "" {
			t.Fatal(class)
		}
		h := org.requests()[0]
		for k, v := range map[string]string{"Cookie": "sess=s3cret", "Referer": clipPage,
			"User-Agent": clipUA, "Range": "bytes=10-19", "If-Match": srcETag, hopHeader: "1"} {
			if h.Get(k) != v {
				t.Errorf("%s %q, want %q", k, h.Get(k), v)
			}
		}
	})
	t.Run("a redirect onto another host", func(t *testing.T) { // Review Focus 4
		org, cdn := &swapSource{h: redirectTo("https://cdn.example.net/b.mp4")}, goodSource()
		if _, class, _ := runFetch(t, fetchRow{src: src, org: org, cdn: cdn}); class != "" {
			t.Fatal(class)
		}
		if first(org).Get("Cookie") != "sess=s3cret" {
			t.Fatal("no cookie on the locator's own host")
		}
		if h := cdn.requests()[0]; h.Get("Cookie") != "" || h.Get("Referer") != clipPage || h.Get("User-Agent") != clipUA {
			t.Fatalf("hop onto cdn.example.net: %v", h)
		}
	})
	t.Run("no User-Agent of its own", func(t *testing.T) {
		bare := *loc
		bare.header = http.Header{"Referer": {clipPage}}
		org := goodSource()
		runFetch(t, fetchRow{src: source{URL: srcTLS, Size: 1000, ETag: srcETag, Loc: &bare}, org: org})
		if ua := org.requests()[0].Get("User-Agent"); ua != sourceUA {
			t.Fatalf("User-Agent %q", ua)
		}
	})
	// Ruling R2: a cookie never goes over http. The hop it would go on is
	// denied before it is dialed, so the reader locates again once.
	plain := *loc
	plain.url = srcURL
	for name, r := range map[string]fetchRow{
		"a locator over http":              {src: source{URL: srcURL, Size: 1000, ETag: srcETag, Loc: &plain}, org: goodSource()},
		"a redirect onto http of its host": {src: src, org: redirectTo("http://files.example.org/b.mp4")},
	} {
		t.Run(name, func(t *testing.T) {
			_, class, dialed := runFetch(t, r)
			if class != classDenied || slices.Contains(dialed, "files.example.org:80") {
				t.Fatalf("class %q, dialed %v; want %q, files.example.org:80 not dialed", class, dialed, classDenied)
			}
		})
	}
}

func TestHopSiteSpellings(t *testing.T) {
	quietLog(t)
	for _, r := range []fetchRow{
		{name: "deny entry with a trailing dot", org: redirectTo("http://cdn.example.net./b.mp4"), deny: "Example.NET.", want: classOff},
		{name: "location in upper case", org: redirectTo("HTTP://CDN.EXAMPLE.NET/b.mp4"), deny: "example.net", want: classOff},
		{name: "own host with a trailing dot", org: redirectTo("http://a.thp.test./x"), own: []string{"THP.test."}, want: classRefused},
	} {
		t.Run(r.name, func(t *testing.T) {
			if _, class, _ := runFetch(t, r); class != r.want {
				t.Fatalf("class %q, want %q", class, r.want)
			}
		})
	}
}

func TestFetchLogsNoAddress(t *testing.T) {
	quietLog(t)
	hook := logtest.NewGlobal()
	defer hook.Reset()
	for _, r := range fetchRows() {
		t.Run(r.name, func(t *testing.T) {
			hook.Reset()
			_, _, _ = runFetch(t, r)
			refusals := 0
			for _, e := range hook.AllEntries() {
				line := e.Message + fmt.Sprint(e.Data)
				for _, secret := range []string{"/a/b.mp4", "u:p", "/x"} {
					if strings.Contains(line, secret) {
						t.Errorf("log line carries %q: %s", secret, line)
					}
				}
				if class, ok := e.Data["class"]; ok {
					refusals++
					if class != r.want {
						t.Errorf("logged class %v, want %q", class, r.want)
					}
					// The site, never the host: a subdomain may be the
					// user's (a bucket, a tenant of a hosting platform).
					if _, ok := e.Data["source"]; !ok {
						t.Errorf("refusal without source: %s", line)
					}
					if _, ok := e.Data["host"]; ok {
						t.Errorf("refusal logs the host: %s", line)
					}
					if _, ok := e.Data["status"]; !ok {
						t.Errorf("refusal without status: %s", line)
					}
				}
			}
			if want := map[bool]int{true: 0, false: 1}[r.want == ""]; refusals != want {
				t.Errorf("%d refusal lines, want %d", refusals, want)
			}
		})
	}
}

// TestDefaultDialerRefuses: the client of the process (no dial given) judges
// the address it connects to. Port 80 passes checkHop, loopback does not pass
// sourceControl; without Control this would be unreachable. A clip's locator
// goes through the same client.
func TestDefaultDialerRefuses(t *testing.T) {
	quietLog(t)
	c := newSourceClient(nil, nil, false, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, src := range []source{
		{URL: "http://127.0.0.1/x", Size: 1000, ETag: srcETag},
		{URL: "http://127.0.0.1/x", Size: 1000, ETag: srcETag, Loc: &locator{url: "http://127.0.0.1/x", host: "127.0.0.1"}},
	} {
		resp, class := c.fetch(ctx, "chunk", src, 0, 9)
		if resp != nil {
			_ = resp.Body.Close()
		}
		if class != classRefused {
			t.Fatalf("locator %v: class %q, want %q", src.Loc != nil, class, classRefused)
		}
	}
}

func TestSourceControl(t *testing.T) {
	quietLog(t)
	for _, c := range []struct {
		allowPrivate bool
		ok, refused  []string
	}{
		{false,
			[]string{"192.0.2.1:80", "192.0.2.1:443", "[2001:db8::1]:443"},
			[]string{"192.0.2.1:10250", "127.0.0.1:80", "[::1]:443", "10.0.0.1:443", "169.254.169.254:80",
				"[::ffff:10.0.0.1]:80", "100.64.0.1:80", "[fd00::1]:443", "0.0.0.0:80", "not an address"}},
		{true,
			[]string{"10.0.0.1:443", "172.16.0.1:80", "[fd00::1]:443", "192.0.2.1:80"},
			[]string{"127.0.0.1:80", "169.254.169.254:80", "[fe80::1]:80", "10.0.0.1:8080", "100.64.0.1:80",
				"[64:ff9b::a00:1]:80"}}, // NAT64 of 10.0.0.1: judged as private, not on the private network
	} {
		control := sourceControl(c.allowPrivate)
		for _, a := range c.ok {
			if err := control("tcp4", a, nil); err != nil {
				t.Errorf("allowPrivate=%v %s: %v", c.allowPrivate, a, err)
			}
		}
		for _, a := range c.refused {
			if err := control("tcp4", a, nil); !errors.Is(err, errSourceAddress) {
				t.Errorf("allowPrivate=%v %s: %v, want errSourceAddress", c.allowPrivate, a, err)
			}
		}
	}

	hook := logtest.NewGlobal()
	defer hook.Reset()
	deny := sourceControl(false)
	_ = deny("tcp4", "10.0.0.1:443", nil)
	_ = deny("tcp4", "10.0.0.2:443", nil)
	_ = deny("tcp4", "127.0.0.1:80", nil)
	_ = sourceControl(true)("tcp4", "127.0.0.1:80", nil)
	var lines []string
	for _, e := range hook.AllEntries() {
		lines = append(lines, e.Message+fmt.Sprint(e.Data))
	}
	if len(lines) != 1 || !strings.Contains(lines[0], "LINK_SOURCES_ALLOW_PRIVATE") || strings.Contains(lines[0], "10.0.0.") {
		t.Fatalf("lines %q, want one naming LINK_SOURCES_ALLOW_PRIVATE without the address", lines)
	}
}

func TestStartLines(t *testing.T) {
	run := func(t *testing.T) (*sourceClient, []string) {
		t.Helper()
		hook := logtest.NewGlobal()
		defer hook.Reset()
		var src *sourceClient
		app := cli.NewApp()
		app.Flags = RegisterCacheFlags(RegisterSourceFlags(nil))
		app.Action = func(c *cli.Context) error {
			src = NewSourceClient(c)
			NewCacheSwitch(c)
			return nil
		}
		if err := app.Run([]string{"link-seeder"}); err != nil {
			t.Fatal(err)
		}
		var lines []string
		for _, e := range hook.AllEntries() {
			lines = append(lines, e.Message)
		}
		return src, lines
	}
	unset := func(t *testing.T, keys ...string) {
		for _, k := range keys {
			t.Setenv(k, "")
			_ = os.Unsetenv(k)
		}
	}
	t.Run("unset", func(t *testing.T) {
		quietLog(t)
		unset(t, "LINK_DENY_HOSTS_FILE", "LINK_CACHE_FILE", "LINK_OWN_HOSTS", "LINK_SOURCES_ALLOW_PRIVATE")
		_, lines := run(t)
		want := []string{
			"link deny hosts: off, LINK_DENY_HOSTS_FILE is not set",
			"link cache switch: off, LINK_CACHE_FILE is not set (the cache is on)",
		}
		if fmt.Sprint(lines) != fmt.Sprint(want) {
			t.Fatalf("lines %q, want %q", lines, want)
		}
	})
	t.Run("set", func(t *testing.T) {
		quietLog(t)
		t.Setenv("LINK_DENY_HOSTS_FILE", "/etc/webtor/links/LINK_DENY_HOSTS")
		t.Setenv("LINK_CACHE_FILE", "/etc/webtor/links/cache")
		t.Setenv("LINK_OWN_HOSTS", "webtor.example.lan, thp.test")
		src, lines := run(t)
		want := []string{
			"link deny hosts: /etc/webtor/links/LINK_DENY_HOSTS, re-read every 30s",
			"link cache switch: /etc/webtor/links/cache, re-read every 30s",
		}
		if fmt.Sprint(lines) != fmt.Sprint(want) {
			t.Fatalf("lines %q, want %q", lines, want)
		}
		for _, raw := range []string{"http://a.example.lan/x", "http://thp.test/x"} {
			u, _ := url.Parse(raw)
			if class := src.checkHop(u); class != classRefused {
				t.Errorf("%s: %q, want own host refused", raw, class)
			}
		}
	})
}

func TestStatusOf(t *testing.T) {
	for class, want := range map[string]int{
		classOff: 424, classUnreachable: 424, classBusy: 424, classVerdict: 424,
		classGone: 404, classDenied: 404, classChanged: 404, classNoRange: 404, classRefused: 404, classBlocked: 404,
	} {
		if got := statusOf(class); got != want {
			t.Errorf("statusOf(%q) = %d, want %d", class, got, want)
		}
	}
}

// A read whose client left is not a source failure: no Warn line, no
// unreachable count. A deadline is one.
func TestFetchClientGone(t *testing.T) {
	quietLog(t)
	hook := logtest.NewGlobal()
	defer hook.Reset()
	arrived := make(chan struct{}, 2)
	mute := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		<-r.Context().Done()
	})
	srv := httptest.NewServer(mute)
	defer srv.Close()
	var dialed []string
	var mu sync.Mutex
	c := newSourceClient(nil, nil, false, routedDial(map[string]string{"files.example.org:80": srv.Listener.Addr().String()}, &dialed, &mu))
	src := source{URL: srcURL, Size: int64(len(srcData)), ETag: srcETag}
	for _, gone := range []bool{true, false} {
		hook.Reset()
		before := series(t, prometheus.DefaultGatherer)
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		go func() {
			<-arrived
			if gone {
				cancel()
			}
		}()
		_, class := c.fetch(ctx, "exact", src, 0, 0)
		cancel()
		warns := 0
		for _, e := range hook.AllEntries() {
			if e.Message == "refused a link source read" {
				warns++
			}
		}
		unreachable := delta(t, before)["link_seeder_upstream_requests_total{kind=exact,outcome=unreachable}"]
		if class != classUnreachable || gone && (warns != 0 || unreachable != 0) || !gone && (warns != 1 || unreachable != 1) {
			t.Fatalf("client gone %v: class %q, %d Warn lines, unreachable +%v", gone, class, warns, unreachable)
		}
	}
}

// A refused read logs the site the source is on: the registrable domain of
// its host (eTLD+1 by the ICANN section of the public suffix list), a hosting
// platform's suffix rather than its tenant, "ip" for an address, "" for none.
// The same as rest-api's link refusal line (services/links.go linkSource).
func TestSourceDomain(t *testing.T) {
	for host, want := range map[string]string{
		"files.example.org":                  "example.org",
		"Files.Example.ORG.":                 "example.org",
		"files.example.org:8443":             "example.org",
		"alice.github.io":                    "github.io",
		"bucket-1a2b.s3.de.io.cloud.ovh.net": "ovh.net",
		"cdn.example.co.uk":                  "example.co.uk",
		"10.0.0.1":                           "ip",
		"10.0.0.1:80":                        "ip",
		"[2001:db8::1]:443":                  "ip",
		"127.1":                              "ip",
		"localhost":                          "",
		"co.uk":                              "",
		"":                                   "",
	} {
		if got := sourceDomain(host); got != want {
			t.Errorf("sourceDomain(%q) = %q, want %q", host, got, want)
		}
	}
}
