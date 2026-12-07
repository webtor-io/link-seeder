package services

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	lrp "github.com/webtor-io/link-resolver/proto"
	"github.com/webtor-io/torrent-store/links"
)

// posterThumb is the post's picture Locate gives with clipCDN.
const posterThumb = "https://img.example.net/t/abc123.jpg?sig=th0mb"

// Signatures as http.DetectContentType reads them.
const (
	jpegSig = "\xFF\xD8\xFF\xE0"
	pngSig  = "\x89PNG\r\n\x1a\n"
	webpSig = "RIFF\x00\x00\x00\x00WEBPVP8 "
)

// picture is n bytes that start with sig.
func picture(sig string, n int) []byte {
	return append([]byte(sig), fill(n-len(sig))...)
}

func posterReply(thumb string) *lrp.LocateReply {
	return &lrp.LocateReply{Result: &lrp.LocateReply_Locator{Locator: &lrp.Locator{
		Url: clipCDN, Headers: clipHeaders, Cookie: clipCookie, Thumb: thumb}}}
}

// seedPoster is seedClip whose Locate gives posterThumb, served by img.
func seedPoster(t *testing.T, img http.Handler) *clipSeed {
	t.Helper()
	c := seedClip(t, fill(1000), srcETag, "")
	c.img.set(img)
	c.res.set(posterReply(posterThumb), nil)
	return c
}

func posterReq(method, id string) *http.Request {
	return linkReq(method, id, "poster.jpg", "")
}

// partialBody answers 206 with Content-Range cr and body, whatever was asked.
func partialBody(cr string, body []byte) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Range", cr)
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(body)
	})
}

// fullBody answers 200 with body, whatever was asked: with its
// Content-Length if cl, else chunked once past the server's buffer.
func fullBody(body []byte, cl bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if cl {
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	})
}

// A picture is taken whole, of any version, up to end+1 bytes; a 200 of a
// server that ignores Range too, unless it says it is larger.
func TestJudgeWhole(t *testing.T) {
	src := source{URL: posterThumb, Whole: true}
	header := func(cr string) http.Header {
		return http.Header{"Content-Range": {cr}, "ETag": {`"other"`}, "Last-Modified": {srcMTime.Format(http.TimeFormat)}}
	}
	for _, c := range []struct {
		name, cr string
		code     int
		cl       int64 // -1: no Content-Length
		want     string
	}{
		{"whole", "bytes 0-6833/6834", 206, 6834, ""},
		{"1 MiB", "bytes 0-1048575/1048576", 206, 1048576, ""},
		{"its first MiB", "bytes 0-1048575/2000000", 206, 1048576, classNoRange},
		{"more than asked", "bytes 0-1048576/1048577", 206, 1048577, classNoRange},
		{"a part", "bytes 0-99/500", 206, 100, classNoRange},
		{"not from 0", "bytes 1-6833/6834", 206, 6833, classNoRange},
		{"unknown total", "bytes 0-6833/*", 206, 6834, classNoRange},
		{"200", "", 200, 6834, ""},
		{"200 of 1 MiB", "", 200, 1048576, ""},
		{"200 larger than asked", "", 200, 2000000, classNoRange},
		{"200 of no length", "", 200, -1, ""},
	} {
		resp := &http.Response{StatusCode: c.code, ContentLength: c.cl, Header: header(c.cr)}
		if got := judge(resp, src, 0, 1<<20-1); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
	// A file's 200 is never its range, even all of it under its validator.
	resp := &http.Response{StatusCode: 200, ContentLength: 1 << 20, Header: header("")}
	file := source{URL: posterThumb, Size: 1 << 20, ETag: `"other"`}
	if got := judge(resp, file, 0, 1<<20-1); got != classNoRange {
		t.Errorf("a file's 200: %q, want %q", got, classNoRange)
	}
}

func TestPoster(t *testing.T) {
	quietLog(t)
	for _, c := range []struct {
		name, sig, typ string
		ignoreRange    bool // the picture's server answers 200 with all of it
	}{
		{"jpeg", jpegSig, "image/jpeg", false}, {"png", pngSig, "image/png", false}, {"webp", webpSig, "image/webp", false},
		{"Range ignored", jpegSig, "image/jpeg", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			img := picture(c.sig, 6834)
			cdn := cdnSource(`"v1"`, srcMTime, img)
			if c.ignoreRange {
				cdn = fullBody(img, true)
			}
			s := seedPoster(t, cdn)
			rec := serve(s.s, posterReq(http.MethodGet, s.id))
			if rec.Code != 200 || !bytes.Equal(rec.Body.Bytes(), img) {
				t.Fatalf("%d, %d bytes", rec.Code, rec.Body.Len())
			}
			for k, v := range map[string]string{"Content-Type": c.typ, "X-Content-Type-Options": "nosniff",
				"Cache-Control": "no-store", "Content-Length": "6834", "X-Link-Error": ""} {
				if rec.Header().Get(k) != v {
					t.Errorf("%s %q, want %q", k, rec.Header().Get(k), v)
				}
			}
			s.img.mu.Lock()
			h := s.img.reqs[0]
			s.img.mu.Unlock()
			// None of the locator's headers, no cookie, no validator.
			for k, v := range map[string]string{"Range": "bytes=0-1048575", "User-Agent": sourceUA, "Cookie": "",
				"Referer": "", "If-Match": "", "If-Unmodified-Since": "", hopHeader: "1"} {
				if h.Get(k) != v {
					t.Errorf("request %s %q, want %q", k, h.Get(k), v)
				}
			}
			rec = serve(s.s, posterReq(http.MethodHead, s.id))
			if rec.Code != 200 || rec.Body.Len() != 0 || rec.Header().Get("Content-Type") != c.typ ||
				rec.Header().Get("Content-Length") != "6834" {
				t.Fatalf("HEAD %d, %d bytes, %q", rec.Code, rec.Body.Len(), rec.Header().Get("Content-Type"))
			}
		})
	}
	for _, c := range []struct {
		name         string
		reply        *lrp.LocateReply
		img          http.Handler // nil: never asked
		code         int
		class, retry string
	}{
		{"not a picture", posterReply(posterThumb), cdnSource("", srcMTime, []byte("<html><script>x</script></html>")), 404, classRefused, ""},
		{"no thumb", posterReply(""), nil, 404, "", ""},
		{"404", posterReply(posterThumb), statusSource(404), 404, classGone, ""},
		{"403", posterReply(posterThumb), statusSource(403), 404, classDenied, ""},
		{"503", posterReply(posterThumb), statusSource(503), 424, classUnreachable, "30"},
		{"200 of 1 MiB and a byte, no length", posterReply(posterThumb), fullBody(picture(jpegSig, posterMax+1), false), 404, classNoRange, ""},
		{"429", posterReply(posterThumb), statusSource(429), 424, classBusy, "30"},
		{"Locate busy", refusalReply("rate_limited"), nil, 424, classBusy, "900"},
		{"Locate gone", refusalReply("unavailable"), nil, 404, classGone, ""},
		{"Locate refused", refusalReply("local"), nil, 404, classRefused, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := seedPoster(t, c.img)
			if c.img == nil {
				s.img.set(cdnSource("", srcMTime, picture(jpegSig, 1000)))
			}
			s.res.set(c.reply, nil)
			for range 2 {
				rec := serve(s.s, posterReq(http.MethodGet, s.id))
				if rec.Code != c.code || rec.Header().Get("X-Link-Error") != c.class || rec.Header().Get("Retry-After") != c.retry ||
					rec.Header().Get("Content-Type") == "image/jpeg" {
					t.Fatalf("%d %q %q, want %d %q %q", rec.Code, rec.Header().Get("X-Link-Error"),
						rec.Header().Get("Retry-After"), c.code, c.class, c.retry)
				}
			}
			n := 0
			if c.img != nil {
				n = 1
			}
			// One read a locator; a refusal of the picture neither locates again nor drops the locator.
			if len(s.img.ranges()) != n || s.res.n() != 1 || (c.reply.GetLocator() != nil) != (s.s.peekLocator(s.id) != nil) {
				t.Fatalf("%d picture requests, %d Locates, locator kept %v", len(s.img.ranges()), s.res.n(), s.s.peekLocator(s.id) != nil)
			}
		})
	}
}

func TestPosterCachedOnLocator(t *testing.T) {
	quietLog(t)
	img := picture(jpegSig, 1000)
	s := seedPoster(t, cdnSource("", srcMTime, img))
	clk := testClock(s.s)
	before := series(t, prometheus.DefaultGatherer)
	for range 2 {
		if rec := serve(s.s, posterReq(http.MethodGet, s.id)); rec.Code != 200 {
			t.Fatal(rec.Code)
		}
	}
	if len(s.img.ranges()) != 1 || s.res.n() != 1 || delta(t, before)["link_seeder_upstream_requests_total{kind=poster,outcome=ok}"] != 1 {
		t.Fatalf("%d picture requests, %d Locates, %v", len(s.img.ranges()), s.res.n(), delta(t, before))
	}
	// The clip's bytes go through the same locator.
	if rec := serve(s.s, linkReq(http.MethodGet, s.id, "b.mp4", "bytes=0-0")); rec.Code != 206 || s.res.n() != 1 {
		t.Fatalf("%d, %d Locates", rec.Code, s.res.n())
	}
	clk.Add(int64(locatorTTL))
	s.img.set(statusSource(503))
	for range 2 {
		if rec := serve(s.s, posterReq(http.MethodGet, s.id)); rec.Code != 424 {
			t.Fatal(rec.Code)
		}
	}
	if len(s.img.ranges()) != 2 || s.res.n() != 2 {
		t.Fatalf("a new locator: %d picture requests, %d Locates", len(s.img.ranges()), s.res.n())
	}
	clk.Add(int64(locatorTTL))
	s.img.set(cdnSource("", srcMTime, img))
	if rec := serve(s.s, posterReq(http.MethodGet, s.id)); rec.Code != 200 || len(s.img.ranges()) != 3 || s.res.n() != 3 {
		t.Fatalf("%d, %d picture requests, %d Locates", rec.Code, len(s.img.ranges()), s.res.n())
	}
}

// A reader who leaves mid-read does not leave its refusal on the locator.
func TestPosterReaderLeaves(t *testing.T) {
	quietLog(t)
	img := picture(jpegSig, 1000)
	entered, hold := make(chan struct{}), make(chan struct{})
	s := seedPoster(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-hold
		cdnSource("", srcMTime, img).ServeHTTP(w, r)
	}))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int)
	go func() { done <- serve(s.s, posterReq(http.MethodGet, s.id).WithContext(ctx)).Code }()
	<-entered
	cancel()
	close(hold)
	<-done
	if rec := serve(s.s, posterReq(http.MethodGet, s.id)); rec.Code != 200 || len(s.img.ranges()) != 1 {
		t.Fatalf("%d, %d picture requests", rec.Code, len(s.img.ranges()))
	}
}

// Review Focus 1: every hop of the picture is judged, over https only.
func TestPosterRedirectRefused(t *testing.T) {
	quietLog(t)
	img := picture(jpegSig, 1000)
	for _, c := range []struct {
		name  string
		h     http.Handler
		code  int
		never string // a host:port not connected to
	}{
		{"onto https", redirects(1, cdnSource("", srcMTime, img)), 200, ""},
		{"onto http", redirectTo("http://img.example.net/t.jpg"), 404, "img.example.net:80"},
		{"onto a private address", redirectTo("https://10.0.0.1/t.jpg"), 404, "10.0.0.1:443"},
		{"onto our host", redirectTo("https://a.thp.test/t.jpg"), 404, "a.thp.test:443"},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := seedPoster(t, c.h)
			s.s.src.own[links.Site("thp.test")] = true
			// The process's dialer judges an address literal as sourceControl does at connect.
			tr := s.s.src.http.Transport.(*http.Transport)
			routed := tr.DialContext
			var mu sync.Mutex
			var connected []string
			tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
				if _, err := netip.ParseAddrPort(addr); err == nil {
					if err := sourceControl(false)(network, addr, nil); err != nil {
						return nil, err
					}
				}
				mu.Lock()
				connected = append(connected, addr)
				mu.Unlock()
				return routed(ctx, network, addr)
			}
			rec := serve(s.s, posterReq(http.MethodGet, s.id))
			want := map[int]string{200: "", 404: classRefused}[c.code]
			if rec.Code != c.code || rec.Header().Get("X-Link-Error") != want {
				t.Fatalf("%d %q, want %d %q", rec.Code, rec.Header().Get("X-Link-Error"), c.code, want)
			}
			mu.Lock()
			defer mu.Unlock()
			if c.never != "" && slices.Contains(connected, c.never) {
				t.Fatalf("connected to %s", c.never)
			}
		})
	}
}

// Review Focus 2.
func TestPosterTooBig(t *testing.T) {
	quietLog(t)
	big := picture(jpegSig, 1<<20+1)
	for _, c := range []struct {
		name string
		h    http.Handler
		code int
	}{
		{"1 MiB", cdnSource("", srcMTime, picture(jpegSig, 1<<20)), 200},
		{"1 MiB and a byte", cdnSource("", srcMTime, big), 404},
		{"all of it in a 206", partialBody("bytes 0-1048576/1048577", big), 404},
		{"more than its Content-Range", partialBody("bytes 0-9/10", big), 404},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := seedPoster(t, c.h)
			if rec := serve(s.s, posterReq(http.MethodGet, s.id)); rec.Code != c.code || rec.Code == 404 && rec.Body.Len() > 100 {
				t.Fatalf("%d, %d bytes, want %d", rec.Code, rec.Body.Len(), c.code)
			}
		})
	}
}

// Review Focus 3: the poster is a clip's alone. No link is named poster.jpg:
// links.Verify takes only a name that ends in its media type's extension, so
// a file's own path never reaches the poster.
func TestPosterPathOfDirectLink(t *testing.T) {
	quietLog(t)
	if links.Ext("image/jpeg") != "" {
		t.Fatal("a link may be a jpeg now: a file named poster.jpg has to be served as itself")
	}
	s, _, id, src := seedOne(t, fill(1000))
	res := &fakeResolver{reply: posterReply(posterThumb)}
	s.locate = res.locate
	if rec := serve(s, linkReq(http.MethodGet, id, "poster.jpg", "")); rec.Code != 404 || rec.Header().Get("X-Link-Error") != "" {
		t.Fatalf("poster.jpg of b.mp4: %d %q", rec.Code, rec.Header().Get("X-Link-Error"))
	}
	if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "")); rec.Code != 200 || !bytes.Equal(rec.Body.Bytes(), fill(1000)) {
		t.Fatalf("b.mp4: %d, %d bytes", rec.Code, rec.Body.Len())
	}
	if res.n() != 0 || len(src.seen()) != 1 {
		t.Fatalf("%d Locates, %d source requests", res.n(), len(src.seen()))
	}
}

func TestPosterLogsNoThumb(t *testing.T) {
	quietLog(t)
	hook := logtest.NewGlobal()
	defer hook.Reset()
	for i, h := range []http.Handler{
		cdnSource("", srcMTime, picture(jpegSig, 1000)),
		cdnSource("", srcMTime, []byte("<html></html>")),
		statusSource(403), statusSource(503),
		redirectTo("http://img.example.net/t/abc123.jpg?sig=th0mb"),
		partialBody("bytes 0-1048576/1048577", picture(jpegSig, 1<<20+1)),
	} {
		s := seedPoster(t, h)
		serve(s.s, posterReq(http.MethodGet, s.id))
		if len(s.img.ranges()) != 1 {
			t.Fatalf("handler %d: %d picture requests", i, len(s.img.ranges()))
		}
	}
	for _, e := range hook.AllEntries() {
		line := e.Message + fmt.Sprint(e.Data)
		for _, secret := range []string{"th0mb", "/t/", "abc123.jpg"} {
			if strings.Contains(line, secret) {
				t.Errorf("log line carries %q: %s", secret, line)
			}
		}
	}
}
