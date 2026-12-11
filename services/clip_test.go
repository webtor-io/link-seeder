package services

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	lrp "github.com/webtor-io/link-resolver/proto"
	"github.com/webtor-io/torrent-store/links"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// clipPage is the post of the clip mkClip describes.
const clipPage = "https://video.example.org/p/abc123"

// Over https: a locator's cookie never goes over http (ruling R2).
const (
	clipCDN  = "https://cdn.example.net/v/abc123.mp4?sig=s3cret"
	clipCDN2 = "https://cdn2.example.net/v/abc123.mp4?sig=s3cret2"
)

const clipCookie = "sess=s3cret"

var clipHeaders = map[string]string{"User-Agent": "Webtor/1 (+https://webtor.io)", "Referer": clipPage}

// fakeResolver is link-resolver's Locate: it answers reply or err, records
// each request, signals entered as a call comes in and, while hold is set,
// keeps each call until hold is closed or its ctx is done. Fields under mu.
type fakeResolver struct {
	mu      sync.Mutex
	reply   *lrp.LocateReply
	err     error
	reqs    []*lrp.LocateRequest
	hold    chan struct{}
	entered chan struct{}
}

func (f *fakeResolver) locate(ctx context.Context, in *lrp.LocateRequest) (*lrp.LocateReply, error) {
	f.mu.Lock()
	f.reqs = append(f.reqs, in)
	reply, err, hold, entered := f.reply, f.err, f.hold, f.entered
	f.mu.Unlock()
	if entered != nil {
		select {
		case entered <- struct{}{}:
		case <-ctx.Done():
		}
	}
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	return reply, err
}

func (f *fakeResolver) set(reply *lrp.LocateReply, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reply, f.err = reply, err
}

// n is the calls so far.
func (f *fakeResolver) n() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.reqs)
}

func locatorReply(url string, headers map[string]string, cookie string) *lrp.LocateReply {
	return &lrp.LocateReply{Result: &lrp.LocateReply_Locator{Locator: &lrp.Locator{Url: url, Headers: headers, Cookie: cookie}}}
}

func refusalReply(class string) *lrp.LocateReply {
	return &lrp.LocateReply{Result: &lrp.LocateReply_Refusal{Refusal: &lrp.Refusal{Class: class}}}
}

// busyErr is link-resolver's own refusal (contract §1.4): RESOURCE_EXHAUSTED
// with its ErrorInfo of reason and retry_after.
func busyErr(reason, retryAfter string) error {
	st, err := status.New(codes.ResourceExhausted, reason).WithDetails(&errdetails.ErrorInfo{
		Domain: "link-resolver", Reason: reason, Metadata: map[string]string{"retry_after": retryAfter}})
	if err != nil {
		panic(err)
	}
	return st.Err()
}

// clipLink is the link of the clip example/abc123 in format http-720p: b.mp4
// (video/mp4), 1000 bytes under srcETag, of the post clipPage.
func clipLink() *link {
	return &link{ID: lsID, Name: "b.mp4", Type: "video/mp4", Host: "video.example.org",
		Src:  source{Size: 1000, ETag: srcETag},
		Clip: &clipRef{Plat: "example", Page: clipPage, Key: "abc123", Fmt: "http-720p"}}
}

// cdnSource is a CDN: http.ServeContent over content under mtime, with ETag
// etag unless "".
func cdnSource(etag string, mtime time.Time, content []byte) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if etag != "" {
			w.Header().Set("ETag", etag)
		}
		http.ServeContent(w, r, "", mtime, bytes.NewReader(content))
	})
}

// mkClip is the descriptor rest-api stores for the clip example/abc123 in
// format http-720p of content under etag and mtime, named b.mp4
// (video/mp4), and its ID; the test fails unless links.Verify takes it.
func mkClip(t *testing.T, content []byte, etag, mtime string) (id string, desc []byte) {
	t.Helper()
	size := int64(len(content))
	head := content[:min(size, links.Edge)]
	tail := content[size-min(links.Edge, size-int64(len(head))):]
	fp, err := links.ContentFP(size, head, tail)
	if err != nil {
		t.Fatal(err)
	}
	d := &links.Descriptor{V: 1, K: links.KindClip, SK: links.ClipKey("example", "abc123", 0), Plat: "example",
		Key: "abc123", Page: clipPage, Fmt: "http-720p", Size: size, Type: "video/mp4", Name: "b.mp4",
		ETag: etag, MTime: mtime, FP: fp}
	id = d.ID()
	if desc, err = links.Encode(d); err != nil {
		t.Fatal(err)
	}
	if err := links.Verify(id, d); err != nil {
		t.Fatal(err)
	}
	return id, desc
}

// clipSeed is a seeder with one clip and its world: cdn and cdn2
// (cdn.example.net, cdn2.example.net, over https) both serve data under the
// clip's validator; res locates it at clipCDN with clipHeaders and clipCookie.
// img (img.example.net, over https) answers 404 until a test sets it.
type clipSeed struct {
	s              *LinkSeeder
	dataDir        string
	id             string
	data           []byte
	descs          map[string][]byte // the store's: a test may swap the descriptor before the first read
	cdn, cdn2, img *swapSource
	res            *fakeResolver
}

func seedClip(t *testing.T, data []byte, etag, mtime string) *clipSeed {
	t.Helper()
	id, desc := mkClip(t, data, etag, mtime)
	c := &clipSeed{id: id, data: data, descs: map[string][]byte{id: desc},
		cdn:  &swapSource{h: cdnSource(etag, srcMTime, data)},
		cdn2: &swapSource{h: cdnSource(etag, srcMTime, data)},
		img:  &swapSource{h: statusSource(http.StatusNotFound)},
		res:  &fakeResolver{reply: locatorReply(clipCDN, clipHeaders, clipCookie)}}
	c.s, c.dataDir, _ = newTestSeeder(t, map[string]http.Handler{"cdn.example.net:443": c.cdn,
		"cdn2.example.net:443": c.cdn2, "img.example.net:443": c.img}, c.descs)
	c.s.locate = c.res.locate
	return c
}

func TestClipRead(t *testing.T) {
	quietLog(t)
	c := seedClip(t, fill(6<<20), srcETag, "")
	for _, target := range []string{"?warmup", "?done"} {
		r := httptest.NewRequest(http.MethodGet, "/"+c.id+"/b.mp4"+target, nil)
		r.Header.Set("X-Info-Hash", c.id)
		serve(c.s, r)
	}
	if rec := serve(c.s, linkReq(http.MethodHead, c.id, "b.mp4", "")); rec.Code != 200 || c.res.n() != 0 {
		t.Fatalf("HEAD %d, %d Locates: HEAD, ?warmup and ?done locate nothing", rec.Code, c.res.n())
	}
	readAll(t, c.s, c.id, c.data) // chunk 0 with fp's tail, chunk 1
	if c.res.n() != 1 {
		t.Fatalf("%d Locates for one read, want 1", c.res.n())
	}
	in := c.res.reqs[0]
	if fmt.Sprintln(in.GetPlat(), in.GetPage(), in.GetKey(), in.GetItem(), in.GetFmt()) != "example "+clipPage+" abc123 0 http-720p\n" {
		t.Fatalf("Locate %v", in)
	}
	c.cdn.mu.Lock()
	for _, h := range c.cdn.reqs {
		if h.Get("Cookie") != clipCookie || h.Get("Referer") != clipPage || h.Get("User-Agent") != "Webtor/1 (+https://webtor.io)" {
			t.Errorf("CDN request %v", h)
		}
	}
	c.cdn.mu.Unlock()
	if rec := serve(c.s, linkReq(http.MethodGet, c.id, "b.mp4", "bytes=0-0")); rec.Code != 206 || c.res.n() != 1 {
		t.Fatalf("exact read %d, %d Locates", rec.Code, c.res.n())
	}
	// A read that starts past chunk 0 checks fp's edges (head and tail) through the locator too.
	d := seedClip(t, fill(6<<20), srcETag, "")
	if rec := serve(d.s, linkReq(http.MethodGet, d.id, "b.mp4", "bytes=4194304-")); rec.Code != 206 ||
		!bytes.Equal(rec.Body.Bytes(), d.data[4<<20:]) || d.res.n() != 1 {
		t.Fatalf("from chunk 1: %d, %d bytes, %d Locates", rec.Code, rec.Body.Len(), d.res.n())
	}
}

func TestClipLocateCodes(t *testing.T) {
	quietLog(t)
	for _, c := range []struct {
		name         string
		reply        *lrp.LocateReply
		err          error
		code         int
		class, retry string
	}{
		{"unavailable", refusalReply("unavailable"), nil, 404, "gone", ""},
		{"no_format", refusalReply("no_format"), nil, 404, "changed", ""},
		{"local", refusalReply("local"), nil, 404, "refused", ""},
		{"refused", refusalReply("refused"), nil, 404, "denied", ""},
		{"signed", refusalReply("signed"), nil, 404, "refused", ""},
		{"off", refusalReply("off"), nil, 424, "off", "30"},
		{"timeout", refusalReply("timeout"), nil, 424, "unreachable", "30"},
		{"rate_limited", refusalReply("rate_limited"), nil, 424, "busy", "900"},
		{"platform_breaker", nil, busyErr("platform_breaker", "600"), 424, "busy", "600"},
		{"resolver down", nil, status.Error(codes.Unavailable, "down"), 424, "unreachable", "30"},
	} {
		for _, rng := range []string{"bytes=0-0", "bytes=0-"} {
			t.Run(c.name+" "+rng, func(t *testing.T) {
				s := seedClip(t, fill(1000), srcETag, "")
				s.res.set(c.reply, c.err)
				for range 2 {
					rec := serve(s.s, linkReq(http.MethodGet, s.id, "b.mp4", rng))
					if rec.Code != c.code || rec.Header().Get("X-Link-Error") != c.class || rec.Header().Get("Retry-After") != c.retry {
						t.Fatalf("%d %q %q, want %d %q %q", rec.Code, rec.Header().Get("X-Link-Error"), rec.Header().Get("Retry-After"), c.code, c.class, c.retry)
					}
				}
				if n := len(s.cdn.ranges()); n != 0 {
					t.Fatalf("%d CDN requests", n)
				}
				if s.res.n() != 1 { // ruling R20: the second read is within the refusal's hold
					t.Fatalf("%d Locates for two reads, want 1", s.res.n())
				}
			})
		}
	}
}

// Review Focus 2.
func TestClipLocatorRefresh(t *testing.T) {
	quietLog(t)
	warm := func(t *testing.T, size int) *clipSeed { // a locator in memory, its CDN then refusing it
		c := seedClip(t, fill(size), srcETag, "")
		if rec := serve(c.s, linkReq(http.MethodGet, c.id, "b.mp4", "bytes=0-0")); rec.Code != 206 {
			t.Fatal(rec.Code)
		}
		c.res.set(locatorReply(clipCDN2, clipHeaders, clipCookie), nil)
		return c
	}
	t.Run("an old locator refused, the next one serves", func(t *testing.T) {
		for _, code := range []int{403, 404, 410, 401} {
			c := warm(t, 6<<20)
			c.cdn.set(statusSource(code))
			readAll(t, c.s, c.id, c.data)
			if c.res.n() != 2 {
				t.Fatalf("%d: %d Locates, want 2", code, c.res.n())
			}
		}
	})
	t.Run("an unpinned clip: the check at an old locator refused, the next one serves", func(t *testing.T) {
		c := seedClip(t, fill(6<<20), "", srcMTime.Format(http.TimeFormat))
		c.cdn.set(statusSource(500))
		if rec := serve(c.s, linkReq(http.MethodGet, c.id, "b.mp4", "bytes=0-0")); rec.Code != 424 { // a locator, no match
			t.Fatal(rec.Code)
		}
		c.res.set(locatorReply(clipCDN2, clipHeaders, clipCookie), nil)
		c.cdn.set(statusSource(403))
		rec := serve(c.s, linkReq(http.MethodGet, c.id, "b.mp4", "bytes=4194304-"))
		if want := []string{"bytes=0-65535", "bytes=6225920-6291455", "bytes=4194304-6291455"}; rec.Code != 206 ||
			!bytes.Equal(rec.Body.Bytes(), c.data[4<<20:]) || c.res.n() != 2 || !slices.Equal(c.cdn2.ranges(), want) {
			t.Fatalf("%d %q, %d Locates, cdn2 %q", rec.Code, rec.Header().Get("X-Link-Error"), c.res.n(), c.cdn2.ranges())
		}
	})
	t.Run("the next one refused too", func(t *testing.T) {
		c := warm(t, 1000)
		c.cdn.set(statusSource(403))
		c.cdn2.set(statusSource(403))
		if rec := serve(c.s, linkReq(http.MethodGet, c.id, "b.mp4", "")); rec.Code != 404 || rec.Header().Get("X-Link-Error") != "denied" || c.res.n() != 2 {
			t.Fatalf("%d %q, %d Locates", rec.Code, rec.Header().Get("X-Link-Error"), c.res.n())
		}
	})
	t.Run("a locator just located is not located again", func(t *testing.T) {
		c := seedClip(t, fill(1000), srcETag, "")
		c.cdn.set(statusSource(403))
		if rec := serve(c.s, linkReq(http.MethodGet, c.id, "b.mp4", "")); rec.Code != 404 || c.res.n() != 1 {
			t.Fatalf("%d, %d Locates", rec.Code, c.res.n())
		}
	})
	t.Run("two readers, one refresh", func(t *testing.T) {
		c := warm(t, 1000)
		c.cdn.set(statusSource(403))
		c.res.mu.Lock()
		c.res.hold, c.res.entered = make(chan struct{}), make(chan struct{}, 4)
		c.res.mu.Unlock()
		release := sync.OnceFunc(func() { close(c.res.hold) })
		t.Cleanup(release)
		codes := make(chan int, 2)
		for _, rng := range []string{"bytes=0-0", "bytes=1-1"} {
			go func() { codes <- serve(c.s, linkReq(http.MethodGet, c.id, "b.mp4", rng)).Code }()
		}
		select {
		case <-c.res.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("no refresh: neither reader located again")
		}
		time.Sleep(100 * time.Millisecond * raceSlowdown)
		release()
		if a, b := <-codes, <-codes; a != 206 || b != 206 || c.res.n() != 2 {
			t.Fatalf("%d %d, %d Locates, want 206 206 and 2", a, b, c.res.n())
		}
	})
	t.Run("expiry between chunks", func(t *testing.T) {
		c := seedClip(t, fill(6<<20), srcETag, "")
		clk := testClock(c.s)
		if rec := serve(c.s, linkReq(http.MethodGet, c.id, "b.mp4", "bytes=0-4194303")); rec.Code != 206 || c.res.n() != 1 {
			t.Fatal(rec.Code)
		}
		clk.Add(int64(locatorTTL))
		c.res.set(locatorReply(clipCDN2, clipHeaders, clipCookie), nil)
		rec := serve(c.s, linkReq(http.MethodGet, c.id, "b.mp4", "bytes=4194304-"))
		if rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), c.data[4<<20:]) || c.res.n() != 2 ||
			!slices.Equal(c.cdn2.ranges(), []string{"bytes=4194304-6291455"}) {
			t.Fatalf("%d, %d Locates, cdn2 %q", rec.Code, c.res.n(), c.cdn2.ranges())
		}
	})
}

// onRange is h, which runs f first on the first request for rng.
func onRange(h http.Handler, rng string, f func()) http.Handler {
	var once sync.Once
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") == rng {
			once.Do(f)
		}
		h.ServeHTTP(w, r)
	})
}

// A clip no strong ETag pins has its edges checked at every locator its
// chunks come from, and a chunk comes from the locator checked: a locator
// replaced mid-read by one serving another encoding of the same length cuts
// the read before a byte of it goes out, and a resume is 404 changed; one
// serving the same bytes costs one more edge check; chunk 0's tail is read
// at chunk 0's locator. A clip pinned by its ETag is checked once per ID,
// whatever its locator.
func TestClipLocatorReplacedMidRead(t *testing.T) {
	quietLog(t)
	lm := srcMTime.Format(http.TimeFormat)
	data := fill(12 << 20)
	other := bytes.Clone(data) // another encoding of the same length
	for i := range other {
		other[i] ^= 0xff
	}
	tailOff := bytes.Clone(data) // the head and the middle of data, another tail
	for i := len(tailOff) - links.Edge; i < len(tailOff); i++ {
		tailOff[i] ^= 0xff
	}
	const head, tail = "bytes=0-65535", "bytes=12517376-12582911"
	const chunk0, chunk1, chunk2 = "bytes=0-4194303", "bytes=4194304-8388607", "bytes=8388608-12582911"
	for _, c := range []struct {
		name, etag, mtime string
		rng, at           string // the read, and the request during which the locator expires
		first, next       []byte // what the first locator serves, and the new one
		code, from, to    int    // the read's status, and it gets data[from:to]
		cdn, cdn2         []string
		mismatch          float64 // fp_mismatch_total{at=locator}
		resume            int     // the status of a resume at chunk 2
	}{
		{"unpinned, another encoding", "", lm, "bytes=0-", chunk1, data, other, 206, 0, 8 << 20,
			[]string{chunk0, tail, chunk1}, []string{head, tail}, 1, 404},
		{"unpinned, the same bytes", "", lm, "bytes=0-", chunk1, data, data, 206, 0, 12 << 20,
			[]string{chunk0, tail, chunk1}, []string{head, tail, chunk2}, 0, 206},
		{"unpinned, replaced while the edges are checked", "", lm, "bytes=4194304-", tail, data, other, 206, 4 << 20, 8 << 20,
			[]string{head, tail, chunk1}, []string{head, tail}, 1, 404},
		{"unpinned, replaced between chunk 0 and its tail", "", lm, "bytes=0-", chunk0, tailOff, data, 404, 0, 0,
			[]string{chunk0, tail}, nil, 1, 206},
		{"pinned, the same bytes", srcETag, "", "bytes=0-", chunk1, data, data, 206, 0, 12 << 20,
			[]string{chunk0, tail, chunk1}, []string{chunk2}, 0, 206},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := seedClip(t, data, c.etag, c.mtime)
			clk := testClock(s.s)
			s.cdn2.set(cdnSource(c.etag, srcMTime, c.next))
			s.cdn.set(onRange(cdnSource(c.etag, srcMTime, c.first), c.at, func() {
				clk.Add(int64(locatorTTL))
				s.res.set(locatorReply(clipCDN2, clipHeaders, clipCookie), nil)
			}))
			before := series(t, prometheus.DefaultGatherer)
			rec := serve(s.s, linkReq(http.MethodGet, s.id, "b.mp4", c.rng))
			if c.code == 404 && (rec.Code != 404 || rec.Header().Get("X-Link-Error") != "changed") ||
				c.code == 206 && (rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), data[c.from:c.to])) {
				t.Fatalf("%d %q, %d bytes, of the content: %v; want %d and data[%d:%d]", rec.Code, rec.Header().Get("X-Link-Error"),
					rec.Body.Len(), bytes.Equal(rec.Body.Bytes(), data[c.from:c.from+rec.Body.Len()]), c.code, c.from, c.to)
			}
			if got := slices.Sorted(slices.Values(s.cdn.ranges())); !slices.Equal(got, slices.Sorted(slices.Values(c.cdn))) {
				t.Fatalf("cdn asked %q, want %q", s.cdn.ranges(), c.cdn)
			}
			if got := s.cdn2.ranges(); !slices.Equal(got, c.cdn2) {
				t.Fatalf("the new locator asked %q, want %q", got, c.cdn2)
			}
			if d := delta(t, before); d["link_seeder_fp_mismatch_total{at=locator}"] != c.mismatch || d["link_seeder_fp_mismatch_total{at=id}"] != 0 {
				t.Fatalf("fp mismatches moved %v, want at=locator +%v", d, c.mismatch)
			}
			n := len(s.cdn2.ranges())
			resume := serve(s.s, linkReq(http.MethodGet, s.id, "b.mp4", "bytes=8388608-"))
			if c.resume == 404 && (resume.Code != 404 || resume.Header().Get("X-Link-Error") != "changed" || len(chunkRanges(s.cdn2.ranges()[n:])) != 0) ||
				c.resume == 206 && (resume.Code != 206 || !bytes.Equal(resume.Body.Bytes(), data[8<<20:])) {
				t.Fatalf("resume: %d %q, %d bytes, the new locator asked %q", resume.Code, resume.Header().Get("X-Link-Error"),
					resume.Body.Len(), s.cdn2.ranges()[n:])
			}
		})
	}
}

// An exact read of a clip no strong ETag pins is checked at its locator as a
// chunk is, and asked from the locator checked: its other encoding passes the
// same length and Last-Modified, so a player's small ranges across responses
// could join two encodings. A new locator serving another encoding answers
// 404 changed before the range is asked; one serving the same bytes costs one
// edge check. A pinned clip's exact read rests on its If-Match.
func TestClipExactAtNewLocator(t *testing.T) {
	quietLog(t)
	lm := srcMTime.Format(http.TimeFormat)
	data := fill(12 << 20)
	other := bytes.Clone(data) // another encoding of the same length
	for i := range other {
		other[i] ^= 0xff
	}
	const head, tail, exact = "bytes=0-65535", "bytes=12517376-12582911", "bytes=5000000-5000099"
	for _, c := range []struct {
		name, etag, mtime string
		next              []byte // what the new locator serves
		code              int
		cdn, cdn2         []string
		mismatch          float64 // fp_mismatch_total{at=locator}
	}{
		{"unpinned, another encoding", "", lm, other, 404, []string{head, tail, exact}, []string{head, tail}, 1},
		{"unpinned, the same bytes", "", lm, data, 206, []string{head, tail, exact}, []string{head, tail, exact}, 0},
		{"pinned, the same bytes", srcETag, "", data, 206, []string{exact}, []string{exact}, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := seedClip(t, data, c.etag, c.mtime)
			clk := testClock(s.s)
			if rec := serve(s.s, linkReq(http.MethodGet, s.id, "b.mp4", exact)); rec.Code != 206 ||
				!bytes.Equal(rec.Body.Bytes(), data[5000000:5000100]) || !slices.Equal(s.cdn.ranges(), c.cdn) {
				t.Fatalf("at the first locator: %d, %d bytes, asked %q; want %q", rec.Code, rec.Body.Len(), s.cdn.ranges(), c.cdn)
			}
			clk.Add(int64(locatorTTL))
			s.res.set(locatorReply(clipCDN2, clipHeaders, clipCookie), nil)
			s.cdn2.set(cdnSource(c.etag, srcMTime, c.next))
			before := series(t, prometheus.DefaultGatherer)
			rec := serve(s.s, linkReq(http.MethodGet, s.id, "b.mp4", exact))
			if c.code == 404 && (rec.Code != 404 || rec.Header().Get("X-Link-Error") != "changed") ||
				c.code == 206 && (rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), data[5000000:5000100])) {
				t.Fatalf("%d %q, %d bytes, of the content: %v; want %d", rec.Code, rec.Header().Get("X-Link-Error"),
					rec.Body.Len(), bytes.Equal(rec.Body.Bytes(), data[5000000:5000100]), c.code)
			}
			if got := s.cdn2.ranges(); !slices.Equal(got, c.cdn2) || s.res.n() != 2 {
				t.Fatalf("the new locator asked %q, %d Locates; want %q, 2", got, s.res.n(), c.cdn2)
			}
			if d := delta(t, before)["link_seeder_fp_mismatch_total{at=locator}"]; d != c.mismatch {
				t.Fatalf("fp_mismatch{at=locator} +%v, want +%v", d, c.mismatch)
			}
		})
	}
}

// Readers at one new locator of an unpinned clip share its edge check: one
// head and one tail, whatever the readers.
func TestClipEdgeCheckShared(t *testing.T) {
	quietLog(t)
	data := fill(12 << 20)
	const head, tail = "bytes=0-65535", "bytes=12517376-12582911"
	s := seedClip(t, data, "", srcMTime.Format(http.TimeFormat))
	clk := testClock(s.s)
	if rec := serve(s.s, linkReq(http.MethodGet, s.id, "b.mp4", "bytes=0-0")); rec.Code != 206 {
		t.Fatal(rec.Code)
	}
	clk.Add(int64(locatorTTL))
	s.res.set(locatorReply(clipCDN2, clipHeaders, clipCookie), nil)
	hold, entered := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(hold) })
	t.Cleanup(release)
	s.cdn2.set(onRange(cdnSource("", srcMTime, data), head, func() { close(entered); <-hold }))
	const readers = 8
	bad := make(chan string, readers)
	for i := range readers {
		go func() {
			from := 5000000 + i*1000
			rec := serve(s.s, linkReq(http.MethodGet, s.id, "b.mp4", fmt.Sprintf("bytes=%d-%d", from, from+99)))
			if rec.Code != 206 || !bytes.Equal(rec.Body.Bytes(), data[from:from+100]) {
				bad <- fmt.Sprintf("reader %d: %d %q", i, rec.Code, rec.Header().Get("X-Link-Error"))
				return
			}
			bad <- ""
		}()
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no edge check at the new locator")
	}
	time.Sleep(100 * time.Millisecond * raceSlowdown) // the other readers reach the check meanwhile
	release()
	for range readers {
		if b := <-bad; b != "" {
			t.Fatal(b)
		}
	}
	heads, tails := 0, 0
	for _, r := range s.cdn2.ranges() {
		switch r {
		case head:
			heads++
		case tail:
			tails++
		}
	}
	if heads != 1 || tails != 1 || s.res.n() != 2 {
		t.Fatalf("%d heads, %d tails at the new locator, %d Locates; want 1, 1, 2", heads, tails, s.res.n())
	}
}

// fp's tail of chunk 0 refused (gone or denied) at the locator in memory is
// its expiry, as a refused chunk's: the clip is located once more and chunk 0
// read anew with its tail at the new locator, so the edges come from one. A
// refusal at a locator located by that read, or at the retry's, stands. A
// pinned clip's tail relocates on its own (its If-Match holds the version),
// and chunk 0 is not asked again.
func TestClipTailRefusedAtOldLocator(t *testing.T) {
	quietLog(t)
	lm := srcMTime.Format(http.TimeFormat)
	data := fill(6 << 20)
	const tail, chunk0, chunk1 = "bytes=6225920-6291455", "bytes=0-4194303", "bytes=4194304-6291455"
	refuseTail := func(etag string, code int) http.Handler {
		full := cdnSource(etag, srcMTime, data)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Range") == tail {
				w.WriteHeader(code)
				return
			}
			full.ServeHTTP(w, r)
		})
	}
	for _, c := range []struct {
		name, etag, mtime string
		warm              bool // a locator in memory before the read
		code              int  // the tail's answer at the first locator
		next              int  // the tail's answer at the new one; 0: served
		status            int
		class             string
		locates           int
		cdn2              []string
	}{
		{"denied at the old locator", "", lm, true, 403, 0, 200, "", 2, []string{chunk0, chunk1, tail}},
		{"gone at the old locator", "", lm, true, 404, 0, 200, "", 2, []string{chunk0, chunk1, tail}},
		{"refused at the new one too", "", lm, true, 403, 403, 404, "denied", 2, []string{chunk0, tail}},
		{"at a locator just located", "", lm, false, 403, 0, 404, "denied", 1, nil},
		{"pinned, refused at both", srcETag, "", true, 403, 403, 404, "denied", 2, []string{tail}},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := seedClip(t, data, c.etag, c.mtime)
			if c.warm {
				if rec := serve(s.s, linkReq(http.MethodGet, s.id, "b.mp4", "bytes=0-0")); rec.Code != 206 {
					t.Fatal(rec.Code)
				}
				s.res.set(locatorReply(clipCDN2, clipHeaders, clipCookie), nil)
			}
			s.cdn.set(refuseTail(c.etag, c.code))
			if c.next != 0 {
				s.cdn2.set(refuseTail(c.etag, c.next))
			}
			rec := serve(s.s, linkReq(http.MethodGet, s.id, "b.mp4", ""))
			if rec.Code != c.status || rec.Header().Get("X-Link-Error") != c.class || c.status == 200 && !bytes.Equal(rec.Body.Bytes(), data) {
				t.Fatalf("%d %q, %d bytes; want %d %q", rec.Code, rec.Header().Get("X-Link-Error"), rec.Body.Len(), c.status, c.class)
			}
			if got := slices.Sorted(slices.Values(s.cdn2.ranges())); !slices.Equal(got, c.cdn2) || s.res.n() != c.locates {
				t.Fatalf("the new locator asked %q, %d Locates; want %q, %d", got, s.res.n(), c.cdn2, c.locates)
			}
		})
	}
}

// A new locator of another version: the read is 404 changed and the ID's chunks go.
func TestClipChanged(t *testing.T) {
	quietLog(t)
	lm := srcMTime.Format(http.TimeFormat)
	data := fill(6 << 20)
	for _, c := range []struct {
		name, etag, mtime string
		next              http.Handler     // cdn2, when the next locator is a locator
		reply             *lrp.LocateReply // else the refusal
	}{
		{"other etag", srcETag, "", cdnSource(`"other"`, srcMTime, data), nil},
		{"other length", srcETag, "", cdnSource(srcETag, srcMTime, fill(6<<20+1)), nil},
		{"other last-modified", "", lm, cdnSource("", srcMTime.Add(time.Hour), data), nil},
		{"no_format", srcETag, "", nil, refusalReply("no_format")},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := seedClip(t, data, c.etag, c.mtime)
			clk := testClock(s.s)
			readAll(t, s.s, s.id, data)
			waitFetches(t, s.s)
			clk.Add(int64(locatorTTL))
			if c.reply != nil {
				s.res.set(c.reply, nil)
			} else {
				s.res.set(locatorReply(clipCDN2, clipHeaders, clipCookie), nil)
				s.cdn2.set(c.next)
			}
			rec := serve(s.s, linkReq(http.MethodGet, s.id, "b.mp4", ""))
			if rec.Code != 404 || rec.Header().Get("X-Link-Error") != "changed" {
				t.Fatalf("%d %q", rec.Code, rec.Header().Get("X-Link-Error"))
			}
			for name := range chunkSizes(t, linkDir(t, s.dataDir, s.id)) {
				if strings.HasPrefix(name, vk8(t, s.s, s.id)+".") {
					t.Fatalf("chunk %s left after changed", name)
				}
			}
		})
	}
}

func TestClipLogsNoLocator(t *testing.T) {
	quietLog(t)
	hook := logtest.NewGlobal()
	defer hook.Reset()
	c := seedClip(t, fill(6<<20), srcETag, "")
	c.s.cache = cacheOff(t) // every read goes to the CDN
	readAll(t, c.s, c.id, c.data)
	c.cdn.set(statusSource(403))
	c.res.set(locatorReply(clipCDN2, clipHeaders, clipCookie), nil)
	readAll(t, c.s, c.id, c.data) // a refresh
	c.cdn2.set(statusSource(403))
	c.res.set(refusalReply("login"), nil)
	serve(c.s, linkReq(http.MethodGet, c.id, "b.mp4", "bytes=0-0")) // a refusal
	refusals := 0
	for _, e := range hook.AllEntries() {
		line := e.Message + fmt.Sprint(e.Data)
		for _, secret := range []string{"s3cret", "/p/", "/v/", "sig="} {
			if strings.Contains(line, secret) {
				t.Errorf("log line carries %q: %s", secret, line)
			}
		}
		if e.Message == "refused a clip locator" && e.Data["id"] == c.id && e.Data["class"] == "gone" && e.Data["refusal"] == "login" {
			refusals++
		}
	}
	if refusals != 1 {
		t.Fatalf("%d lines of the refused locator, want 1", refusals)
	}
}

func TestClipChunks(t *testing.T) {
	quietLog(t)
	lm := srcMTime.Format(http.TimeFormat)
	data := fill(6 << 20)
	chunks := func(t *testing.T, c *clipSeed) int {
		n := 0
		for name := range chunkSizes(t, linkDir(t, c.dataDir, c.id)) {
			if strings.HasPrefix(name, vk8(t, c.s, c.id)+".") {
				n++
			}
		}
		return n
	}
	for _, c := range []struct {
		name, etag, mtime string
		cc                *links.CacheControl
		private           bool
		want              int
	}{
		{"strong etag", srcETag, "", nil, false, 2},
		{"last-modified only", "", lm, nil, false, 0}, // Review Focus 5
		{"weak etag", `W/"5f3a"`, lm, nil, false, 0},
		{"nostore in the descriptor", srcETag, "", &links.CacheControl{NoStore: true}, false, 0},
		{"private at the CDN", srcETag, "", nil, true, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := seedClip(t, data, c.etag, c.mtime)
			if c.cc != nil {
				s.descs[s.id] = withCC(t, s.descs[s.id], c.cc)
			}
			if c.private {
				full := cdnSource(c.etag, srcMTime, data)
				s.cdn.set(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Cache-Control", "private")
					full.ServeHTTP(w, r)
				}))
			}
			before := series(t, prometheus.DefaultGatherer)
			readAll(t, s.s, s.id, data)
			waitFetches(t, s.s)
			if got, w := chunks(t, s), delta(t, before)["link_seeder_cache_chunks_total{op=write}"]; got != c.want || int(w) != c.want {
				t.Fatalf("%d chunks, write +%v; want %d", got, w, c.want)
			}
			n := len(s.cdn.ranges())
			readAll(t, s.s, s.id, data)
			if asked := len(s.cdn.ranges()) - n; (c.want == 0) != (asked >= 2) {
				t.Fatalf("second read asked the CDN %d times with %d chunks on disk", asked, c.want)
			}
		})
	}
	t.Run("a file under last-modified only", func(t *testing.T) { // the rule is a clip's alone
		id, desc := mkLink(t, srcURL, "b.mp4", "video/mp4", data, "", lm)
		s, dataDir, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": cdnSource("", srcMTime, data)}, map[string][]byte{id: desc})
		readAll(t, s, id, data)
		waitFetches(t, s)
		if n := len(chunkSizes(t, linkDir(t, dataDir, id))); n != 2 {
			t.Fatalf("%d chunks, want 2", n)
		}
	})
	t.Run("from disk past locatorTTL", func(t *testing.T) {
		s := seedClip(t, data, srcETag, "")
		clk := testClock(s.s)
		readAll(t, s.s, s.id, data)
		waitFetches(t, s.s)
		clk.Add(int64(locatorTTL))
		n := len(s.cdn.ranges())
		readAll(t, s.s, s.id, data)
		if s.res.n() != 2 || !slices.Equal(s.cdn.ranges()[n:], []string{"bytes=0-0"}) {
			t.Fatalf("%d Locates, CDN asked %q: want the check alone, through a new locator", s.res.n(), s.cdn.ranges()[n:])
		}
	})
	t.Run("removed after it was cached", func(t *testing.T) {
		s := seedClip(t, data, srcETag, "")
		clk := testClock(s.s)
		readAll(t, s.s, s.id, data)
		waitFetches(t, s.s)
		clk.Add(int64(locatorTTL))
		s.res.set(refusalReply("unavailable"), nil)
		if rec := serve(s.s, linkReq(http.MethodGet, s.id, "b.mp4", "")); rec.Code != 404 || rec.Header().Get("X-Link-Error") != "gone" || chunks(t, s) != 0 {
			t.Fatalf("%d %q, %d chunks", rec.Code, rec.Header().Get("X-Link-Error"), chunks(t, s))
		}
	})
}

func TestClipStats(t *testing.T) {
	quietLog(t)
	t.Run("no locator: five minutes, no Locate", func(t *testing.T) { // Review Focus 1
		c := seedClip(t, fill(1000), srcETag, "")
		clk := testClock(c.s)
		e := c.s.openStat(c.id)
		defer c.s.closeStat(c.id)
		var f statFrame
		for range 300 {
			f = tick(c.s, clk, e, time.Second)
		}
		if c.res.n() != 0 || len(c.cdn.ranges()) != 0 || f.Source.Host != "video.example.org" || f.Total != 1000 || f.Source.State != "" {
			t.Fatalf("%d Locates, %d CDN requests, frame %+v", c.res.n(), len(c.cdn.ranges()), f)
		}
	})
	t.Run("a locator in memory is checked at its CDN", func(t *testing.T) {
		c := seedClip(t, fill(1000), srcETag, "")
		clk := testClock(c.s)
		t0 := c.s.now()
		readAll(t, c.s, c.id, c.data)
		e := c.s.openStat(c.id)
		defer c.s.closeStat(c.id)
		n := len(c.cdn.ranges())
		tick(c.s, clk, e, confirmEvery)
		f := tick(c.s, clk, e, time.Second)
		if c.res.n() != 1 || !slices.Equal(c.cdn.ranges()[n:], []string{"bytes=0-0"}) || f.Source.State != "ok" || f.Source.CheckedAt != t0.Add(confirmEvery).Unix() {
			t.Fatalf("%d Locates, CDN %q, frame %+v", c.res.n(), c.cdn.ranges()[n:], f.Source)
		}
	})
	t.Run("the CDN refuses the locator in memory", func(t *testing.T) {
		for _, code := range []int{403, 404, 410, 401} { // denied and gone alike
			t.Run(fmt.Sprint(code), func(t *testing.T) {
				c := seedClip(t, fill(1000), srcETag, "")
				clk := testClock(c.s)
				t0 := c.s.now()
				readAll(t, c.s, c.id, c.data)
				waitFetches(t, c.s)
				before := chunkSizes(t, linkDir(t, c.dataDir, c.id))
				c.cdn.set(statusSource(code))
				e := c.s.openStat(c.id)
				defer c.s.closeStat(c.id)
				tick(c.s, clk, e, confirmEvery)
				f := tick(c.s, clk, e, time.Second)
				if f.Source.State != "ok" || f.Source.CheckedAt != t0.Unix() || c.s.peekLocator(c.id) != nil || c.res.n() != 1 ||
					!maps.Equal(chunkSizes(t, linkDir(t, c.dataDir, c.id)), before) {
					t.Fatalf("frame %+v, locator kept %v, %d Locates: an old locator's refusal is no answer about the clip",
						f.Source, c.s.peekLocator(c.id) != nil, c.res.n())
				}
				n := len(c.cdn.ranges())
				tick(c.s, clk, e, confirmEvery)
				if len(c.cdn.ranges()) != n || c.res.n() != 1 {
					t.Fatal("checked again without a locator")
				}
			})
		}
	})
	t.Run("past locatorTTL the checks stop", func(t *testing.T) {
		c := seedClip(t, fill(1000), srcETag, "")
		clk := testClock(c.s)
		readAll(t, c.s, c.id, c.data)
		e := c.s.openStat(c.id)
		defer c.s.closeStat(c.id)
		n := len(c.cdn.ranges())
		tick(c.s, clk, e, locatorTTL)
		tick(c.s, clk, e, time.Second)
		if len(c.cdn.ranges()) != n || c.res.n() != 1 {
			t.Fatalf("%d CDN requests, %d Locates after locatorTTL", len(c.cdn.ranges())-n, c.res.n())
		}
	})
}
