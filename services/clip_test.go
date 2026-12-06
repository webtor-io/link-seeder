package services

import (
	"bytes"
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	lrp "github.com/webtor-io/link-resolver/proto"
	"github.com/webtor-io/torrent-store/links"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// clipPage is the post of the clip mkClip describes.
const clipPage = "https://video.example.org/p/abc123"

const (
	clipCDN  = "http://cdn.example.net/v/abc123.mp4?sig=s3cret" // https in production; the test sources are plain http
	clipCDN2 = "http://cdn2.example.net/v/abc123.mp4?sig=s3cret2"
)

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
