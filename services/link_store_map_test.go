package services

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/webtor-io/torrent-store/links"
	ts "github.com/webtor-io/torrent-store/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLinkStoreMapTTL(t *testing.T) {
	if linkStoreTTL != 30*time.Second || linkStoreCapacity != 1000 || pullLinkTimeout != 5*time.Second {
		t.Fatalf("ttl %v, capacity %d, pull timeout %v", linkStoreTTL, linkStoreCapacity, pullLinkTimeout)
	}
	id, desc := mkMP4(t, fill(1000))
	var pulls int
	var fail bool
	m := newLinkStoreMap(50 * time.Millisecond)
	m.pull = func(ctx context.Context, _ string) ([]byte, error) {
		pulls++
		if dl, ok := ctx.Deadline(); !ok || time.Until(dl) > pullLinkTimeout || time.Until(dl) < pullLinkTimeout-time.Second {
			t.Errorf("pull deadline %v, %v", dl, ok)
		}
		if fail {
			return nil, status.Error(codes.Unavailable, "store down")
		}
		return desc, nil
	}
	get := func() error {
		_, err := m.Get(id)
		return err
	}
	if get() != nil || get() != nil || pulls != 1 {
		t.Fatalf("Get, Get: %d pulls, want 1", pulls)
	}
	time.Sleep(80 * time.Millisecond)
	if get() != nil || pulls != 2 {
		t.Fatalf("after the TTL: %d pulls, want 2", pulls)
	}
	fail = true
	time.Sleep(80 * time.Millisecond)
	if get() == nil || get() == nil || pulls != 4 {
		t.Fatalf("errors: %d pulls, want 4 (an error is not kept)", pulls)
	}
	if _, err := (*LinkStoreMap)(nil).Get(id); !errors.Is(err, errNoStore) {
		t.Fatalf("nil map: %v", err)
	}
}

func TestNewLink(t *testing.T) {
	const mtime = "Sun, 01 Nov 2026 10:00:00 GMT"
	for _, c := range []struct {
		name, etag, mtime string
		cc                *links.CacheControl
		wantETag          string
		noStore           bool
		maxAge            time.Duration
	}{
		{name: "strong etag", etag: srcETag, wantETag: srcETag},
		{name: "weak etag", etag: `W/"5f3a"`, mtime: mtime},
		{name: "mtime only", mtime: mtime},
		{name: "cache control", etag: srcETag, wantETag: srcETag, cc: &links.CacheControl{NoStore: true, MaxAge: 600},
			noStore: true, maxAge: 10 * time.Minute},
	} {
		t.Run(c.name, func(t *testing.T) {
			data := fill(1000)
			id, desc := mkLink(t, srcURL, "b.mp4", "video/mp4", data, c.etag, c.mtime)
			if c.cc != nil {
				d, err := links.Parse(desc)
				if err != nil {
					t.Fatal(err)
				}
				d.CC = c.cc
				if desc, err = links.Encode(d); err != nil {
					t.Fatal(err)
				}
			}
			l, err := newLink(id, desc)
			if err != nil {
				t.Fatal(err)
			}
			d, _ := links.Parse(desc)
			want := link{ID: id, Name: "b.mp4", Type: "video/mp4", Host: "files.example.org", FP: d.FP,
				VK8: links.VersionKey(1000, links.Validator(c.etag, c.mtime), "video/mp4")[:8],
				Src: source{URL: srcURL, Size: 1000, ETag: c.wantETag, MTime: c.mtime}, NoStore: c.noStore, MaxAge: c.maxAge}
			if *l != want {
				t.Fatalf("link %+v\nwant %+v", *l, want)
			}
		})
	}
}

// Contract §2.4, byte for byte; the store's TestClipKeyVector holds the same.
const (
	fpABC   = "53dff1494e925cbbd0fde98aa217f8f217611de69253f53d6fc9a488e25a765a"
	clipAID = "a71016d62482a5939f139a2e6119b74b34ee2998"
	clipBID = "a71016d6248214a26415ee5f83954927482b2d92"
	clipA   = `{"v":1,"k":"clip","sk":"8807970d6046f5f17e315c31eb29343685980bb2","plat":"example","key":"abc123","page":"https://video.example.org/p/abc123","fmt":"http-720p","size":12582912,"type":"video/mp4","name":"Launch.mp4","etag":"\"5f3a\"","fp":"` + fpABC + `"}`
	clipB   = `{"v":1,"k":"clip","sk":"d1ae0d4a65da7773fd800cb220678c55093d333d","plat":"example","key":"c1/42","item":2,"page":"https://example.net/c1/42","fmt":"hd","size":734003,"type":"video/mp4","name":"c1 42.mp4","desc":"a post","mtime":"Tue, 03 Nov 2026 10:00:00 GMT","fp":"` + fpABC + `"}`
)

func TestClipKeyVector(t *testing.T) {
	for _, c := range []struct {
		plat, key      string
		item           int
		size           int64
		validator, fmt string
		sk, vk, id     string
	}{
		{"example", "abc123", 0, 12582912, `"5f3a"`, "http-720p", "8807970d6046f5f17e315c31eb29343685980bb2", "d1c44ab4826d075a18130ea6e1dc42811f874c8a", clipAID},
		{"example", "c1/42", 2, 734003, "Tue, 03 Nov 2026 10:00:00 GMT", "hd", "d1ae0d4a65da7773fd800cb220678c55093d333d", "d5147cc1bf2fd645f81bace91c4996b3e1a57b2c", clipBID},
	} {
		sk, vk := links.ClipKey(c.plat, c.key, c.item), links.VersionKey(c.size, c.validator, c.fmt)
		if sk != c.sk || vk != c.vk || links.ID(sk, vk) != c.id {
			t.Errorf("%s/%s/%d: sk %s vk %s id %s", c.plat, c.key, c.item, sk, vk, links.ID(sk, vk))
		}
	}
}

func TestNewLinkClip(t *testing.T) {
	for _, c := range []struct {
		name, id, desc string
		want           link
		clip           clipRef
	}{
		{"strong etag", clipAID, clipA,
			link{ID: clipAID, Name: "Launch.mp4", Type: "video/mp4", Host: "video.example.org", VK8: "d1c44ab4", FP: fpABC,
				Src: source{Size: 12582912, ETag: `"5f3a"`}},
			clipRef{Plat: "example", Page: "https://video.example.org/p/abc123", Key: "abc123", Fmt: "http-720p"}},
		{"last-modified, item 2", clipBID, clipB,
			link{ID: clipBID, Name: "c1 42.mp4", Type: "video/mp4", Host: "example.net", VK8: "d5147cc1", FP: fpABC,
				Src: source{Size: 734003, MTime: "Tue, 03 Nov 2026 10:00:00 GMT"}},
			clipRef{Plat: "example", Page: "https://example.net/c1/42", Key: "c1/42", Item: 2, Fmt: "hd"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			l, err := newLink(c.id, []byte(c.desc))
			if err != nil || l.Clip == nil || *l.Clip != c.clip {
				t.Fatalf("%v, clip %+v", err, l)
			}
			got := *l
			got.Clip = nil
			if got != c.want {
				t.Fatalf("link %+v\nwant %+v", got, c.want)
			}
		})
	}
	if _, err := newLink(clipBID, []byte(clipA)); !errors.Is(err, errLinkMismatch) {
		t.Fatalf("a clip under another ID: %v", err)
	}
}

// pullLinkStore answers PullLink with desc and records the request; the other
// methods are Unimplemented.
type pullLinkStore struct {
	ts.UnimplementedTorrentStoreServer
	desc []byte
	got  chan *ts.PullLinkRequest
}

func (p *pullLinkStore) PullLink(_ context.Context, in *ts.PullLinkRequest) (*ts.PullLinkReply, error) {
	p.got <- in
	return &ts.PullLinkReply{Descriptor_: p.desc}, nil
}

// TestPullLinkWire: the map of the process asks a real gRPC store, as an
// internal caller, and a store without PullLink reads as links off.
func TestPullLinkWire(t *testing.T) {
	quietLog(t)
	id, desc := mkMP4(t, fill(1000))
	store := func(srv ts.TorrentStoreServer) *LinkStoreMap {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		g := grpc.NewServer()
		ts.RegisterTorrentStoreServer(g, srv)
		go func() { _ = g.Serve(lis) }()
		t.Cleanup(g.Stop)
		c := &TorrentStore{host: "127.0.0.1", port: lis.Addr().(*net.TCPAddr).Port}
		t.Cleanup(c.Close)
		return NewLinkStoreMap(c)
	}

	p := &pullLinkStore{desc: desc, got: make(chan *ts.PullLinkRequest, 1)}
	l, err := store(p).Get(id)
	if err != nil || l.Name != "b.mp4" {
		t.Fatalf("Get: %v, %v", l, err)
	}
	if in := <-p.got; in.GetId() != id || !in.GetCaller().GetInternal() {
		t.Fatalf("request id %q, internal %v", in.GetId(), in.GetCaller().GetInternal())
	}

	_, err = store(&ts.UnimplementedTorrentStoreServer{}).Get(id)
	if code, class := verdictOf(err); code != 424 || class != classOff {
		t.Fatalf("store without PullLink: %d %q (%v)", code, class, err)
	}

	if NewLinkStoreMap(&TorrentStore{}) != nil {
		t.Fatal("no host, yet a map")
	}
}
