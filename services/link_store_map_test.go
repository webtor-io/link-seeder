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
			want := link{ID: id, Name: "b.mp4", Type: "video/mp4", FP: d.FP,
				VK8: links.VersionKey(1000, links.Validator(c.etag, c.mtime), "video/mp4")[:8],
				Src: source{URL: srcURL, Size: 1000, ETag: c.wantETag, MTime: c.mtime}, NoStore: c.noStore, MaxAge: c.maxAge}
			if *l != want {
				t.Fatalf("link %+v\nwant %+v", *l, want)
			}
		})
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
