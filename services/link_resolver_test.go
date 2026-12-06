package services

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"slices"
	"sync"
	"testing"

	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/urfave/cli"
	lrp "github.com/webtor-io/link-resolver/proto"
	"google.golang.org/grpc"
)

// runResolverFlags runs an app of RegisterLinkResolverFlags(nil) under env
// (each of vars unset first) whose Action is NewLinkResolver; lines are the
// log messages it wrote.
func runResolverFlags(t *testing.T, vars []string, env map[string]string) (lr *LinkResolver, lines []string, err error) {
	t.Helper()
	quietLog(t)
	for _, k := range vars {
		t.Setenv(k, "")
		_ = os.Unsetenv(k)
	}
	for k, v := range env {
		t.Setenv(k, v)
	}
	hook := logtest.NewGlobal()
	defer hook.Reset()
	app := cli.NewApp()
	app.Flags = RegisterLinkResolverFlags(nil)
	app.Action = func(c *cli.Context) error {
		lr = NewLinkResolver(c)
		return nil
	}
	err = app.Run([]string{"link-seeder"})
	for _, e := range hook.AllEntries() {
		lines = append(lines, e.Message)
	}
	return lr, lines, err
}

// Kubernetes sets LINK_RESOLVER_LOCAL_SERVICE_HOST/_PORT by the Service
// link-resolver-local and, with them, LINK_RESOLVER_LOCAL_PORT=tcp://…; the
// cluster-wide Service link-resolver sets LINK_RESOLVER_SERVICE_HOST in the
// same pod. Review Focus 3.
func TestClipStartLines(t *testing.T) {
	vars := []string{"LINK_RESOLVER_LOCAL_SERVICE_HOST", "LINK_RESOLVER_LOCAL_SERVICE_PORT", "LINK_RESOLVER_LOCAL_PORT",
		"LINK_RESOLVER_SERVICE_HOST", "LINK_RESOLVER_SERVICE_PORT", "LINK_RESOLVER_PORT"}
	for _, c := range []struct {
		name       string
		env        map[string]string
		line, addr string
	}{
		{"unset", nil, "clips: off, LINK_RESOLVER_LOCAL_SERVICE_HOST is not set", ""},
		{"the cluster Service only", map[string]string{"LINK_RESOLVER_SERVICE_HOST": "10.0.0.9",
			"LINK_RESOLVER_SERVICE_PORT": "50051", "LINK_RESOLVER_PORT": "tcp://10.0.0.9:50051"},
			"clips: off, LINK_RESOLVER_LOCAL_SERVICE_HOST is not set", ""},
		{"as Kubernetes sets them", map[string]string{"LINK_RESOLVER_LOCAL_SERVICE_HOST": "10.0.0.7",
			"LINK_RESOLVER_LOCAL_SERVICE_PORT": "50051", "LINK_RESOLVER_LOCAL_PORT": "tcp://10.0.0.7:50051",
			"LINK_RESOLVER_SERVICE_HOST": "10.0.0.9", "LINK_RESOLVER_PORT": "tcp://10.0.0.9:50051"},
			"clips: on, link-resolver-local 10.0.0.7:50051", "10.0.0.7:50051"},
		{"host alone", map[string]string{"LINK_RESOLVER_LOCAL_SERVICE_HOST": "10.0.0.7"},
			"clips: on, link-resolver-local 10.0.0.7:50051", "10.0.0.7:50051"},
	} {
		t.Run(c.name, func(t *testing.T) {
			lr, lines, err := runResolverFlags(t, vars, c.env)
			if err != nil || !slices.Equal(lines, []string{c.line}) {
				t.Fatalf("%v, lines %q, want %q", err, lines, c.line)
			}
			t.Cleanup(lr.Close)
			if addr := ""; lr != nil {
				addr = fmt.Sprintf("%s:%d", lr.host, lr.port)
				if addr != c.addr {
					t.Fatalf("resolver %s, want %s", addr, c.addr)
				}
			} else if c.addr != "" {
				t.Fatal("no resolver")
			}
			data := t.TempDir()
			s, err := NewLinkSeeder(testContext(t, data), testTouchMap(t, data), nil, nil, nil, lr)
			if err != nil || (s.locate != nil) != (lr != nil) {
				t.Fatalf("%v, locate set %v with resolver %v", err, s.locate != nil, lr != nil)
			}
		})
	}
}

// Without the resolver a clip is 424 off before its dir, a budget or a
// source; its stats frame names its page's host and asks no one.
func TestClipOffWithoutResolver(t *testing.T) {
	quietLog(t)
	data := fill(1000)
	id, desc := mkClip(t, data, srcETag, "")
	cdn := &swapSource{h: cdnSource(srcETag, srcMTime, data)}
	s, dataDir, _ := newTestSeeder(t, map[string]http.Handler{"cdn.example.net:80": cdn}, map[string][]byte{id: desc})
	for _, r := range []*http.Request{linkReq(http.MethodGet, id, "b.mp4", "bytes=0-0"),
		linkReq(http.MethodGet, id, "b.mp4", ""), linkReq(http.MethodHead, id, "b.mp4", "")} {
		rec := serve(s, r)
		if rec.Code != 424 || rec.Header().Get("X-Link-Error") != "off" || rec.Header().Get("Retry-After") != "30" {
			t.Fatalf("%s %q: %d %q %q", r.Method, r.Header.Get("Range"), rec.Code, rec.Header().Get("X-Link-Error"), rec.Header().Get("Retry-After"))
		}
	}
	if ents, _ := os.ReadDir(dataDir); len(ents) != 0 {
		t.Fatalf("%d entries in DATA_DIR", len(ents))
	}
	e := s.openStat(id)
	defer s.closeStat(id)
	f := s.frameOf(e)
	s.checks.Wait()
	if f.Source.Host != "video.example.org" || f.Total != 1000 || f.Source.State != "" {
		t.Fatalf("frame %+v", f)
	}
	// No CDN route names a clip (its Src.URL is ""), so asking anyone shows
	// as an answer kept: without watchCheck's rule, "refused" on every clip.
	if st, at := s.lastAnswer(id); !at.IsZero() {
		t.Fatalf("the stats stream asked the source: %q at %v", st, at)
	}
}

// serveResolver serves srv over gRPC on loopback until the test ends and is
// the client of it.
func serveResolver(t *testing.T, srv lrp.LinkResolverServer) *LinkResolver {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer()
	lrp.RegisterLinkResolverServer(g, srv)
	go func() { _ = g.Serve(lis) }()
	t.Cleanup(g.Stop)
	return &LinkResolver{host: "127.0.0.1", port: lis.Addr().(*net.TCPAddr).Port}
}

// locateServer answers Locate with reply or err (under mu) and records the request.
type locateServer struct {
	lrp.UnimplementedLinkResolverServer
	mu    sync.Mutex
	reply *lrp.LocateReply
	err   error
	got   chan *lrp.LocateRequest
}

func (l *locateServer) Locate(_ context.Context, in *lrp.LocateRequest) (*lrp.LocateReply, error) {
	l.got <- in
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.reply, l.err
}

// TestLocateWire: the client of the process reads a locator, and a busy
// with its ErrorInfo, from a real gRPC resolver.
func TestLocateWire(t *testing.T) {
	quietLog(t)
	data := fill(1000)
	id, desc := mkClip(t, data, srcETag, "")
	srv := &locateServer{reply: locatorReply(clipCDN, clipHeaders, clipCookie), got: make(chan *lrp.LocateRequest, 4)}
	lr := serveResolver(t, srv)
	t.Cleanup(lr.Close)
	cdn := &swapSource{h: cdnSource(srcETag, srcMTime, data)}
	s, _, _ := newTestSeeder(t, map[string]http.Handler{"cdn.example.net:443": cdn}, map[string][]byte{id: desc})
	s.locate = lr.Locate
	if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-0")); rec.Code != 206 {
		t.Fatal(rec.Code)
	}
	if in := <-srv.got; in.GetPlat() != "example" || in.GetPage() != clipPage || in.GetKey() != "abc123" || in.GetFmt() != "http-720p" {
		t.Fatalf("request %v", in)
	}
	srv.mu.Lock()
	srv.reply, srv.err = nil, busyErr("platform_breaker", "600")
	srv.mu.Unlock()
	cdn.set(statusSource(403)) // the locator in memory refused: Locate again
	if rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-0")); rec.Code != 424 ||
		rec.Header().Get("X-Link-Error") != "busy" || rec.Header().Get("Retry-After") != "600" {
		t.Fatalf("%d %q %q", rec.Code, rec.Header().Get("X-Link-Error"), rec.Header().Get("Retry-After"))
	}
}
