package services

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A weak ETag is no validator: the descriptor then holds the source's
// Last-Modified, and the source's answer is judged by it. A strong one is
// compared to the letter, weak or not.
func TestWeakETag(t *testing.T) {
	quietLog(t)
	data := fill(1000)
	lastMod := srcMTime.UTC().Format(http.TimeFormat)
	for _, c := range []struct {
		name, descETag, descMTime, srcETag string
		code                               int
		class                              string
	}{
		{"weak both, same mtime", `W/"x"`, lastMod, `W/"x"`, 206, ""},
		{"weak, other mtime", `W/"x"`, srcMTime.Add(time.Hour).UTC().Format(http.TimeFormat), `W/"x"`, 404, "changed"},
		{"strong, source weak", `"x"`, "", `W/"x"`, 404, "changed"},
	} {
		t.Run(c.name, func(t *testing.T) {
			id, desc := mkLink(t, srcURL, "b.mp4", "video/mp4", data, c.descETag, c.descMTime)
			s, _, _ := newTestSeeder(t, map[string]http.Handler{"files.example.org:80": etagSource(c.srcETag, data)},
				map[string][]byte{id: desc})
			rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", "bytes=0-9"))
			if rec.Code != c.code || rec.Header().Get("X-Link-Error") != c.class {
				t.Fatalf("%d %q, want %d %q", rec.Code, rec.Header().Get("X-Link-Error"), c.code, c.class)
			}
		})
	}
}

// A ban reaches the bytes on disk with the verdict: the map forgets a
// descriptor after its TTL, the store says PermissionDenied, and the chunk
// is neither read nor confirmed with the source.
func TestBanClosesCache(t *testing.T) {
	quietLog(t)
	data := fill(1 << 20)
	s, _, id, src := seedOne(t, data)
	_, desc := mkMP4(t, data)
	var banned atomic.Bool
	s.lsm = newLinkStoreMap(50 * time.Millisecond)
	s.lsm.pull = func(context.Context, string) ([]byte, error) {
		if banned.Load() {
			return nil, status.Error(codes.PermissionDenied, "banned")
		}
		return desc, nil
	}
	readAll(t, s, id, data)
	cacheTx := func() float64 {
		var sum float64
		for _, v := range []string{"self", "other", "unknown"} {
			sum += testutil.ToFloat64(mt.bytes.WithLabelValues("tx", "cache", v))
		}
		return sum
	}
	n, tx := len(src.seen()), cacheTx()
	banned.Store(true)
	time.Sleep(80 * time.Millisecond)
	rec := serve(s, linkReq(http.MethodGet, id, "b.mp4", ""))
	if rec.Code != 404 || rec.Header().Get("X-Link-Error") != "blocked" || rec.Body.Len() > 20 {
		t.Fatalf("%d %q, %d bytes, want 404 blocked", rec.Code, rec.Header().Get("X-Link-Error"), rec.Body.Len())
	}
	if seen := src.seen(); len(seen) != n {
		t.Fatalf("source saw %q", seen[n:])
	}
	if got := cacheTx(); got != tx {
		t.Fatalf("tx from cache moved by %v", got-tx)
	}
}
