package services

import (
	"bytes"
	"net/http"
	"testing"
	"time"

	"github.com/webtor-io/torrent-store/links"
)

// clipPage is the post of the clip mkClip describes.
const clipPage = "https://video.example.org/p/abc123"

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
