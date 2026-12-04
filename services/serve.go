// Copied from torrent-web-seeder 8715643 server/services/web_seeder.go.

package services

import (
	"io"
	"net/http"
	"path/filepath"
	"time"
)

// serveHeaders sets the headers every file response carries, a torrent's and
// an upload's: an attachment for ?download, CORS for a request with an
// Origin. It returns whether ?download was asked.
func serveHeaders(w http.ResponseWriter, r *http.Request, p string) (download bool) {
	_, download = r.URL.Query()["download"]
	if download {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", "attachment; filename=\""+filepath.Base(p)+"\"")
	}
	if r.Header.Get("Origin") != "" {
		w.Header().Set("Access-Control-Allow-Credentials", "true")
		w.Header().Set("Access-Control-Allow-Origin", "*")
	}
	return download
}

// serveWithValidators publishes the resource validators and hands the request
// to http.ServeContent.
//
// The ETag is derived from infohash+path, so it is stable across pods and
// restarts; clients key download-resume on it (If-Range) and every seeder in
// the pool answers with the same value for the same file. Last-Modified is
// the Unix epoch — a placeholder, kept because HEAD and GET must advertise
// the same validator set (see redirectFromVault) and players use its presence
// as a resume heuristic. ServeContent treats an epoch modtime as unspecified,
// so it never turns a conditional request into a 304 on the strength of it.
func serveWithValidators(w http.ResponseWriter, r *http.Request, name string, lastMod time.Time, etag string, content io.ReadSeeker) {
	w.Header().Set("Last-Modified", lastMod.Format(http.TimeFormat))
	w.Header().Set("Etag", etag)
	http.ServeContent(w, r, name, lastMod, content)
}
