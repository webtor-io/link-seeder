package services

import (
	"mime"
	"net/http"
	"net/http/httptest"
	"testing"
)

// A ?download names the file as the link does, whatever the source put in
// the name: a quote does not close the parameter and add another (W2-23).
func TestDownloadFilename(t *testing.T) {
	for _, name := range []string{
		`x.exe"; filename*=UTF-8''evil.exe; b=".mp4`,
		`a b.mp4`,
		`back\slash.mp4`,
		"ünï cödé.mp4",
		"plain.mp4",
	} {
		rec := httptest.NewRecorder()
		serveHeaders(rec, httptest.NewRequest(http.MethodGet, "/x?download", nil), name)
		h := rec.Header().Get("Content-Disposition")
		typ, params, err := mime.ParseMediaType(h)
		if err != nil || typ != "attachment" || params["filename"] != name || len(params) != 1 {
			t.Errorf("%q: Content-Disposition %q reads as %q %q %v", name, h, typ, params, err)
		}
	}
}
