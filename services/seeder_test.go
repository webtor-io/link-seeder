package services

import (
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
)

func TestQueries(t *testing.T) {
	for _, c := range []struct {
		name, target string
		code         int
		ctype, body  string
		linkErr      string
	}{
		{"stats", "/" + lsID + "/b.mp4?stats", 404, "", "", ""},
		{"warmup", "/" + lsID + "/b.mp4?warmup", 200, "text/event-stream", "", ""},
		{"done", "/" + lsID + "/b.mp4?done", 404, "", "", ""},
		{"read", "/" + lsID + "/b.mp4", 424, "", "", "off"},
		{"read by header", "/b.mp4", 424, "", "", "off"},
	} {
		t.Run(c.name, func(t *testing.T) {
			data := t.TempDir()
			s := NewLinkSeeder(testContext(t, data), testTouchMap(t, data))
			r := httptest.NewRequest(http.MethodGet, c.target, nil)
			r.Header.Set("X-Info-Hash", lsID)
			rec := serve(s, r)
			if rec.Code != c.code {
				t.Fatalf("%d, want %d", rec.Code, c.code)
			}
			if c.ctype != "" && rec.Header().Get("Content-Type") != c.ctype {
				t.Errorf("Content-Type %q", rec.Header().Get("Content-Type"))
			}
			if c.body != "" || c.code == 200 {
				if rec.Body.String() != c.body {
					t.Errorf("body %q", rec.Body.String())
				}
			}
			if rec.Header().Get("X-Link-Error") != c.linkErr {
				t.Errorf("X-Link-Error %q", rec.Header().Get("X-Link-Error"))
			}
			if c.code == 424 && rec.Header().Get("Retry-After") != "30" {
				t.Errorf("Retry-After %q", rec.Header().Get("Retry-After"))
			}
			if ents, _ := os.ReadDir(data); len(ents) != 0 {
				t.Errorf("a request made %d entries in DATA_DIR", len(ents))
			}
		})
	}
}
