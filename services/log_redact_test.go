// TestRedactURL: the first cases copied from torrent-web-seeder 8715643
// server/services/log_redact_test.go:19-30, the cases of thp's redactor from
// torrent-http-proxy 5227056 services/log_redact_test.go:21-54 (file names
// neutral); TestAccessLogKeepsNoCredentials from the seeder's :35-69.

package services

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

// The values below are made up; "secret" marks each one so a test can tell
// that none of them reached a log line.

func TestRedactURL(t *testing.T) {
	for in, want := range map[string]string{
		// thp passes the client's query on: the key first, the token after it.
		"/0a1b/dir/a.mkv?api-key=key-secret-1&token=tok-secret-2&download=true": "/0a1b/dir/a.mkv?api-key=<redacted>&token=<redacted>&download=true",
		"/0a1b/a.mkv?token=tok-secret-2":                                        "/0a1b/a.mkv?token=<redacted>",
		"https://site.example/watch?x=1&api-key=key-secret-3":                   "https://site.example/watch?x=1&api-key=<redacted>",
		// Only a parameter of that very name is a credential.
		"/0a1b/api-key=x/a.mkv?notoken=y&x-api-key=z": "/0a1b/api-key=x/a.mkv?notoken=y&x-api-key=z",
	} {
		if got := redactURL(in); got != want {
			t.Errorf("redactURL(%q) = %q, want %q", in, got, want)
		}
	}
	for _, c := range []struct{ name, in, want string }{
		{"the query",
			"/0a1b/a.mkv?api-key=" + redactKey + "&download=true&token=" + redactJWT,
			"/0a1b/a.mkv?api-key=<redacted>&download=true&token=<redacted>"},
		{"a URL passed on, encoded once",
			"/0a1b%2Fa.mkv%3Fapi-key%3D" + redactKey + "%26download%3Dtrue%26token%3D" + redactJWT,
			"/0a1b%2Fa.mkv%3Fapi-key%3D<redacted>%26download%3Dtrue%26token%3D<redacted>"},
		{"encoded twice",
			"u=http%253A%252F%252Fx%252Fa.mkv%253Ftoken%253D" + redactJWT + "%2526x%253D1",
			"u=http%253A%252F%252Fx%252Fa.mkv%253Ftoken%253D<redacted>%2526x%253D1"},
		{"a JWT in a path segment",
			"/stremio/resolve/" + redactJWT,
			"/stremio/resolve/<redacted>"},
		{"any case",
			"/a.mkv?Token=" + redactJWT + "&API-KEY=" + redactKey + "&TOKEN=tok-secret-8",
			"/a.mkv?Token=<redacted>&API-KEY=<redacted>&TOKEN=<redacted>"},
		{"the other names of a key",
			"/a.mkv?api_key=" + redactKey + "&apikey=" + redactKey,
			"/a.mkv?api_key=<redacted>&apikey=<redacted>"},
		// URL.Query decodes the name: %74oken is token to thp.
		{"a name percent-encoded",
			"/a.mkv?%74oken=tok-secret-9&%61pi-KEY=" + redactKey + "&x=1",
			"/a.mkv?%74oken=<redacted>&%61pi-KEY=<redacted>&x=1"},
		{"a name percent-encoded inside an encoded URL",
			"/0a1b%2Fa.mkv%3Fx%3D1%26%2574oken%3Dtok-secret-10",
			"/0a1b%2Fa.mkv%3Fx%3D1%26%2574oken%3D<redacted>"},
		{"names that only look like one",
			"/tokenizer=abc/a.mkv?mytoken=abc&tokens=x&api-keys=y&%74okens=z",
			"/tokenizer=abc/a.mkv?mytoken=abc&tokens=x&api-keys=y&%74okens=z"},
		{"nothing to hide",
			"/0a1b/dir/a.mkv~hls/index.m3u8?download=true",
			"/0a1b/dir/a.mkv~hls/index.m3u8?download=true"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := redactURL(c.in); got != c.want {
				t.Errorf("redactURL(%q)\n got %q\nwant %q", c.in, got, c.want)
			}
		})
	}
}

// A token and a key as they look: a JWT, and a key with dashes (thp's).
const (
	redactJWT = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJyb2xlIjoicGFpZCIsInNlc3Npb25JRCI6InMtMSJ9.c2lnbmF0dXJlLXdyb25nLXdyb25n"
	redactKey = "8acbcf1e-732c-4574-a3bf-27e6f85e2eb1"
)

// The access log's line of a request carries its URI, query included, and
// its Referer: 998k seeder lines with an API key on 2026-10-05/06 (Loki), 39k
// of them in the Referer.
func TestAccessLogKeepsNoCredentials(t *testing.T) {
	var buf bytes.Buffer
	accessLog.SetOutput(&buf)
	defer accessLog.SetOutput(os.Stderr)

	r := httptest.NewRequest(http.MethodGet, "/0a1b/dir/a.mkv?api-key=key-secret-1&token=tok-secret-2&download=true", nil)
	r.Header.Set("Referer", "https://site.example/watch?api-key=key-secret-3&token=tok-secret-4")
	r.Header.Set("X-Api-Key", "key-secret-5")
	r.Header.Set("X-Token", "tok-secret-6")
	r.Header.Set("Authorization", "Bearer tok-secret-7")
	newServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).Handler.ServeHTTP(httptest.NewRecorder(), r)

	line := buf.String()
	if !strings.Contains(line, "completed handling request") {
		t.Fatalf("no access log line: %q", line)
	}
	if strings.Contains(line, "secret") {
		t.Errorf("a credential in the access log: %q", line)
	}
	for _, want := range []string{
		"/0a1b/dir/a.mkv?api-key=<redacted>&token=<redacted>&download=true",
		"https://site.example/watch?api-key=<redacted>&token=<redacted>",
	} {
		if !strings.Contains(line, want) {
			t.Errorf("%q is not in the access log line %q", want, line)
		}
	}
}

// The torrent library's own line about a failed announce reaches logrus by the
// service's route (anacrolix_log.go) and carries no part of a private
// tracker's key. Up to the fork's webtor-io/torrent#8 that line's urlKey field
// was the whole announce URL.
