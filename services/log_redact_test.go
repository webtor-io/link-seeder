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
	"time"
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
		// Encoded, the value runs to the next raw separator: the parameters
		// after it go with it (over-redacted by intent, W2-25).
		{"a URL passed on, encoded once",
			"/0a1b%2Fa.mkv%3Fapi-key%3D" + redactKey + "%26download%3Dtrue%26token%3D" + redactJWT,
			"/0a1b%2Fa.mkv%3Fapi-key%3D<redacted>"},
		{"encoded once, then a raw parameter",
			"/0a1b%2Fa.mkv%3Fx%3D1%26token%3D" + redactJWT + "%26y%3D2&download=true",
			"/0a1b%2Fa.mkv%3Fx%3D1%26token%3D<redacted>&download=true"},
		{"encoded twice",
			"u=http%253A%252F%252Fx%252Fa.mkv%253Ftoken%253D" + redactJWT + "%2526x%253D1",
			"u=http%253A%252F%252Fx%252Fa.mkv%253Ftoken%253D<redacted>"},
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
		// A parameter with an encoded name that is no credential spans the
		// encoded ones after it: those are looked at too.
		{"a credential after an encoded name inside an encoded URL",
			"/0a1b%2Fa.mkv%3F%78%3D1%26%2574oken%3Dtok-secret-17&x=1",
			"/0a1b%2Fa.mkv%3F%78%3D1%26%2574oken%3D<redacted>&x=1"},
		{"a credential nested in the value of one that is not",
			"/0a1b/a.mkv?x=1&u=%2Fa%3F%2574oken%3Dtok-secret-18&y=2",
			"/0a1b/a.mkv?x=1&u=%2Fa%3F%2574oken%3D<redacted>&y=2"},
		{"names that only look like one",
			"/tokenizer=abc/a.mkv?mytoken=abc&tokens=x&api-keys=y&%74okens=z",
			"/tokenizer=abc/a.mkv?mytoken=abc&tokens=x&api-keys=y&%74okens=z"},
		// The value runs to the next raw separator, whatever it is made of.
		{"a value with escapes, + and /",
			"/a.mkv?token=tok%38secret%2D11%2Bx+y/z&api-key=key/secret+12%2B&x=1",
			"/a.mkv?token=<redacted>&api-key=<redacted>&x=1"},
		{"a value up to ; # or a space",
			"GET /a.mkv?api-key=key+secret%2B13;x=1&token=tok/secret-14#frag&token=tok+secret-15 HTTP/1.1",
			"GET /a.mkv?api-key=<redacted>;x=1&token=<redacted>#frag&token=<redacted> HTTP/1.1"},
		{"a name percent-encoded, a value with escapes",
			"/a.mkv?%74oken=tok%2Bsecret+16/x&x=1",
			"/a.mkv?%74oken=<redacted>&x=1"},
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

// raceSlowdown scales the time bounds below under -race (race_test.go).
var raceSlowdown time.Duration = 1

// Encoded parameters that are no credential cost one pass, not one each: the
// access log redacts the request line of every request, and ingress lets one
// through up to 128 KiB (a1540a2 took 33 s on this input, this 7 ms).
func TestRedactURLIsLinear(t *testing.T) {
	for _, c := range []struct {
		size  int
		bound time.Duration
	}{{128 << 10, 100 * time.Millisecond}, {1 << 20, time.Second}} {
		in := "/0a1b/a.mkv?x=1&u=%2Fa%3F" + strings.Repeat("%78%3D1%26", c.size/10)
		start := time.Now()
		got := redactURL(in)
		if d := time.Since(start); d > c.bound*raceSlowdown {
			t.Errorf("%d bytes redacted in %v, want under %v", len(in), d, c.bound*raceSlowdown)
		}
		if got != in {
			t.Errorf("%d bytes: nothing to hide, but the line changed", len(in))
		}
	}
}
