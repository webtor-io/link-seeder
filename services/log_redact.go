// jwtLike copied from torrent-http-proxy 5227056 services/log_redact.go
// (unchanged up to feat/links-e2 2f992a1); param, redactURL and isCredential
// are this repo's own, a single pass in place of thp's two regexps (W2-25).
// redactHook copied from torrent-web-seeder 8715643
// server/services/log_redact.go.

package services

import (
	"net/url"
	"regexp"
	"strings"

	log "github.com/sirupsen/logrus"
)

// Credentials ride in every URL thp serves: a viewer's token (a JWT whose
// claims carry the session, its IP and User-Agent) and the API client's key,
// in the query -- and percent-encoded, once or twice, where a URL is passed
// on inside another (`token%3D...`). thp passes the query on to its
// backends whole.

// param is the start of a query parameter, raw or encoded (`?`, `&`, `;`,
// `%3F`, `%26`, and their double encodings), its name, and `=` in any of
// those encodings -- not its value. thp's URL.Query decodes the name, so a
// name carrying a percent escape (`%74oken=`) is a credential when it
// decodes, once or twice, to one. An escape in a name is that of a letter, a
// digit, `-` or `_`, once or twice encoded: never a separator.
var param = regexp.MustCompile(`(?i)(?:^|[?&;]|%3F|%26|%253F|%2526)((?:[A-Za-z0-9_-]|` + nameEsc + `)+)(?:=|%3D|%253D)`)

const nameEsc = `%(?:25)?(?:[46][1-9A-F]|[57][0-9A]|3[0-9]|2D|5F)`

// jwtLike is a JWT wherever it stands -- a path segment too (a signed link).
var jwtLike = regexp.MustCompile(`eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]*`)

const redacted = "<redacted>"

// redactURL is s as the logs may keep it: the values of its credential
// parameters, and any JWT, replaced by "<redacted>"; everything else as is.
//
// A credential's value runs to the next raw `&`, `;`, `#` or whitespace,
// whatever it is made of (`+`, `/`, escapes), so none of it stays in the
// log; in a URL passed on encoded, that redacts the parameters after it too.
// A parameter that is no credential consumes only its name, so a credential
// nested in its value is still found. One pass over s: the access log
// redacts the request line of every request.
func redactURL(s string) string {
	var b strings.Builder
	last := 0
	for _, m := range param.FindAllStringSubmatchIndex(s, -1) {
		if m[0] < last || !isCredential(s[m[2]:m[3]]) {
			continue
		}
		end := len(s)
		if i := strings.IndexAny(s[m[1]:], "&;# \t\n\f\r"); i >= 0 {
			end = m[1] + i
		}
		if end == m[1] {
			continue
		}
		b.WriteString(s[last:m[1]])
		b.WriteString(redacted)
		last = end
	}
	if last > 0 {
		b.WriteString(s[last:])
		s = b.String()
	}
	return jwtLike.ReplaceAllString(s, redacted)
}

// isCredential tells whether a parameter's name, decoded up to twice, is
// that of a credential.
func isCredential(name string) bool {
	for range 2 {
		if d, err := url.PathUnescape(name); err == nil {
			name = d
		}
	}
	switch strings.ToLower(name) {
	case "token", "api-key", "api_key", "apikey":
		return true
	}
	return false
}

// redactHook runs every string field of a line through redactURL before the
// line is written.
type redactHook struct{}

func (redactHook) Levels() []log.Level { return log.AllLevels }

func (redactHook) Fire(e *log.Entry) error {
	for k, v := range e.Data {
		if s, ok := v.(string); ok {
			e.Data[k] = redactURL(s)
		}
	}
	return nil
}
