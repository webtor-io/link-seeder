// credentialParam, jwtLike and redactURL copied from torrent-http-proxy
// 5227056 services/log_redact.go (unchanged up to feat/links-e2 2f992a1),
// except the value, which here runs to the next raw separator (W2-25);
// encodedParam is this repo's own. redactHook copied from torrent-web-seeder
// 8715643 server/services/log_redact.go.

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

// credentialParam is a credential parameter and its value: the name at the
// start of a query parameter, raw or encoded (`?`, `&`, `%3F`, `%26`, and
// their double encodings), then `=` in any of those encodings. The value
// runs to the next raw `&`, `;`, `#` or whitespace, whatever it is made of
// (`+`, `/`, escapes), so none of it stays in the log; in a URL passed on
// encoded, that redacts the parameters after it too.
var credentialParam = regexp.MustCompile(`(?i)((?:^|[?&;]|%3F|%26|%253F|%2526)(?:token|api-key|api_key|apikey)(?:=|%3D|%253D))[^&;#\s]+`)

// encodedParam is a parameter whose name carries a percent escape
// (`%74oken=`): thp's URL.Query decodes the name, so it is a credential when
// its name decodes, once or twice, to one. An escape in the name is that of
// a letter, a digit, `-` or `_`, once or twice encoded: never a separator.
var encodedParam = regexp.MustCompile(`(?i)((?:^|[?&;]|%3F|%26|%253F|%2526)((?:[A-Za-z0-9_-]|` + nameEsc + `)*` + nameEsc + `(?:[A-Za-z0-9_-]|` + nameEsc + `)*)(?:=|%3D|%253D))[^&;#\s]+`)

const nameEsc = `%(?:25)?(?:[46][1-9A-F]|[57][0-9A]|3[0-9]|2D|5F)`

// jwtLike is a JWT wherever it stands -- a path segment too (a signed link).
var jwtLike = regexp.MustCompile(`eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]*`)

const redacted = "<redacted>"

// redactURL is s as the logs may keep it: the values of its credential
// parameters, and any JWT, replaced by "<redacted>"; everything else as is.
func redactURL(s string) string {
	s = credentialParam.ReplaceAllString(s, "${1}"+redacted)
	return jwtLike.ReplaceAllString(redactEncoded(s), redacted)
}

// redactEncoded redacts the values of s's parameters whose encoded names
// decode to a credential's. The value of one that does not runs over the
// encoded parameters after it, so it is looked at again.
func redactEncoded(s string) string {
	return encodedParam.ReplaceAllStringFunc(s, func(m string) string {
		g := encodedParam.FindStringSubmatch(m)
		name := g[2]
		for range 2 {
			if d, err := url.PathUnescape(name); err == nil {
				name = d
			}
		}
		switch strings.ToLower(name) {
		case "token", "api-key", "api_key", "apikey":
			return g[1] + redacted
		}
		return g[1] + redactEncoded(m[len(g[1]):])
	})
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
