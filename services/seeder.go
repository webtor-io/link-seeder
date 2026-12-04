package services

import (
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/urfave/cli"
)

const StreamStallTimeoutFlag = "stream-stall-timeout"

func RegisterSeederFlags(f []cli.Flag) []cli.Flag {
	return append(f,
		cli.StringFlag{
			Name:   DataDirFlag,
			Usage:  "data dir",
			Value:  os.TempDir(),
			EnvVar: "DATA_DIR",
		},
		cli.DurationFlag{
			Name:   StreamStallTimeoutFlag,
			Usage:  "cancel a response that has made no progress for this long (client gone, source dead); 0 disables",
			Value:  10 * time.Minute,
			EnvVar: "STREAM_STALL_TIMEOUT",
		},
	)
}

// LinkSeeder answers THP's requests for link resources. Without a store every
// read is refused 424 off; Task 3 connects the store.
type LinkSeeder struct {
	tom          *TouchMap
	stallTimeout time.Duration
}

func NewLinkSeeder(c *cli.Context, tom *TouchMap) *LinkSeeder {
	return &LinkSeeder{tom: tom, stallTimeout: c.Duration(StreamStallTimeoutFlag)}
}

func (s *LinkSeeder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id := getHash(r)
	if id == "" {
		// THP probes a pod's root: an answer >= 500 takes the pod out for 30 s.
		_, _ = fmt.Fprintln(w, "link-seeder")
		return
	}
	q := r.URL.Query()
	if _, ok := q["stats"]; ok {
		http.NotFound(w, r)
		return
	}
	if _, ok := q["warmup"]; ok {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		return
	}
	if _, ok := q["done"]; ok {
		http.NotFound(w, r)
		return
	}
	refuse(w, http.StatusFailedDependency, "off")
}

// refuse answers a read that is not served: X-Link-Error names the class, and
// every 424 carries Retry-After so a player waits instead of hammering.
func refuse(w http.ResponseWriter, status int, class string) {
	if class != "" {
		w.Header().Set("X-Link-Error", class)
	}
	if status == http.StatusFailedDependency {
		w.Header().Set("Retry-After", "30")
	}
	http.Error(w, http.StatusText(status), status)
}

var sha1R = regexp.MustCompile("^[0-9a-f]{5,40}$")

// getHash copied from torrent-web-seeder 8715643 server/services/web_seeder.go:827-840.
func getHash(r *http.Request) string {
	if r.Header.Get("X-Info-Hash") != "" {
		return r.Header.Get("X-Info-Hash")
	}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) > 0 {
		p := parts[0]
		f := sha1R.Find([]byte(p))
		if f != nil {
			return string(f)
		}
	}
	return ""
}
