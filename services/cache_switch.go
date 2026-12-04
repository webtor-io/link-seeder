package services

import (
	"errors"
	"io/fs"
	"os"
	"strings"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
	"github.com/urfave/cli"
	"github.com/webtor-io/torrent-store/links"
)

const CacheFileFlag = "link-cache-file"

func RegisterCacheFlags(f []cli.Flag) []cli.Flag {
	return append(f, cli.StringFlag{
		Name:   CacheFileFlag,
		EnvVar: "LINK_CACHE_FILE",
		Usage:  "file of the cache switch (key cache of ConfigMap links), re-read every 30s; off turns the piece cache off, anything else or no file leaves it on",
	})
}

// cacheSwitch is the file that turns the piece cache off without a restart,
// read again every links.DenyReload, as links.DenyFile reads LINK_DENY_HOSTS.
type cacheSwitch struct {
	path string
	now  func() time.Time

	mu     sync.Mutex
	loaded bool
	at     time.Time
	off    bool
}

// newCacheSwitch reads path lazily; "" is nil, which keeps the cache on. now
// nil is time.Now.
func newCacheSwitch(path string, now func() time.Time) *cacheSwitch {
	if path == "" {
		return nil
	}
	if now == nil {
		now = time.Now
	}
	return &cacheSwitch{path: path, now: now}
}

// NewCacheSwitch is the switch of LINK_CACHE_FILE; it logs the start line of
// that dependency.
func NewCacheSwitch(c *cli.Context) *cacheSwitch {
	cs := newCacheSwitch(c.String(CacheFileFlag), nil)
	if cs == nil {
		log.Info("link cache switch: off, LINK_CACHE_FILE is not set (the cache is on)")
	} else {
		log.Infof("link cache switch: %s, re-read every %v", cs.path, links.DenyReload)
	}
	return cs
}

// Off reports whether the file says off (white space and case aside). A
// missing file is on: a key removed from the ConfigMap turns the cache back
// on. Any other error keeps the value read before.
func (c *cacheSwitch) Off() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if now := c.now(); !c.loaded || now.Sub(c.at) >= links.DenyReload {
		c.loaded, c.at = true, now
		b, err := os.ReadFile(c.path)
		switch {
		case err == nil:
			c.off = strings.EqualFold(strings.TrimSpace(string(b)), "off")
		case errors.Is(err, fs.ErrNotExist):
			c.off = false
		default:
			log.WithError(err).Warn("failed to read the link cache switch, keeping the value read before")
		}
	}
	return c.off
}
