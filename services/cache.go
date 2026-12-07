package services

import (
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"code.cloudfoundry.org/bytefmt"
	"github.com/pkg/errors"
)

// The piece cache: chunk n of a link is <dir>/link/<chunkName(vk8, n)>, the
// whole chunk or nothing (a download is renamed into it once complete). A
// read of the dir holds its .lock, so the cleaner drops the dir only between
// reads; a reader that has a chunk open reads on through its descriptor.

// cacheBudget is PER_TORRENT_CACHE_BUDGET in bytes, read as the seeder
// reads it (torrent-web-seeder 8715643 server/services/torrent_client.go:436-443):
// "" or "0" is no ceiling, GB is 2^30.
func cacheBudget(v string) (int64, error) {
	if v == "" || v == "0" {
		return 0, nil
	}
	b, err := bytefmt.ToBytes(v)
	if err != nil {
		return 0, errors.Wrap(err, "failed to parse per-torrent cache budget flag")
	}
	return int64(b), nil
}

// chunkName names chunk n of the version vk8: the version in the name is a
// cheap check that a chunk is of the descriptor read.
func chunkName(vk8 string, n int64) string {
	return vk8 + "." + strconv.FormatInt(n, 10)
}

// chunkLen is the length of chunk n of a file of size bytes: the last one
// is shorter.
func chunkLen(size, n int64) int64 {
	return min((n+1)*chunkSize, size) - n*chunkSize
}

// chunkCount is the number of chunks of a file of size bytes, for any size
// the source names.
func chunkCount(size int64) int64 {
	n := size / chunkSize
	if size%chunkSize != 0 {
		n++
	}
	return n
}

// keep reports whether a download of l starting for r is renamed into its
// chunk once complete: the cache is on, the read is not Vault's (its pledge
// must not put a whole file on the shard), the source allows storing, it is
// not a clip without a strong ETag of its format (a new locator may serve
// another encoding of the same length, and chunks of both would mix: measure
// 4.0, finding 4), and the chunks of the ID are below
// PER_TORRENT_CACHE_BUDGET. Past the ceiling a miss goes through a temp file
// removed after the answer.
func (s *LinkSeeder) keep(l *link, r *http.Request, dir string) bool {
	if s.cache.Off() || r.Header.Get("X-Role") == "vault" || l.NoStore || (l.Clip != nil && l.Src.ETag == "") {
		return false
	}
	if s.budget == 0 {
		return true
	}
	ents, err := os.ReadDir(filepath.Join(dir, "link"))
	if err != nil {
		return false
	}
	var chunks int64
	for _, e := range ents {
		if !strings.HasPrefix(e.Name(), ".tmp-") {
			chunks++
		}
	}
	return chunks*chunkSize < s.budget
}

// noStore reports whether a source's answer forbids keeping it: no-store or
// private in Cache-Control, read as m2t reads it (magnet2torrent
// server/probe_media.go:146-166). Its max-age is not read: the descriptor's
// is.
func noStore(h http.Header) bool {
	for d := range strings.SplitSeq(strings.Join(h.Values("Cache-Control"), ","), ",") {
		name, _, _ := strings.Cut(d, "=")
		switch strings.ToLower(strings.TrimSpace(name)) {
		case "no-store", "private":
			return true
		}
	}
	return false
}

// chunkMaxAge is how long a chunk on disk is read, by its mtime; the
// descriptor's max-age shortens it.
const chunkMaxAge = 24 * time.Hour

// hit is chunk n of l open from disk, or nil: the cache is off, the chunk is
// not there, it is older than chunkMaxAge or the descriptor's max-age, or its
// size is not the chunk's (cut short by a power loss, no fsync); an old or
// short chunk is removed and fetched again.
func (s *LinkSeeder) hit(l *link, dir string, n int64) *os.File {
	miss := mt.chunks.WithLabelValues("miss")
	if s.cache.Off() {
		miss.Inc()
		return nil
	}
	p := filepath.Join(dir, "link", chunkName(l.VK8, n))
	f, err := os.Open(p)
	if err != nil {
		miss.Inc()
		return nil
	}
	if fi, err := f.Stat(); err != nil || !s.fresh(l, n, fi) {
		_ = f.Close()
		_ = os.Remove(p)
		mt.chunks.WithLabelValues("drop").Inc()
		miss.Inc()
		return nil
	}
	mt.chunks.WithLabelValues("hit").Inc()
	return f
}

// fresh reports whether fi, chunk n of l on disk, may be read: its length is
// the chunk's, and it is no older than chunkMaxAge or the descriptor's max-age.
func (s *LinkSeeder) fresh(l *link, n int64, fi os.FileInfo) bool {
	maxAge := chunkMaxAge
	if l.MaxAge > 0 {
		maxAge = min(maxAge, l.MaxAge)
	}
	return fi.Size() == chunkLen(l.Src.Size, n) && s.now().Sub(fi.ModTime()) <= maxAge
}
