package services

import (
	"os"
	"path/filepath"
	"time"

	"github.com/webtor-io/torrent-store/links"
)

// sweepEvery is how often the shards are swept, and how old a temp file of a
// chunk download is when it is taken for no one's: a download lasts at most
// chunkTimeout, on any pod of the node.
const sweepEvery = 10 * time.Minute

// Serve sweeps the shards every sweepEvery until Close.
func (s *LinkSeeder) Serve() error {
	s.scanCache(s.now())
	t := time.NewTicker(sweepEvery)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return nil
		case now := <-t.C:
			s.sweep(now)
		}
	}
}

// Close ends Serve.
func (s *LinkSeeder) Close() {
	close(s.stop)
}

// scanCache removes the chunks older than chunkMaxAge at now, read or not:
// the cache keeps a source's bytes at most a day (W2-24). It then sets
// link_seeder_cache_bytes: the size of the files in <shard>/<link ID>/link
// of each shard, temp files of downloads included. The dirs of torrents and
// uploads are neither swept nor counted.
func (s *LinkSeeder) scanCache(now time.Time) {
	shards, _ := filepath.Glob(s.tom.p)
	for _, shard := range shards {
		var total int64
		files, _ := filepath.Glob(filepath.Join(shard, links.Prefix+"*", "link", "*"))
		for _, p := range files {
			fi, err := os.Lstat(p)
			if err != nil || !fi.Mode().IsRegular() {
				continue
			}
			// A temp file that old is no download's either (chunkTimeout).
			if now.Sub(fi.ModTime()) > chunkMaxAge && os.Remove(p) == nil {
				mt.chunks.WithLabelValues("drop").Inc()
				continue
			}
			total += fi.Size()
		}
		mt.cacheBytes.WithLabelValues(filepath.Base(shard), "chunk").Set(float64(total))
	}
}

// sweep removes the temp files that chunk downloads left behind, those of a
// pod killed mid-download: <shard>/<link ID>/link/.tmp-* older than
// sweepEvery. The shards are those of GetDir: DATA_DIR ending in * globs its
// shard dirs, any other DATA_DIR is the one dir. Torrent and upload dirs are
// not links' and are left alone.
// The confirmations and refusals older than confirmEvery go too: they would
// be asked again anyway, and the matched fps of the IDs left unconfirmed; and
// the session budgets that have not moved for an hour; and the clips'
// locators past locatorTTL, with no Locate in progress or busy holding.
func (s *LinkSeeder) sweep(now time.Time) {
	tmps, _ := filepath.Glob(filepath.Join(s.tom.p, links.Prefix+"*", "link", ".tmp-*"))
	for _, p := range tmps {
		if fi, err := os.Lstat(p); err == nil && now.Sub(fi.ModTime()) > sweepEvery {
			_ = os.Remove(p)
		}
	}
	s.budgets.sweep(now)
	s.scanCache(now)
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, w := range s.writers {
		if now.Sub(w.at) >= writersTTL {
			delete(s.writers, k)
		}
	}
	for id, at := range s.confirmed {
		if now.Sub(at) >= confirmEvery {
			delete(s.confirmed, id)
		}
	}
	for id, r := range s.refused {
		if now.Sub(r.at) >= confirmEvery {
			delete(s.refused, id)
		}
	}
	// A matched fp goes with its ID's confirmation: the map stays as small,
	// and an ID read again later has its edges checked again.
	for id := range s.fpOK {
		if _, ok := s.confirmed[id]; !ok {
			delete(s.fpOK, id)
		}
	}
	for id, e := range s.locs {
		if e.run == nil && !now.Before(e.until) && (e.loc == nil || now.Sub(e.loc.at) >= locatorTTL) {
			delete(s.locs, id)
		}
	}
}
