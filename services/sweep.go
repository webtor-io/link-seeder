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

// sweep removes the temp files that chunk downloads left behind, those of a
// pod killed mid-download: <shard>/<link ID>/link/.tmp-* older than
// sweepEvery. The shards are those of GetDir: DATA_DIR ending in * globs its
// shard dirs, any other DATA_DIR is the one dir. Torrent and upload dirs are
// not links' and are left alone.
// The confirmations older than confirmEvery go too: they would be asked
// again anyway; and the session budgets that have not moved for an hour.
func (s *LinkSeeder) sweep(now time.Time) {
	tmps, _ := filepath.Glob(filepath.Join(s.tom.p, links.Prefix+"*", "link", ".tmp-*"))
	for _, p := range tmps {
		if fi, err := os.Lstat(p); err == nil && now.Sub(fi.ModTime()) > sweepEvery {
			_ = os.Remove(p)
		}
	}
	s.budgets.sweep(now)
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, at := range s.confirmed {
		if now.Sub(at) >= confirmEvery {
			delete(s.confirmed, id)
		}
	}
}
