package services

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	logrusmiddleware "github.com/bakins/logrus-middleware"
	"github.com/webtor-io/torrent-store/links"
)

// rateWindow is how many whole seconds source.rate is the mean of.
const rateWindow = 5

const (
	statsPing = 10 * time.Second // an event: ping
	statsMax  = 30 * time.Minute // a stream's life
)

// rxSecond is the bytes read from the source in unix second sec.
type rxSecond struct{ sec, n int64 }

// statFrame is a statupdate frame of the stats stream: every field always,
// as the seeder's.
type statFrame struct {
	Total     int64      `json:"total"`
	Completed int64      `json:"completed"`
	Peers     int        `json:"peers"`
	Seeders   int        `json:"seeders"`
	Leechers  int        `json:"leechers"`
	Status    int        `json:"status"`
	Live      bool       `json:"live"`
	Source    sourceStat `json:"source"`
	// chunks is the file's chunks a read would take from the node's disk
	// (cached), one byte a chunk, '1' or '0'; "" while the size is not known
	// or past maxPieces chunks. Not sent as is: each stream sends it as
	// pieces, a diff of its own.
	chunks string
}

// maxPieces is the most chunks a frame's pieces go to: a 256 GiB file, a
// first frame of ~3 MB, as the seeder's of 64k pieces. The size is the
// source's word, and the bitmap and the first frame grow with it; a larger
// file has no pieces, web-ui draws its divider.
// ponytail: a cap, not a coarser bar; cells of several chunks if files over
// 256 GiB turn up.
const maxPieces = 1 << 16

// noChunks is the chunks of a file of size bytes, none complete: "" past
// maxPieces.
func noChunks(size int64) string {
	if n := chunkCount(size); n <= maxPieces {
		return strings.Repeat("0", int(n))
	}
	return ""
}

// piece is one chunk of the file in a frame's pieces, in the seeder's form
// (torrent-web-seeder proto Piece): priority is always 0, none.
type piece struct {
	Position int64 `json:"position"`
	Complete bool  `json:"complete"`
	Priority int   `json:"priority"`
}

// statMsg is a frame as a stream sends it: with the pieces of the chunks
// that changed since its last frame.
type statMsg struct {
	statFrame
	Pieces []piece `json:"pieces"`
}

// pieces are the chunks whose state in chunks is not the one in last, the
// chunks of a stream's last frame: every chunk after "".
func pieces(chunks, last string) []piece {
	var ps []piece
	for n := range len(chunks) {
		if n >= len(last) || chunks[n] != last[n] {
			ps = append(ps, piece{Position: int64(n), Complete: chunks[n] == '1'})
		}
	}
	return ps
}

// sourceStat is the frame's word on the link's source.
type sourceStat struct {
	Host      string `json:"host"`
	State     string `json:"state"`
	Rate      int64  `json:"rate"`
	CheckedAt int64  `json:"checked_at"`
}

// linkStat is the state of the stats streams of one ID on the pod.
type linkStat struct {
	id   string
	refs int                      // under s.statsMu
	rx   [rateWindow + 1]rxSecond // under s.statsMu: bytes read from the source, by unix second

	// Under mu, the frame's computation: one per ID for all its streams.
	mu    sync.Mutex
	at    time.Time // when frame was computed
	frame statFrame
	l     *link // the last descriptor: host and size stay when the store refuses
	// The store's refusal, held linkStoreTTL from storeAt.
	store   string
	storeAt time.Time
	// The source's last answer seen: it only moves forward, so a sweep of the
	// answer does not take the frame back to "".
	state    string
	answerAt time.Time
}

// openStat counts one more stats stream of id in and is the ID's one entry.
func (s *LinkSeeder) openStat(id string) *linkStat {
	s.statsMu.Lock()
	defer s.statsMu.Unlock()
	e := s.stats[id]
	if e == nil {
		e = &linkStat{id: id}
		s.stats[id] = e
	}
	e.refs++
	return e
}

// closeStat counts a stats stream of id out; the last one drops the entry.
func (s *LinkSeeder) closeStat(id string) {
	s.statsMu.Lock()
	defer s.statsMu.Unlock()
	if e := s.stats[id]; e != nil {
		if e.refs--; e.refs == 0 {
			delete(s.stats, id)
		}
	}
}

// rx counts n bytes read from id's source: in the rx metric, and in the
// ID's second when a stats stream of it is open.
func (s *LinkSeeder) rx(id string, n int) {
	mt.bytes.WithLabelValues("rx", "source", "self").Add(float64(n))
	s.statsMu.Lock()
	defer s.statsMu.Unlock()
	e := s.stats[id]
	if e == nil {
		return
	}
	// rateWindow+1 cells: the second being counted never shares a cell with
	// the window rate reads.
	sec := s.now().Unix()
	b := &e.rx[sec%(rateWindow+1)]
	if b.sec != sec {
		*b = rxSecond{sec: sec}
	}
	b.n += int64(n)
}

// rate is e's bytes/s read from the source over the rateWindow whole
// seconds before now.
func (s *LinkSeeder) rate(e *linkStat) int64 {
	s.statsMu.Lock()
	defer s.statsMu.Unlock()
	now, sum := s.now().Unix(), int64(0)
	for _, b := range e.rx {
		if d := now - b.sec; d >= 1 && d <= rateWindow {
			sum += b.n
		}
	}
	return sum / rateWindow
}

// frameOf is e's frame, computed at most once a second. A refusal of the
// store is asked again only after linkStoreTTL, and with one neither the disk
// nor the source is looked at. Else the source is checked once its last
// answer on the pod, a read's or a check's, a refusal too, is confirmEvery
// old; the frame does not wait for the check.
func (s *LinkSeeder) frameOf(e *linkStat) statFrame {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := s.now()
	if now.Sub(e.at) < time.Second {
		return e.frame
	}
	if e.store == "" || now.Sub(e.storeAt) >= linkStoreTTL {
		if l, err := s.lsm.Get(e.id); err != nil {
			e.store, e.storeAt = storeClass(err), now
		} else {
			e.store, e.l = "", l
		}
	}
	if st, at := s.lastAnswer(e.id); !at.Before(e.answerAt) {
		e.state, e.answerAt = st, at
	}
	f := statFrame{Status: 1, Source: sourceStat{State: e.state, Rate: s.rate(e)}}
	if !e.answerAt.IsZero() {
		f.Source.CheckedAt = e.answerAt.Unix()
	}
	if e.l != nil {
		f.Total, f.Source.Host = e.l.Src.Size, e.l.Host
	}
	if e.store != "" {
		f.Source.State = e.store
		if e.l != nil {
			f.chunks = noChunks(e.l.Src.Size)
		}
	} else {
		f.Completed, f.chunks = s.cached(e.l)
		if now.Sub(e.answerAt) >= confirmEvery {
			s.watchCheck(e.l)
		}
	}
	e.at, e.frame = now, f
	return f
}

// watchCheck starts a stats stream's check of l's source, counted kind
// watch, on a deadline of its own (s.chunkTimeout, as fpChecked's): unless
// one is in progress on the pod, whichever stream started it, or no slot of
// the pod or l's site is free (the check waits, the state stays). A clip's
// source is the CDN of its locator in memory, and without one the state
// stays too: ?stats never locates.
// ponytail: checks at once on a pod are bounded only by the slots (64 a pod,
// 16 a site) and the IDs with a stream open; a ceiling of their own if
// kind="watch" on stage shows them taking slots from reads.
func (s *LinkSeeder) watchCheck(l *link) {
	site := links.Site(l.Host)
	if l.Clip != nil {
		loc := s.peekLocator(l.ID)
		if loc == nil {
			return
		}
		site = links.Site(loc.host)
	}
	if !s.src.slots.free(site) {
		return
	}
	s.mu.Lock()
	out := s.watching[l.ID]
	s.watching[l.ID] = true
	s.mu.Unlock()
	if out {
		return
	}
	dir, _ := GetDir(s.tom.p, l.ID)
	s.checks.Add(1)
	go func() {
		defer s.checks.Done()
		ctx, cancel := context.WithTimeout(context.Background(), s.chunkTimeout)
		defer cancel()
		s.askVersion(ctx, "watch", l, dir) // its answer is kept before the mark goes
		s.mu.Lock()
		delete(s.watching, l.ID)
		s.mu.Unlock()
	}()
}

// cached is l's chunks on the node's disk a read would take: of l's
// version, whole and fresh; none while the cache is off. sum is their bytes,
// done one byte a chunk of the file, '1' for them, else '0' ("" past
// maxPieces). It neither makes, locks nor touches the dir, and counts no
// cache metric.
func (s *LinkSeeder) cached(l *link) (sum int64, done string) {
	count, bits := chunkCount(l.Src.Size), []byte(noChunks(l.Src.Size))
	if s.cache.Off() {
		return 0, string(bits)
	}
	dir, err := GetDir(s.tom.p, l.ID)
	if err != nil {
		return 0, string(bits)
	}
	ents, err := os.ReadDir(filepath.Join(dir, "link"))
	if err != nil {
		return 0, string(bits)
	}
	for _, e := range ents {
		num, ok := strings.CutPrefix(e.Name(), l.VK8+".")
		if !ok {
			continue
		}
		// Unsigned and 63 bits: no name reads as a negative chunk.
		n, err := strconv.ParseUint(num, 10, 63)
		if err != nil || n >= uint64(count) {
			continue
		}
		if fi, err := e.Info(); err == nil && s.fresh(l, int64(n), fi) {
			sum += chunkLen(l.Src.Size, int64(n))
			if len(bits) > 0 {
				bits[n] = '1'
			}
		}
	}
	return sum, string(bits)
}

// unwrapWriter is the writer under the access log's, which has no Flush of
// its own (torrent-web-seeder stat_web.go:31-39).
func unwrapWriter(w http.ResponseWriter) http.ResponseWriter {
	if h, ok := w.(*logrusmiddleware.Handler); ok {
		return h.ResponseWriter
	}
	return w
}

// writeFrame writes f as a statupdate event with pieces ps.
func writeFrame(w io.Writer, f statFrame, ps []piece) error {
	b, err := json.Marshal(statMsg{f, ps})
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "event: statupdate\ndata: %s\n\n", b)
	return err
}

// serveStats answers ?stats of id: 200 and an SSE stream of its frame, at
// once and then on a change (checked every statsTick), a ping every
// statsPing, until the client leaves, statsMax, or CloseStats (a last frame
// of status 3). A refusal is a frame too, never a 404: web-ui reads a 404 as
// cached whole.
func (s *LinkSeeder) serveStats(w http.ResponseWriter, r *http.Request, id string) {
	flush := func() {}
	if f, ok := unwrapWriter(w).(http.Flusher); ok {
		flush = f.Flush
	}
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache, no-store, no-transform")
	h.Set("X-Accel-Buffering", "no") // THP does not set it, and nginx would hold the frames
	w.WriteHeader(http.StatusOK)
	e := s.openStat(id)
	defer s.closeStat(id)
	tick := time.NewTicker(s.statsTick)
	defer tick.Stop()
	start := s.now()
	pinged, last, sent := start, statFrame{}, false
	for {
		now := s.now()
		// The first frame goes out at once, and a change of chunks alone is a
		// change: the frame carries the stream's own diff of them.
		if f := s.frameOf(e); !sent || f != last {
			if writeFrame(w, f, pieces(f.chunks, last.chunks)) != nil {
				return
			}
			last, sent = f, true
			flush()
		}
		if now.Sub(pinged) >= statsPing {
			if _, err := fmt.Fprintf(w, "event: ping\ndata: %d\n\n", now.Unix()); err != nil {
				return
			}
			pinged = now
			flush()
		}
		if now.Sub(start) >= statsMax {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-s.statsDone:
			if writeFrame(w, statFrame{Status: 3}, nil) == nil {
				flush()
			}
			return
		case <-tick.C:
		}
	}
}

// CloseStats ends every stats stream with a frame of status 3, the
// seeder's TERMINATED: web-ui skips it and reopens on another pod. It is
// called before the web server drains (Web.Close), or the streams would
// hold the drain for WEB_SHUTDOWN_TIMEOUT. Safe to call twice.
func (s *LinkSeeder) CloseStats() {
	s.statsOnce.Do(func() { close(s.statsDone) })
}
