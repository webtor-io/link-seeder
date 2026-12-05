package services

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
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
		f.Total, f.Source.Host = e.l.Src.Size, hostOf(e.l)
	}
	if e.store != "" {
		f.Source.State = e.store
	} else {
		f.Completed = s.cached(e.l)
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
// the pod or l's site is free (the check waits, the state stays).
// ponytail: checks at once on a pod are bounded only by the slots (64 a pod,
// 16 a site) and the IDs with a stream open; a ceiling of their own if
// kind="watch" on stage shows them taking slots from reads.
func (s *LinkSeeder) watchCheck(l *link) {
	if !s.src.slots.free(links.Site(hostOf(l))) {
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

// hostOf is the host of l's source.
func hostOf(l *link) string {
	u, err := url.Parse(l.Src.URL)
	if err != nil {
		return ""
	}
	return u.Hostname()
}

// cached is the bytes of l's chunks on the node's disk a read would take:
// of l's version, whole and fresh; 0 while the cache is off. It neither
// makes, locks nor touches the dir, and counts no cache metric.
func (s *LinkSeeder) cached(l *link) int64 {
	if s.cache.Off() {
		return 0
	}
	dir, err := GetDir(s.tom.p, l.ID)
	if err != nil {
		return 0
	}
	ents, err := os.ReadDir(filepath.Join(dir, "link"))
	if err != nil {
		return 0
	}
	var sum int64
	for _, e := range ents {
		num, ok := strings.CutPrefix(e.Name(), l.VK8+".")
		if !ok {
			continue
		}
		// Unsigned and 63 bits: no name reads as a negative chunk.
		n, err := strconv.ParseUint(num, 10, 63)
		if err != nil {
			continue
		}
		if fi, err := e.Info(); err == nil && s.fresh(l, int64(n), fi) {
			sum += chunkLen(l.Src.Size, int64(n))
		}
	}
	return sum
}

// unwrapWriter is the writer under the access log's, which has no Flush of
// its own (torrent-web-seeder stat_web.go:31-39).
func unwrapWriter(w http.ResponseWriter) http.ResponseWriter {
	if h, ok := w.(*logrusmiddleware.Handler); ok {
		return h.ResponseWriter
	}
	return w
}

// writeFrame writes f as a statupdate event.
func writeFrame(w io.Writer, f statFrame) error {
	b, err := json.Marshal(f)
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
		if f := s.frameOf(e); !sent || f != last { // the first frame goes out at once
			if writeFrame(w, f) != nil {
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
			if writeFrame(w, statFrame{Status: 3}) == nil {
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
