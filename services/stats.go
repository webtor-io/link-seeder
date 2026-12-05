package services

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// rateWindow is how many whole seconds source.rate is the mean of.
const rateWindow = 5

// rxSecond is the bytes read from the source in unix second sec.
type rxSecond struct{ sec, n int64 }

// linkStat is the state of the stats streams of one ID on the pod.
type linkStat struct {
	id   string
	refs int                      // under s.statsMu
	rx   [rateWindow + 1]rxSecond // under s.statsMu: bytes read from the source, by unix second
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
