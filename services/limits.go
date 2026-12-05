package services

import (
	"net/http"
	"sync"
	"time"
)

// Limits at the edge: a slow source does not take its pod's neighbours down,
// and one client walking chunks does not multiply the traffic to someone
// else's host or the writes to our shards.

const (
	// sourceSlots is how many requests to sources a pod has open at once,
	// hostSlots how many of them go to one site (links.Site).
	sourceSlots = 64
	hostSlots   = 16
	// sessionSlack is how many bytes more than it was sent a session may
	// have asked of sources.
	sessionSlack = 16 << 20
	// budgetIdle is how long a session's budget is kept without a move.
	budgetIdle = time.Hour
)

// slots counts the requests to sources open on the pod, by site.
type slots struct {
	total, perHost int

	mu     sync.Mutex
	used   int
	bySite map[string]int
}

func newSlots(total, perHost int) *slots {
	return &slots{total: total, perHost: perHost, bySite: map[string]int{}}
}

// try takes a slot of site without waiting; release gives it back and may be
// called more than once.
func (s *slots) try(site string) (release func(), ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.used >= s.total || s.bySite[site] >= s.perHost {
		return nil, false
	}
	s.used++
	s.bySite[site]++
	return sync.OnceFunc(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.used--
		if s.bySite[site]--; s.bySite[site] == 0 {
			delete(s.bySite, site)
		}
	}), true
}

// budget is a session's bytes asked of sources (rx) and sent to it (tx).
type budget struct {
	rx, tx int64
	at     time.Time // the last move
}

// budgets are the sessions' budgets; the zero value is ready.
type budgets struct {
	mu sync.Mutex
	m  map[string]*budget
}

// get is key's budget, made if new and marked as moved; under b.mu.
func (b *budgets) get(key string) *budget {
	if b.m == nil {
		b.m = map[string]*budget{}
	}
	e := b.m[key]
	if e == nil {
		e = &budget{}
		b.m[key] = e
	}
	e.at = time.Now()
	return e
}

// take reports whether the session key may ask a source for n bytes more,
// and counts them if so: at most sessionSlack beyond what it was sent.
func (b *budgets) take(key string, n int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	e := b.get(key)
	if e.rx+n > e.tx+sessionSlack {
		return false
	}
	e.rx += n
	return true
}

// refund gives back n bytes taken for a request the source refused without
// a body.
func (b *budgets) refund(key string, n int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.get(key).rx -= n
}

// sent counts n bytes sent to the session key.
func (b *budgets) sent(key string, n int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.get(key).tx += n
}

// sweep drops the budgets that have not moved for budgetIdle.
func (b *budgets) sweep(now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for k, e := range b.m {
		if now.Sub(e.at) > budgetIdle {
			delete(b.m, k)
		}
	}
}

// sessionKey is the budget of r: THP's X-Session-ID, else the user's, else
// the one budget of everyone without either.
func sessionKey(r *http.Request) string {
	if s := r.Header.Get("X-Session-ID"); s != "" {
		return s
	}
	if u := r.Header.Get("X-Uid"); u != "" {
		return "uid:" + u
	}
	return "anon"
}
