package services

import (
	"crypto/sha1"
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
	// have asked of sources; the gap closes by sessionDecay bytes a second,
	// never below zero.
	sessionSlack = 16 << 20
	sessionDecay = 1 << 20
	// budgetIdle is how long a session's budget is kept without a move.
	budgetIdle = time.Hour
	// budgetsMax is how many sessions' budgets a pod keeps; a new one past it
	// drops the one that moved longest ago.
	budgetsMax = 100000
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

// free reports whether try would take a slot of site now; it takes none.
func (s *slots) free(site string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.used < s.total && s.bySite[site] < s.perHost
}

// budget is a session's bytes asked of sources (rx) and sent to it (tx),
// and the credit the decay gave it (decayed).
type budget struct {
	rx, tx  int64
	decayed int64
	at      time.Time // the last move: a take that passed, a refund, a send
	closed  time.Time // when the gap last closed by sessionDecay
}

// budgets are the sessions' budgets by sha1 of the session key, so a key's
// length costs nothing; the zero value is ready.
type budgets struct {
	now func() time.Time // nil: time.Now

	mu sync.Mutex
	m  map[[sha1.Size]byte]*budget
}

func (b *budgets) clock() time.Time {
	if b.now != nil {
		return b.now()
	}
	return time.Now()
}

// get is key's budget, its gap rx − tx − decayed closed by sessionDecay a
// second since it last was, or nil; under b.mu. The decay never takes the
// gap below zero: a refund or a send since it last ran first cuts its
// credit to what the gap rx − tx still is, so bytes are not credited twice,
// while bytes really sent keep theirs.
func (b *budgets) get(key string, now time.Time) *budget {
	e := b.m[sha1.Sum([]byte(key))]
	if e == nil {
		return nil
	}
	e.decayed = min(e.decayed, max(0, e.rx-e.tx))
	if gap, d := e.rx-e.tx-e.decayed, now.Sub(e.closed); gap > 0 && d > 0 {
		e.decayed += min(gap, int64(d.Seconds()*sessionDecay))
	}
	e.closed = now
	return e
}

// take reports whether the session key may ask a source for n bytes more,
// and counts them if so: at most sessionSlack beyond what it was sent. Only
// take makes a budget.
func (b *budgets) take(key string, n int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.clock()
	e := b.get(key, now)
	if e == nil {
		if b.m == nil {
			b.m = map[[sha1.Size]byte]*budget{}
		}
		if len(b.m) >= budgetsMax {
			b.dropOldest()
		}
		e = &budget{at: now, closed: now}
		b.m[sha1.Sum([]byte(key))] = e
	}
	if e.rx+n > e.tx+e.decayed+sessionSlack {
		return false // no move: a session refused for budgetIdle goes with the sweep
	}
	e.rx += n
	e.at = now
	return true
}

// dropOldest drops the budget that moved longest ago; under b.mu.
// ponytail: a scan of budgetsMax entries per new session once full; a heap
// by at if floods of sessions show.
func (b *budgets) dropOldest() {
	var old [sha1.Size]byte
	var at time.Time
	for k, e := range b.m {
		if at.IsZero() || e.at.Before(at) {
			old, at = k, e.at
		}
	}
	delete(b.m, old)
}

// refund gives back n bytes taken for a read the source did not send; a
// session without a budget has nothing to give back.
func (b *budgets) refund(key string, n int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.clock()
	if e := b.get(key, now); e != nil {
		e.rx -= n
		e.at = now
	}
}

// sent counts n bytes sent to the session key, if it has a budget: one that
// never asked a source has nothing to count against.
func (b *budgets) sent(key string, n int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.clock()
	if e := b.get(key, now); e != nil {
		e.tx += n
		e.at = now
	}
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

// sessionKey is the budget of r, a read of link id: THP's X-Session-ID, else
// the user's, else the one budget of everyone reading id without either.
func sessionKey(r *http.Request, id string) string {
	if s := r.Header.Get("X-Session-ID"); s != "" {
		return s
	}
	if u := r.Header.Get("X-Uid"); u != "" {
		return "uid:" + u
	}
	return "anon:" + id
}
