package services

import (
	"context"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	log "github.com/sirupsen/logrus"
	lrp "github.com/webtor-io/link-resolver/proto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The values of the clips contract (§1.3, §1.4, §3.3).
const (
	locatorTTL        = 30 * time.Minute
	locateTimeout     = 35 * time.Second
	locateBusyRetry   = 900 * time.Second // Retry-After of rate_limited; the cap of retry_after
	locateBusyDefault = 30 * time.Second  // resolver_busy or platform_breaker without a readable retry_after
)

// How long a refusal of Locate other than busy answers every read of the ID
// on the pod without a call: each call is an engine run that spends the
// platform's budget (ruling R20).
const (
	locateHold            = 60 * time.Second
	locateHoldUnreachable = 30 * time.Second
)

// locatorHeaders are the headers of a locator a read carries; any other is dropped.
var locatorHeaders = []string{"User-Agent", "Referer", "Origin", "Accept", "Accept-Language", "Sec-Fetch-Mode"}

// locateClasses is the X-Link-Error of each refusal class of Locate
// (contract §1.3, column link-seeder); any other class, norange (Resolve's
// only) and a later resolver's among them, is unreachable. A platform's
// refused (its 403) is one post's: it opens no breaker on its own (ruling
// R18), so it is denied, not busy; signed is a page a secret pattern now
// matches (R19).
var locateClasses = map[string]string{
	"unsupported": classGone, "unavailable": classGone, "login": classGone, "geo": classGone,
	"no_format": classChanged, "local": classRefused, "signed": classRefused, "off": classOff,
	"refused": classDenied, "rate_limited": classBusy,
}

// classStale is a stats check of a clip that asked no one: no live locator
// in memory, or its CDN refused the one there, which is then dropped. Never
// an X-Link-Error, never kept.
const classStale = "stale"

// locator is where a clip's bytes are served now: Locate's answer. Never logged.
type locator struct {
	url    string
	host   string      // url's host: the one host its cookie goes to
	header http.Header // locatorHeaders only, canonical keys
	cookie string      // the Cookie header for host; "" none
	at     time.Time   // when Locate answered
	thumb  string      // the post's picture; "" none
	poster *posterOnce // poster.jpg read through thumb, once
}

// locEntry is a clip's locator state on the pod, by ID, under s.mu.
type locEntry struct {
	loc   *locator   // nil: none in memory
	run   *locateRun // the Locate in progress
	held  string     // Locate's last refusal: every read's answer before until, without a call
	until time.Time
}

// locateRun is a Locate in progress; loc and class are set before done closes.
type locateRun struct {
	done  chan struct{}
	loc   *locator
	class string
}

// locateAnswer reads Locate's answer at now: the locator, or the refusal's
// X-Link-Error class and how long it holds for the ID.
func locateAnswer(reply *lrp.LocateReply, err error, now time.Time) (loc *locator, class string, hold time.Duration) {
	if err != nil {
		st, _ := status.FromError(err)
		if st.Code() != codes.ResourceExhausted {
			return nil, classUnreachable, locateHoldUnreachable
		}
		for _, d := range st.Details() {
			if e, ok := d.(*errdetails.ErrorInfo); ok && e.GetDomain() == "link-resolver" &&
				(e.GetReason() == "resolver_busy" || e.GetReason() == "platform_breaker") {
				return nil, classBusy, busyRetry(e.GetMetadata()["retry_after"])
			}
		}
		return nil, classUnreachable, locateHoldUnreachable
	}
	if r := reply.GetRefusal(); r != nil {
		class, ok := locateClasses[r.GetClass()]
		switch {
		case !ok:
			return nil, classUnreachable, locateHoldUnreachable
		case class == classBusy:
			return nil, class, locateBusyRetry
		}
		return nil, class, locateHold
	}
	l := reply.GetLocator() // nil, an empty reply among them, reads as no host
	u, perr := url.Parse(l.GetUrl())
	if perr != nil || u.Hostname() == "" {
		return nil, classUnreachable, locateHoldUnreachable
	}
	h := http.Header{}
	for k, v := range l.GetHeaders() {
		if k = http.CanonicalHeaderKey(k); slices.Contains(locatorHeaders, k) {
			h.Set(k, v)
		}
	}
	return &locator{url: l.GetUrl(), host: u.Hostname(), header: h, cookie: l.GetCookie(), at: now,
		thumb: l.GetThumb(), poster: new(posterOnce)}, "", 0
}

// busyRetry is retry_after of the resolver's busy: whole seconds up to
// locateBusyRetry, locateBusyDefault unless a positive number.
func busyRetry(s string) time.Duration {
	n, err := strconv.Atoi(s)
	if err != nil || n <= 0 {
		return locateBusyDefault
	}
	return time.Duration(min(n, int(locateBusyRetry/time.Second))) * time.Second
}

// locatorOf is l's locator: the one in memory younger than locatorTTL unless
// it is stale, else a new one from Locate, one per ID at a time, which every
// caller waits for until its ctx is done (unreachable). located: the answer
// is of a Locate made during this call. class: Locate's refusal as
// X-Link-Error, also while Locate's refusal holds, without a call.
func (s *LinkSeeder) locatorOf(ctx context.Context, l *link, stale *locator) (loc *locator, located bool, class string) {
	s.mu.Lock()
	e := s.locs[l.ID]
	if e == nil {
		e = &locEntry{}
		s.locs[l.ID] = e
	}
	now := s.now()
	if e.loc != nil && e.loc != stale && now.Sub(e.loc.at) < locatorTTL {
		loc = e.loc
		s.mu.Unlock()
		return loc, false, ""
	}
	e.loc = nil
	run := e.run
	if run == nil {
		if now.Before(e.until) {
			s.mu.Unlock()
			return nil, false, e.held
		}
		run = &locateRun{done: make(chan struct{})}
		e.run = run
		s.checks.Add(1)
		go s.runLocate(l, e, run)
	}
	s.mu.Unlock()
	// ponytail: a cold Locate counts against the chunk's 30 s (chunkTimeout); its own deadline if 4.10 shows it
	select {
	case <-run.done:
		return run.loc, true, run.class
	case <-ctx.Done():
		return nil, false, classUnreachable
	}
}

// runLocate asks Locate for l on a deadline of its own, so a reader who
// leaves does not end it for the others, and keeps the answer in e.
func (s *LinkSeeder) runLocate(l *link, e *locEntry, run *locateRun) {
	defer s.checks.Done()
	ctx, cancel := context.WithTimeout(context.Background(), locateTimeout)
	defer cancel()
	c := l.Clip
	reply, err := s.locate(ctx, &lrp.LocateRequest{Plat: c.Plat, Page: c.Page, Key: c.Key, Item: int32(c.Item), Fmt: c.Fmt})
	loc, class, hold := locateAnswer(reply, err, s.now())
	mt.locate.WithLabelValues(upstreamOutcome(class)).Inc()
	if class != "" {
		log.WithFields(log.Fields{"id": l.ID, "class": class, "refusal": reply.GetRefusal().GetClass(),
			"code": status.Code(err).String()}).Warn("refused a clip locator")
	}
	s.mu.Lock()
	e.run, e.loc = nil, loc
	e.held, e.until = class, s.now().Add(hold)
	run.loc, run.class = loc, class
	s.mu.Unlock()
	close(run.done)
}

// peekLocator is id's locator in memory younger than locatorTTL, or nil; it never locates.
func (s *LinkSeeder) peekLocator(id string) *locator {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.locs[id]; e != nil && e.loc != nil && s.now().Sub(e.loc.at) < locatorTTL {
		return e.loc
	}
	return nil
}

// dropLocator forgets loc if it is still id's.
func (s *LinkSeeder) dropLocator(id string, loc *locator) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.locs[id]; e != nil && e.loc == loc {
		e.loc = nil
	}
}

// fetchLink is s.src.fetch of bytes [start, end] of l: of a file at its
// address, of a clip at its locator (locatorOf). A CDN's gone or denied on
// a locator not located during this call may be its expiry: it is located
// once more and asked once more, and the second answer stands. A stats
// stream's check (watch) of a clip never locates: it asks the CDN of the
// locator in memory (peekLocator), and is stale without one or when that
// CDN answers gone or denied, which drops the locator.
//
// No chunk past 0 of a version whose edges never matched its fp is let out,
// nor kept for other readers (S2), nor an exact read of an unpinned clip:
// its request waits for fpChecked, once per ID, and of an unpinned clip once
// per locator, at the locator the bytes are then asked from; a refusal of
// that check answers as the request's would. An unpinned clip's other
// encoding passes the same length and Last-Modified, so unlike a file's or a
// pinned clip's validator they do not hold its exact reads to one version.
// pin is the locator of an unpinned clip's answer, nil for any other link.
func (s *LinkSeeder) fetchLink(ctx context.Context, kind string, l *link, start, end int64) (resp *http.Response, pin *locator, class string) {
	resp, pin, _, class = s.fetchFrom(ctx, kind, l, start, end, nil)
	return resp, pin, class
}

// fetchFrom is fetchLink once stale, a clip's locator in memory, answered
// gone or denied (nil: none did): it is located once more, and the answer
// stands. final: a gone or denied about the answer stands too, as its
// locator was located during this call or stale was given.
func (s *LinkSeeder) fetchFrom(ctx context.Context, kind string, l *link, start, end int64, stale *locator) (resp *http.Response, pin *locator, final bool, class string) {
	gate := kind == "chunk" && start > 0 || kind == "exact" && l.unpinned()
	if gate && !l.unpinned() {
		if class = s.fpChecked(ctx, l, nil); class != "" {
			return nil, nil, false, class
		}
	}
	if l.Clip == nil {
		resp, class = s.src.fetch(ctx, kind, l.Src, start, end)
		return resp, nil, false, class
	}
	if kind == "watch" {
		loc := s.peekLocator(l.ID)
		if loc == nil {
			return nil, nil, false, classStale
		}
		resp, class = s.fetchAt(ctx, kind, l, loc, start, end)
		if class == classGone || class == classDenied {
			s.dropLocator(l.ID, loc)
			return nil, nil, false, classStale
		}
		return resp, nil, false, class
	}
	for {
		loc, located, class := s.locatorOf(ctx, l, stale)
		if class != "" {
			return nil, nil, false, class
		}
		if l.unpinned() {
			pin = loc
			if gate {
				class = s.fpChecked(ctx, l, pin)
			}
		}
		if class == "" {
			resp, class = s.fetchAt(ctx, kind, l, loc, start, end)
		}
		final = located || stale != nil
		if class != classGone && class != classDenied || final {
			return resp, pin, final, class
		}
		stale = loc
	}
}

// fetchAt is s.src.fetch of bytes [start, end] of a clip l at loc; with loc
// nil, it is fetchLink's.
func (s *LinkSeeder) fetchAt(ctx context.Context, kind string, l *link, loc *locator, start, end int64) (*http.Response, string) {
	if loc == nil {
		resp, _, class := s.fetchLink(ctx, kind, l, start, end)
		return resp, class
	}
	src := l.Src
	src.URL, src.Loc = loc.url, loc
	return s.src.fetch(ctx, kind, src, start, end)
}

// locateRetry is the seconds, rounded up, until id may be located again
// after Locate answered busy; 0: none.
func (s *LinkSeeder) locateRetry(id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.locs[id]
	if e == nil || e.held != classBusy {
		return 0
	}
	d := e.until.Sub(s.now())
	if d <= 0 {
		return 0
	}
	return int((d + time.Second - 1) / time.Second)
}
