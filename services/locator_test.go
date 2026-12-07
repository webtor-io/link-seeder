package services

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	lrp "github.com/webtor-io/link-resolver/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLocateAnswer(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	loc, class, hold := locateAnswer(locatorReply(clipCDN, map[string]string{
		"User-Agent": "Webtor/1 (+https://webtor.io)", "referer": clipPage, "Sec-Fetch-Mode": "navigate",
		"Cookie": "a=b", "Authorization": "x", "Host": "cdn.example.org", "Range": "bytes=0-"}, "sess=s3cret"), nil, now)
	want := http.Header{"User-Agent": {"Webtor/1 (+https://webtor.io)"}, "Referer": {clipPage}, "Sec-Fetch-Mode": {"navigate"}}
	if class != "" || hold != 0 || loc.url != clipCDN || loc.host != "cdn.example.net" || loc.cookie != "sess=s3cret" ||
		!loc.at.Equal(now) || !reflect.DeepEqual(loc.header, want) {
		t.Fatalf("%+v %q %v", loc, class, hold)
	}
	for _, c := range []struct {
		name  string
		reply *lrp.LocateReply
		err   error
		class string
		hold  time.Duration
	}{ // ruling R20: a refusal holds 60 s, unreachable 30 s, busy its Retry-After
		{"unsupported", refusalReply("unsupported"), nil, classGone, 60 * time.Second},
		{"unavailable", refusalReply("unavailable"), nil, classGone, 60 * time.Second},
		{"login", refusalReply("login"), nil, classGone, 60 * time.Second},
		{"geo", refusalReply("geo"), nil, classGone, 60 * time.Second},
		{"no_format", refusalReply("no_format"), nil, classChanged, 60 * time.Second},
		{"local", refusalReply("local"), nil, classRefused, 60 * time.Second},
		{"off", refusalReply("off"), nil, classOff, 60 * time.Second},
		{"rate_limited", refusalReply("rate_limited"), nil, classBusy, 900 * time.Second},
		{"refused", refusalReply("refused"), nil, classDenied, 60 * time.Second},
		{"signed", refusalReply("signed"), nil, classRefused, 60 * time.Second},
		{"network", refusalReply("network"), nil, classUnreachable, 30 * time.Second},
		{"timeout", refusalReply("timeout"), nil, classUnreachable, 30 * time.Second},
		{"broken", refusalReply("broken"), nil, classUnreachable, 30 * time.Second},
		{"norange", refusalReply("norange"), nil, classUnreachable, 30 * time.Second},
		{"a class of a later resolver", refusalReply("later"), nil, classUnreachable, 30 * time.Second},
		{"empty reply", &lrp.LocateReply{}, nil, classUnreachable, 30 * time.Second},
		{"locator without a host", locatorReply("", nil, ""), nil, classUnreachable, 30 * time.Second},
		{"resolver_busy", nil, busyErr("resolver_busy", "12"), classBusy, 12 * time.Second},
		{"platform_breaker", nil, busyErr("platform_breaker", "600"), classBusy, 600 * time.Second},
		{"retry_after not a number", nil, busyErr("resolver_busy", ""), classBusy, 30 * time.Second},
		{"retry_after 0", nil, busyErr("resolver_busy", "0"), classBusy, 30 * time.Second},
		{"retry_after below 0", nil, busyErr("platform_breaker", "-5"), classBusy, 30 * time.Second},
		{"retry_after over 900", nil, busyErr("platform_breaker", "100000"), classBusy, 900 * time.Second},
		{"ResourceExhausted of another domain", nil, status.Error(codes.ResourceExhausted, "quota"), classUnreachable, 30 * time.Second},
		{"Unavailable", nil, status.Error(codes.Unavailable, "down"), classUnreachable, 30 * time.Second},
		{"DeadlineExceeded", nil, status.Error(codes.DeadlineExceeded, "slow"), classUnreachable, 30 * time.Second},
		{"Unimplemented", nil, status.Error(codes.Unimplemented, "no Locate"), classUnreachable, 30 * time.Second},
	} {
		if loc, class, hold := locateAnswer(c.reply, c.err, now); loc != nil || class != c.class || hold != c.hold {
			t.Errorf("%s: %v %q %v, want %q %v", c.name, loc != nil, class, hold, c.class, c.hold)
		}
	}
}

func TestLocatorMemory(t *testing.T) {
	quietLog(t)
	if locatorTTL != 30*time.Minute || locateTimeout != 35*time.Second {
		t.Fatal("a value of the contract moved")
	}
	s, _, _ := newTestSeeder(t, nil, nil)
	clk := testClock(s)
	res := &fakeResolver{reply: locatorReply(clipCDN, nil, "")}
	s.locate = res.locate
	l, ctx := clipLink(), context.Background()
	a, located, class := s.locatorOf(ctx, l, nil)
	if a == nil || !located || class != "" || res.n() != 1 || !a.at.Equal(s.now()) {
		t.Fatalf("%+v %v %q, %d calls", a, located, class, res.n())
	}
	if in := res.reqs[0]; fmt.Sprintln(in.GetPlat(), in.GetPage(), in.GetKey(), in.GetItem(), in.GetFmt()) !=
		"example https://video.example.org/p/abc123 abc123 0 http-720p\n" {
		t.Fatalf("request %v", in)
	}
	clk.Add(int64(locatorTTL - time.Second))
	if b, located, _ := s.locatorOf(ctx, l, nil); b != a || located || res.n() != 1 {
		t.Fatal("not kept for locatorTTL")
	}
	res.set(locatorReply(clipCDN2, nil, ""), nil)
	clk.Add(int64(time.Second))
	c, located, _ := s.locatorOf(ctx, l, nil)
	if c == a || !located || res.n() != 2 || c.url != clipCDN2 {
		t.Fatal("at locatorTTL: not located again")
	}
	d, located, _ := s.locatorOf(ctx, l, c) // the CDN refused c
	if d == c || !located || res.n() != 3 {
		t.Fatal("a stale locator was reused")
	}
	if e, located, _ := s.locatorOf(ctx, l, c); e != d || located || res.n() != 3 {
		t.Fatal("another reader's refresh was not taken")
	}
	res.set(refusalReply("unavailable"), nil)
	if _, _, class := s.locatorOf(ctx, l, d); class != classGone || res.n() != 4 {
		t.Fatalf("%q", class)
	}
	clk.Add(int64(locateHold - time.Second)) // ruling R20
	if _, located, class := s.locatorOf(ctx, l, nil); located || class != classGone || res.n() != 4 || s.locateRetry(l.ID) != 0 {
		t.Fatalf("within its hold: %v %q, %d calls, retry %d", located, class, res.n(), s.locateRetry(l.ID))
	}
	clk.Add(int64(time.Second))
	if _, located, class := s.locatorOf(ctx, l, nil); !located || class != classGone || res.n() != 5 {
		t.Fatal("at the end of its hold: not asked again")
	}
}

// One Locate per ID at a time; a reader who left waits no more, the others get its answer.
func TestLocateOnePerID(t *testing.T) {
	quietLog(t)
	s, _, _ := newTestSeeder(t, nil, nil)
	res := &fakeResolver{reply: locatorReply(clipCDN, nil, ""), hold: make(chan struct{}), entered: make(chan struct{}, 20)}
	release := sync.OnceFunc(func() { close(res.hold) })
	t.Cleanup(release)
	s.locate = res.locate
	l := clipLink()
	before := series(t, prometheus.DefaultGatherer)
	got := make(chan *locator, 10)
	for range 10 {
		go func() { loc, _, _ := s.locatorOf(context.Background(), l, nil); got <- loc }()
	}
	<-res.entered
	left, cancel := context.WithCancel(context.Background())
	cancel()
	if loc, _, class := s.locatorOf(left, l, nil); loc != nil || class != classUnreachable {
		t.Fatalf("a reader who left: %v %q", loc, class)
	}
	time.Sleep(100 * time.Millisecond * raceSlowdown) // the others reach the wait, or a Locate of their own
	release()
	first := <-got
	for range 9 {
		if <-got != first {
			t.Fatal("readers got different locators")
		}
	}
	if res.n() != 1 {
		t.Fatalf("%d Locates, want 1", res.n())
	}
	wantDelta(t, delta(t, before), map[string]float64{"link_seeder_locate_total{outcome=ok}": 1})
}

func TestLocateBusyRemembered(t *testing.T) {
	quietLog(t)
	s, _, _ := newTestSeeder(t, nil, nil)
	clk := testClock(s)
	res := &fakeResolver{err: busyErr("platform_breaker", "600")}
	s.locate = res.locate
	l, ctx := clipLink(), context.Background()
	if _, _, class := s.locatorOf(ctx, l, nil); class != classBusy || s.locateRetry(l.ID) != 600 {
		t.Fatalf("%q, retry %d", class, s.locateRetry(l.ID))
	}
	clk.Add(int64(599 * time.Second))
	if _, located, class := s.locatorOf(ctx, l, nil); class != classBusy || located || res.n() != 1 || s.locateRetry(l.ID) != 1 {
		t.Fatalf("within its Retry-After: %q, %d calls, retry %d", class, res.n(), s.locateRetry(l.ID))
	}
	clk.Add(int64(time.Second))
	res.set(locatorReply(clipCDN, nil, ""), nil)
	loc, _, class := s.locatorOf(ctx, l, nil)
	if class != "" || res.n() != 2 || s.locateRetry(l.ID) != 0 {
		t.Fatalf("after it: %q, %d calls", class, res.n())
	}
	res.set(refusalReply("rate_limited"), nil)
	if _, _, class := s.locatorOf(ctx, l, loc); class != classBusy || s.locateRetry(l.ID) != 900 {
		t.Fatalf("rate_limited: %q, retry %d", class, s.locateRetry(l.ID))
	}
}

// Every Locate call is counted once by outcome; a refusal held in memory is no call.
func TestLocateCounted(t *testing.T) {
	quietLog(t)
	for _, c := range []struct {
		reply   *lrp.LocateReply
		err     error
		outcome string
	}{
		{locatorReply(clipCDN, nil, ""), nil, "ok"}, {refusalReply("login"), nil, "gone"},
		{refusalReply("no_format"), nil, "changed"}, {refusalReply("local"), nil, "refused"},
		{refusalReply("off"), nil, "off"}, {nil, status.Error(codes.Unavailable, "down"), "unreachable"},
		{nil, busyErr("resolver_busy", "30"), "busy"}, {refusalReply("refused"), nil, "denied"},
	} {
		s, _, _ := newTestSeeder(t, nil, nil)
		s.locate = (&fakeResolver{reply: c.reply, err: c.err}).locate
		before := series(t, prometheus.DefaultGatherer)
		s.locatorOf(context.Background(), clipLink(), nil)
		s.locatorOf(context.Background(), clipLink(), nil) // in memory: a locator, or the refusal
		wantDelta(t, delta(t, before), map[string]float64{"link_seeder_locate_total{outcome=" + c.outcome + "}": 1})
	}
}

func TestSweepLocators(t *testing.T) {
	s, _, _ := newTestSeeder(t, nil, nil)
	now := time.Now()
	s.locs["old"] = &locEntry{loc: &locator{at: now.Add(-locatorTTL)}}
	s.locs["young"] = &locEntry{loc: &locator{at: now.Add(-time.Minute)}}
	s.locs["held"] = &locEntry{held: classGone, until: now.Add(time.Minute)}
	s.locs["spent"] = &locEntry{held: classGone, until: now.Add(-time.Second)}
	s.locs["running"] = &locEntry{run: &locateRun{done: make(chan struct{})}}
	s.sweep(now)
	if k := slices.Sorted(maps.Keys(s.locs)); !slices.Equal(k, []string{"held", "running", "young"}) {
		t.Fatalf("left %v", k)
	}
}

// A check refused on loc1 leaves loc2, which a reader's refresh stored meanwhile.
func TestDropLocator(t *testing.T) {
	s, _, _ := newTestSeeder(t, nil, nil)
	loc1, loc2 := &locator{at: s.now()}, &locator{at: s.now()}
	s.locs[lsID] = &locEntry{loc: loc2}
	s.dropLocator(lsID, loc1)
	if s.peekLocator(lsID) != loc2 {
		t.Fatal("the newer locator was dropped")
	}
	s.dropLocator(lsID, loc2)
	if s.peekLocator(lsID) != nil {
		t.Fatal("not dropped")
	}
}
