package services

import (
	"context"
	"crypto/sha1"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
	"github.com/urfave/cli"
	lrp "github.com/webtor-io/link-resolver/proto"
	"github.com/webtor-io/torrent-store/links"
)

const (
	StreamStallTimeoutFlag = "stream-stall-timeout"
	CacheBudgetFlag        = "per-torrent-cache-budget"
)

func RegisterSeederFlags(f []cli.Flag) []cli.Flag {
	return append(f,
		cli.StringFlag{
			Name:   DataDirFlag,
			Usage:  "data dir",
			Value:  os.TempDir(),
			EnvVar: "DATA_DIR",
		},
		cli.DurationFlag{
			Name:   StreamStallTimeoutFlag,
			Usage:  "cancel a response that has made no progress for this long (client gone, source dead); 0 disables",
			Value:  10 * time.Minute,
			EnvVar: "STREAM_STALL_TIMEOUT",
		},
		// The torrent's budget, by the same name and value as the seeder's
		// (torrent-web-seeder 8715643 server/services/torrent_client.go:372-377).
		cli.StringFlag{
			Name:   CacheBudgetFlag,
			Usage:  "most chunks of one link kept on disk (e.g. 50GB, 0 = unlimited); past it a miss is not kept",
			Value:  "50GB",
			EnvVar: "PER_TORRENT_CACHE_BUDGET",
		},
	)
}

// LinkSeeder answers THP's requests for link resources: the descriptor from
// torrent-store, the bytes from the link's source.
type LinkSeeder struct {
	tom          *TouchMap
	stallTimeout time.Duration
	lsm          *LinkStoreMap // nil: every read is 424 off
	src          *sourceClient
	cache        *cacheSwitch
	// locate is Locate of the node's link-resolver; nil: every clip read is
	// 424 off.
	locate       func(ctx context.Context, in *lrp.LocateRequest) (*lrp.LocateReply, error)
	budget       int64 // bytes of chunks one ID keeps on disk; 0: no ceiling
	busyPerID    int
	chunkTimeout time.Duration
	statsTick    time.Duration // how often a stats stream looks for a new frame
	stop         chan struct{} // closed by Close: Serve's sweeps end
	statsDone    chan struct{} // closed by CloseStats: the stats streams end
	statsOnce    sync.Once
	now          func() time.Time
	budgets      budgets
	hot          *hotBytes
	checks       sync.WaitGroup // background work in progress: the stats streams' checks of sources, Locates

	mu        sync.Mutex
	inflight  map[string]int         // answers in progress by ID
	fetches   map[string]*chunkFetch // chunk downloads by ID.number
	confirmed map[string]time.Time   // by ID: when the source last confirmed the version
	refused   map[string]refusal     // by ID: the source's last answer, when it refused
	fpOK      map[string]*locator    // by ID (a version): its edges matched its fp on this pod, at this locator of an unpinned clip (nil: any other link)
	fpChecks  map[fpKey]*fpCheck     // by ID and locator: the check of its edges in progress
	watching  map[string]bool        // by ID: a stats stream's check of its source in progress
	writers   map[string]writer      // by ID.number: the session that fetched the chunk
	locs      map[string]*locEntry   // by ID: a clip's locator, its Locate in progress, Locate's refusal held

	statsMu sync.Mutex
	stats   map[string]*linkStat // by ID, while a stats stream of it is open
}

func NewLinkSeeder(c *cli.Context, tom *TouchMap, lsm *LinkStoreMap, src *sourceClient, cache *cacheSwitch, lr *LinkResolver) (*LinkSeeder, error) {
	budget, err := cacheBudget(c.String(CacheBudgetFlag))
	if err != nil {
		return nil, err
	}
	s := &LinkSeeder{
		tom:          tom,
		stallTimeout: c.Duration(StreamStallTimeoutFlag),
		lsm:          lsm,
		src:          src,
		cache:        cache,
		budget:       budget,
		busyPerID:    busyPerID,
		chunkTimeout: chunkTimeout,
		statsTick:    time.Second,
		stop:         make(chan struct{}),
		statsDone:    make(chan struct{}),
		now:          time.Now,
		inflight:     map[string]int{},
		fetches:      map[string]*chunkFetch{},
		confirmed:    map[string]time.Time{},
		refused:      map[string]refusal{},
		fpOK:         map[string]*locator{},
		fpChecks:     map[fpKey]*fpCheck{},
		watching:     map[string]bool{},
		writers:      map[string]writer{},
		locs:         map[string]*locEntry{},
		stats:        map[string]*linkStat{},
		hot:          newHotBytes(mt.hotBytes),
	}
	if lr != nil { // a method value of a nil *LinkResolver is not a nil func
		s.locate = lr.Locate
	}
	return s, nil
}

func (s *LinkSeeder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id := getHash(r)
	if id == "" {
		// THP probes a pod's root: an answer >= 500 takes the pod out for 30 s.
		_, _ = fmt.Fprintln(w, "link-seeder")
		return
	}
	// A request of ours to a source that came back through our own export
	// host, and an ID of another class, end here: no verdict, no source.
	if r.Header.Get(hopHeader) != "" || !links.Is(id) {
		s.refuse(w, id, http.StatusNotFound, classRefused, nil)
		return
	}
	q := r.URL.Query()
	switch {
	case q.Has("stats"):
		s.serveStats(w, r, id)
		return
	case q.Has("done"):
		mt.requests.WithLabelValues("not_found").Inc()
		http.NotFound(w, r)
		return
	case q.Has("warmup"):
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		mt.requests.WithLabelValues("method").Inc()
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
		return
	}
	l, err := s.lsm.Get(id)
	if err != nil {
		status, class := verdictOf(err)
		s.refuse(w, id, status, class, err)
		return
	}
	if l.Clip != nil && s.locate == nil {
		s.refuse(w, id, http.StatusFailedDependency, classOff, nil)
		return
	}
	// THP sends the decoded path (torrent-web-seeder 8715643
	// server/services/web_seeder.go:855-861).
	if p := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/"), id+"/"); p != l.Name {
		if p == posterPath && l.Clip != nil {
			s.servePoster(w, r, l)
			return
		}
		mt.requests.WithLabelValues("not_found").Inc()
		http.NotFound(w, r)
		return
	}
	if !s.enter(id) {
		w.Header().Set("X-Seeder-Reason", "busy")
		s.refuse(w, id, http.StatusServiceUnavailable, "", nil)
		return
	}
	defer s.exit(id)
	if !serveHeaders(w, r, l.Name) {
		w.Header().Set("Content-Type", l.Type)
	}
	etag := fmt.Sprintf("\"%x\"", sha1.Sum([]byte(id+l.Name)))
	if ir := r.Header.Get("If-Range"); ir != "" && ir != etag {
		r.Header.Del("Range")
	}
	// ServeContent would walk up to 200 ranges of one request; the first
	// one alone is served, and it is what the source is asked for.
	start, end, closed, ok := int64(0), l.Src.Size-1, false, true
	if h := r.Header.Get("Range"); h != "" {
		if start, end, closed, ok = firstRange(h, l.Src.Size); ok {
			r.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
		} // else ServeContent answers 416 without a read
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	lr := newLinkReader(ctx, s, l, r)
	defer lr.close()
	// ServeContent writes the status before its first Read: a refusal of
	// the source has to come now.
	if r.Method == http.MethodGet && ok {
		if class := lr.prime(start, end, closed && end-start+1 <= exactMax); class != "" {
			if class == classLocal {
				s.refuse(w, id, http.StatusInternalServerError, "", nil)
				return
			}
			if class == classBusy {
				if ra := s.locateRetry(id); ra > 0 { // Locate's busy holds that long
					w.Header().Set("Retry-After", strconv.Itoa(ra))
				}
			}
			s.refuse(w, id, statusOf(class), class, nil)
			return
		}
	}
	// Only a read of the dir keeps <dir>.touch fresh: a dir-less exact
	// read must not leave an orphan .touch.
	var tom *TouchMap
	if lr.dir != "" {
		tom = s.tom
	}
	tw := NewTouchWriter(w, tom, id)
	tw.budgets, tw.session = &s.budgets, sessionKey(r, id)
	go watchStall(ctx, func() { cancel(); abortWrite(r) }, tw.LastWrite, s.stallTimeout, log.WithField("id", id))
	serveWithValidators(tw, r, l.Name, time.Unix(0, 0), etag, lr)
	lr.read = ctx.Err() == nil && lr.pos > end
	if lr.cut != "" {
		mt.requests.WithLabelValues(lr.cut).Inc()
	} else {
		mt.requests.WithLabelValues("ok").Inc()
	}
}

// enter counts an answer of id in; false: busyPerID are in progress.
func (s *LinkSeeder) enter(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inflight[id] >= s.busyPerID {
		return false
	}
	s.inflight[id]++
	mt.inflight.Inc()
	return true
}

func (s *LinkSeeder) exit(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	mt.inflight.Dec()
	if s.inflight[id]--; s.inflight[id] == 0 {
		delete(s.inflight, id)
	}
}

// refuse answers a read that is not served and logs it by id, class and
// status, never by path: a name may come from the address.
func (s *LinkSeeder) refuse(w http.ResponseWriter, id string, status int, class string, err error) {
	e := log.WithFields(log.Fields{"id": id, "class": class, "status": status})
	if err != nil {
		e = e.WithError(err)
	}
	e.Info("refused a link read")
	mt.requests.WithLabelValues(outcomeOf(status, class)).Inc()
	refuse(w, status, class)
}

// refuse answers a read that is not served: X-Link-Error names the class, and
// every 424 carries Retry-After so a player waits instead of hammering: 30
// unless the caller set one.
func refuse(w http.ResponseWriter, status int, class string) {
	if class != "" {
		w.Header().Set("X-Link-Error", class)
	}
	if status == http.StatusFailedDependency && w.Header().Get("Retry-After") == "" {
		w.Header().Set("Retry-After", "30")
	}
	http.Error(w, http.StatusText(status), status)
}

var sha1R = regexp.MustCompile("^[0-9a-f]{5,40}$")

// getHash copied from torrent-web-seeder 8715643 server/services/web_seeder.go:827-840.
func getHash(r *http.Request) string {
	if r.Header.Get("X-Info-Hash") != "" {
		return r.Header.Get("X-Info-Hash")
	}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) > 0 {
		p := parts[0]
		f := sha1R.Find([]byte(p))
		if f != nil {
			return string(f)
		}
	}
	return ""
}
