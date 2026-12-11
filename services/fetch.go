package services

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	// exactMax is the longest closed range read from the source as asked,
	// without a chunk: bytes=0-0 costs the source one byte.
	exactMax = 256 << 10
	// chunkSize is the unit of every other read, at an aligned offset.
	chunkSize = 4 << 20
	// busyPerID is how many answers of one ID a pod gives at once; more is
	// 503 busy, which THP retries once on the spare pod of the node.
	busyPerID = 200
	// chunkTimeout bounds a chunk's download and an exact read, headers and
	// body, from their start.
	chunkTimeout = 30 * time.Second
)

var (
	// errChunkRefused: the download of a chunk a reader had joined was
	// refused before its first byte.
	errChunkRefused = errors.New("link chunk refused by its source")
	// errBudget: the session that would start a download has asked sources
	// for sessionSlack more than it was sent.
	errBudget = errors.New("link session budget spent")
	// errLocalWrite: a write to the chunk's temp file failed: this pod's
	// disk, not the source.
	errLocalWrite = errors.New("failed to write a link chunk")
)

// chunkFetch is the one download of chunk n of a link on this pod. It writes
// a temp file; its readers read the file as it grows. It runs on its own
// context, so a reader that leaves does not cut the others, and it is
// cancelled when the last reader leaves before its range is read: one whose
// range is read leaves it to finish, joinable until it does. Complete, the
// temp file becomes the chunk if kept, else it is removed; its readers read
// on through the fd, which the last of them and the download closes.
type chunkFetch struct {
	s        *LinkSeeder
	id       string
	key      string
	n        int64
	size     int64 // bytes of the chunk
	file     *os.File
	lock     *os.File // the dir's .lock, shared, held until the temp file is renamed or removed
	dir      string   // the link's dir
	keep     string   // the chunk's path the complete file is renamed to; "": not kept
	session  string   // the budget the download was taken from
	cancel   context.CancelFunc
	finished chan struct{} // closed once the download is over and the temp file renamed or removed
	readers  int           // under s.mu
	over     bool          // under s.mu: the download is over

	mu      sync.Mutex
	cond    *sync.Cond
	ready   bool   // the source's answer passed its checks, chunk 0's fp too
	class   string // the refusal before ready
	written int64
	err     error // the download stopped short; before ready, class is unreachable
	done    bool
	disk    bool // read from its file on disk, not from a download
}

// join is the download of chunk n of l, started for r if none runs; the
// caller, who holds lock (dir's .lock), is one more reader and must leave.
// Joining a download is free; a new one is taken from r's session budget,
// else errBudget, and holds the .lock of its own until its temp file is
// renamed or removed.
func (s *LinkSeeder) join(l *link, r *http.Request, dir string, lock *os.File, n int64) (*chunkFetch, error) {
	key := l.ID + "." + strconv.FormatInt(n, 10)
	s.mu.Lock()
	if f := s.fetches[key]; f != nil {
		f.readers++
		s.mu.Unlock()
		return f, nil
	}
	s.mu.Unlock()
	size, session := chunkLen(l.Src.Size, n), sessionKey(r, l.ID)
	if !s.budgets.take(session, size) {
		return nil, errBudget
	}
	// The disk is touched outside s.mu: every enter, exit and join of the
	// pod waits on it. A download of key started meanwhile is joined below.
	fd, err := syscall.Dup(int(lock.Fd()))
	if err != nil {
		s.budgets.refund(session, size)
		return nil, err
	}
	own := os.NewFile(uintptr(fd), lock.Name()) // the same open file: shared for as long as either is open
	file, err := createTemp(filepath.Join(dir, "link"), ".tmp-"+chunkName(l.VK8, n)+"-*")
	if err != nil {
		_ = own.Close()
		s.budgets.refund(session, size)
		return nil, err
	}
	// ponytail: the ceiling counts chunks on disk, not downloads in flight:
	// an ID overshoots PER_TORRENT_CACHE_BUDGET by at most those (4 MiB
	// each); count the temp files too if 2.19 shows it matters.
	keep := ""
	if s.keep(l, r, dir) {
		keep = filepath.Join(dir, "link", chunkName(l.VK8, n))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if f := s.fetches[key]; f != nil {
		f.readers++
		_ = file.Close()
		_ = os.Remove(file.Name())
		_ = own.Close()
		s.budgets.refund(session, size)
		return f, nil
	}
	if keep == "" {
		mt.chunks.WithLabelValues("skip").Inc()
	}
	// Not r's context: the readers who join later read on when r leaves.
	ctx, cancel := context.WithTimeout(context.Background(), s.chunkTimeout)
	f := &chunkFetch{
		s: s, id: l.ID, key: key, n: n, size: size, session: session, keep: keep,
		file: file, lock: own, dir: dir, cancel: cancel, finished: make(chan struct{}), readers: 1,
	}
	f.cond = sync.NewCond(&f.mu)
	s.fetches[key] = f
	go f.download(ctx, l)
	return f, nil
}

// createTemp is os.CreateTemp; a test holds it to see s.mu free meanwhile.
var createTemp = os.CreateTemp

func (f *chunkFetch) download(ctx context.Context, l *link) {
	defer close(f.finished)
	defer f.cancel()
	resp, got, class, err := f.ask(ctx, l)
	keep := f.keep
	if resp != nil {
		defer resp.Body.Close()
		if noStore(resp.Header) {
			keep = ""
			if f.keep != "" {
				mt.chunks.WithLabelValues("skip").Inc()
			}
		}
	}
	if err != nil {
		class = classUnreachable
		if errors.Is(err, errLocalWrite) {
			class = classLocal
		}
	}
	f.s.answered(ctx, l.ID, f.dir, class)
	if class == "" {
		f.mu.Lock()
		f.ready = true
		f.cond.Broadcast()
		f.mu.Unlock()
		if _, err = io.CopyN(f, resp.Body, f.size-got); errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
	}
	if class != "" || err != nil {
		// Refused before ready (by the source, by chunk 0's fp), cut, or
		// cancelled: the bytes that came count, the rest of the chunk goes
		// back to the session.
		f.s.budgets.refund(f.session, f.size-f.written)
	}
	if err != nil {
		// A download cut partway takes no new readers, though a slow earlier
		// one may hold it for long: the next reader starts the chunk afresh.
		// A refusal is not held: its readers return as soon as it is done.
		f.s.mu.Lock()
		if f.s.fetches[f.key] == f {
			delete(f.s.fetches, f.key)
		}
		f.s.mu.Unlock()
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		e := log.WithFields(log.Fields{"id": l.ID, "chunk": f.n}).WithError(cause(err))
		if errors.Is(err, errLocalWrite) {
			e.Error("failed to write a link chunk")
		} else {
			e.Warn("link chunk cut")
		}
	}
	// Its readers read on through the fd, renamed or removed.
	if keep == "" || class != "" || err != nil || os.Rename(f.file.Name(), keep) != nil {
		_ = os.Remove(f.file.Name())
	} else {
		mt.chunks.WithLabelValues("write").Inc()
		f.s.wrote(f.key, f.session)
	}
	_ = f.lock.Close()
	f.mu.Lock()
	f.class, f.err, f.done = class, err, true
	f.cond.Broadcast()
	f.mu.Unlock()
	f.s.mu.Lock()
	f.over = true
	last := f.readers == 0
	if last && f.s.fetches[f.key] == f {
		delete(f.s.fetches, f.key)
	}
	f.s.mu.Unlock()
	if last { // its readers left while it ran
		_ = f.file.Close()
	}
}

// ask asks the source for the chunk and writes its first bytes: of chunk 0
// until fp's edges are checked (checkFP), of a later one its first byte.
// resp is the source's answer, nil when it refused; class and err are
// checkFP's, or the first byte's err. fp's tail refused gone or denied at
// chunk 0's locator in memory is that locator's expiry, as for a refused
// chunk: it is located once more, and chunk 0 asked anew with its tail
// there, so both edges come from one locator.
func (f *chunkFetch) ask(ctx context.Context, l *link) (*http.Response, int64, string, error) {
	start := f.n * chunkSize
	var stale *locator
	for {
		// Past chunk 0, fetchFrom waits for the version's edges to match.
		resp, pin, final, class := f.s.fetchFrom(ctx, "chunk", l, start, start+f.size-1, stale)
		switch {
		case class != "":
			return nil, 0, class, nil
		case f.n > 0:
			// Ready once the first byte is on disk: a disk that fails is
			// 500 before the 206 goes out, not a cut after it.
			got, err := io.CopyN(f, resp.Body, 1)
			return resp, got, "", err
		}
		// Ready once fp is checked: no byte of other content goes out.
		got, class, err := f.checkFP(ctx, l, pin, resp.Body)
		if pin == nil || final || class != classGone && class != classDenied {
			if class == "" && err == nil {
				f.s.fpMatched(l.ID, pin)
			}
			return resp, got, class, err
		}
		// Not ready: no reader read the bytes written, and those past
		// written are never read.
		_ = resp.Body.Close()
		f.mu.Lock()
		f.written = 0
		f.mu.Unlock()
		if _, err := f.file.Seek(0, io.SeekStart); err != nil {
			return nil, 0, "", fmt.Errorf("%w: %w", errLocalWrite, err)
		}
		stale = pin
	}
}

// writeFile is (*os.File).Write; a test makes it fail as a full disk does.
var writeFile = (*os.File).Write

// Write appends the source's bytes to the temp file and wakes the readers.
func (f *chunkFetch) Write(p []byte) (int, error) {
	n, err := writeFile(f.file, p)
	if err != nil {
		err = fmt.Errorf("%w: %w", errLocalWrite, err)
	}
	f.s.rx(f.id, n)
	f.mu.Lock()
	f.written += int64(n)
	f.cond.Broadcast()
	f.mu.Unlock()
	return n, err
}

// wait is "" once the source's answer passed its checks, else the class of
// its refusal.
func (f *chunkFetch) wait() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	for !f.ready && !f.done {
		f.cond.Wait()
	}
	if f.ready {
		return ""
	}
	return f.class
}

// readAt reads the chunk at off once more than off is written, the
// download is over or the reader's ctx is done; a download that stopped
// short is an error.
func (f *chunkFetch) readAt(ctx context.Context, p []byte, off int64) (int, error) {
	stop := context.AfterFunc(ctx, f.wake)
	defer stop()
	f.mu.Lock()
	for f.written <= off && !f.done && ctx.Err() == nil {
		f.cond.Wait()
	}
	written, class, err := f.written, f.class, f.err
	f.mu.Unlock()
	if off < written {
		return f.file.ReadAt(p[:min(int64(len(p)), written-off)], off)
	}
	switch {
	case class != "":
		return 0, errChunkRefused
	case err != nil:
		return 0, err
	case ctx.Err() != nil: // the reader left; the others read on
		return 0, ctx.Err()
	}
	return 0, io.EOF
}

// wake wakes f's waiting readers to look again.
func (f *chunkFetch) wake() {
	f.mu.Lock()
	f.cond.Broadcast()
	f.mu.Unlock()
}

// diskChunk is chunk n read from its file on disk: a download that is over,
// in no map, with file its one reader's own.
func diskChunk(s *LinkSeeder, file *os.File, key string, n, size int64) *chunkFetch {
	finished := make(chan struct{})
	close(finished)
	f := &chunkFetch{s: s, key: key, n: n, size: size, file: file, cancel: func() {}, finished: finished,
		readers: 1, over: true, ready: true, written: size, done: true, disk: true}
	f.cond = sync.NewCond(&f.mu)
	return f
}

// leave ends a reader; read says it read its range to the end. The last one
// closes the fd of a download that is over. A download still running is
// left to finish if read, and joinable until it is; else it is cancelled and
// waited for to remove its temp file.
func (f *chunkFetch) leave(read bool) {
	f.s.mu.Lock()
	f.readers--
	last, over := f.readers == 0, f.over
	if last && (over || !read) && f.s.fetches[f.key] == f {
		delete(f.s.fetches, f.key)
	}
	f.s.mu.Unlock()
	switch {
	case !last:
	case over:
		_ = f.file.Close()
	case !read:
		f.cancel()
		<-f.finished // the download closes the fd: it found no reader
	}
}
