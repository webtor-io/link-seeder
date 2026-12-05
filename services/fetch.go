package services

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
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
	// chunkTimeout bounds a chunk's download, headers and body.
	chunkTimeout = 30 * time.Second
)

// errChunkRefused: the download of a chunk a reader had joined was refused
// before its first byte.
var errChunkRefused = errors.New("link chunk refused by its source")

// chunkFetch is the one download of chunk n of a link on this pod. It writes
// a temp file; its readers read the file as it grows. It runs on its own
// context, so a reader that leaves does not cut the others, and it is
// cancelled when the last reader leaves.
type chunkFetch struct {
	s        *LinkSeeder
	key      string
	n        int64
	size     int64 // bytes of the chunk
	file     *os.File
	cancel   context.CancelFunc
	finished chan struct{} // closed once the download is over and the temp file removed
	readers  int           // under s.mu

	mu      sync.Mutex
	cond    *sync.Cond
	ready   bool   // the source's answer passed its checks
	class   string // the refusal before ready
	written int64
	err     error // the download stopped short after ready
	done    bool
}

// join is the download of chunk n of l, started if none runs; the caller
// is one more reader and must leave.
func (s *LinkSeeder) join(l *link, dir string, n int64) (*chunkFetch, error) {
	key := l.ID + "." + strconv.FormatInt(n, 10)
	s.mu.Lock()
	defer s.mu.Unlock()
	if f := s.fetches[key]; f != nil {
		f.readers++
		return f, nil
	}
	file, err := os.CreateTemp(filepath.Join(dir, "link"), ".tmp-"+l.VK8+"."+strconv.FormatInt(n, 10)+"-*")
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), chunkTimeout)
	start := n * chunkSize
	f := &chunkFetch{
		s: s, key: key, n: n, size: min(start+chunkSize, l.Src.Size) - start,
		file: file, cancel: cancel, finished: make(chan struct{}), readers: 1,
	}
	f.cond = sync.NewCond(&f.mu)
	s.fetches[key] = f
	go f.download(ctx, l)
	return f, nil
}

func (f *chunkFetch) download(ctx context.Context, l *link) {
	defer close(f.finished)
	defer f.cancel()
	start := f.n * chunkSize
	resp, class := f.s.src.fetch(ctx, l.Src, start, start+f.size-1)
	var err error
	if class == "" {
		f.mu.Lock()
		f.ready = true
		f.cond.Broadcast()
		f.mu.Unlock()
		var n int64
		n, err = io.Copy(f, io.LimitReader(resp.Body, f.size))
		_ = resp.Body.Close()
		if err == nil && n < f.size {
			err = io.ErrUnexpectedEOF
		}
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
		log.WithFields(log.Fields{"id": l.ID, "chunk": f.n}).WithError(cause(err)).Warn("link chunk cut")
	}
	// No cache yet: the file goes, its readers keep reading through the fd.
	_ = os.Remove(f.file.Name())
	f.mu.Lock()
	f.class, f.err, f.done = class, err, true
	f.cond.Broadcast()
	f.mu.Unlock()
}

// Write appends the source's bytes to the temp file and wakes the readers.
func (f *chunkFetch) Write(p []byte) (int, error) {
	n, err := f.file.Write(p)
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

// readAt reads the chunk at off once more than off is written or the
// download is over; a download that stopped short is an error.
func (f *chunkFetch) readAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	for f.written <= off && !f.done {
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
	}
	return 0, io.EOF
}

// leave ends a reader. The last one cancels a download still running and
// waits for it to remove its temp file.
func (f *chunkFetch) leave() {
	f.s.mu.Lock()
	f.readers--
	last := f.readers == 0
	if last && f.s.fetches[f.key] == f {
		delete(f.s.fetches, f.key)
	}
	f.s.mu.Unlock()
	if !last {
		return
	}
	f.cancel()
	<-f.finished
	_ = f.file.Close()
}
