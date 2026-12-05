package services

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"

	log "github.com/sirupsen/logrus"
)

// classLocal is prime's failure on this pod's disk, not at the source: 500
// without X-Link-Error.
const classLocal = "local"

// linkReader is a link's bytes as http.ServeContent reads them: Seek moves
// without I/O, Read takes the exact answer primed for the range, else the
// chunk the position falls in, from disk or from its download. prime decides
// the status before ServeContent writes it.
type linkReader struct {
	s   *LinkSeeder
	l   *link
	r   *http.Request   // the read: its X-Role decides whether a download is kept
	ctx context.Context // of the response
	pos int64

	exact    io.ReadCloser // the source's body of [exactAt, exactEnd]
	exactAt  int64
	exactEnd int64
	dir      string
	lock     *os.File // dir's .lock, shared: the cleaner leaves the dir alone
	cur      *chunkFetch
}

func newLinkReader(ctx context.Context, s *LinkSeeder, l *link, r *http.Request) *linkReader {
	return &linkReader{s: s, l: l, r: r, ctx: ctx}
}

// prime asks the source for what the response starts with, before the
// response's status is written: "" or the class of the refusal. An exact
// range inside a chunk on disk is read from it; any other exact range is
// fetched as asked and read by Read; any other start joins its chunk and
// waits until the source's answer passed its checks.
func (lr *linkReader) prime(start, end int64, exact bool) string {
	if k := start / chunkSize; exact && k == end/chunkSize && lr.fromDisk(k) {
		return ""
	}
	if exact {
		resp, class := lr.s.src.fetch(lr.ctx, lr.l.Src, start, end)
		if class != "" {
			return class
		}
		lr.exact, lr.exactAt, lr.exactEnd = resp.Body, start, end
		return ""
	}
	if err := lr.joinChunk(start / chunkSize); err != nil {
		log.WithField("id", lr.l.ID).WithError(err).Error("failed to start a link chunk")
		return classLocal
	}
	return lr.cur.wait()
}

// prepare makes the link's dir and holds its .lock; a dir the cleaner took
// meanwhile is made again, once.
func (lr *linkReader) prepare() error {
	if lr.lock != nil {
		return nil
	}
	dir, err := GetDir(lr.s.tom.p, lr.l.ID)
	if err != nil {
		return err
	}
	if err := prepareDir(dir); err != nil {
		return err
	}
	lock, err := lockLinkDir(dir)
	if errors.Is(err, errDirGone) {
		if err := prepareDir(dir); err != nil {
			return err
		}
		lock, err = lockLinkDir(dir)
	}
	if err != nil {
		return err
	}
	lr.dir, lr.lock = dir, lock
	return nil
}

// fromDisk takes chunk k from disk if it is there. The dir is locked as it
// is and never made: a miss leaves nothing behind.
func (lr *linkReader) fromDisk(k int64) bool {
	dir, err := GetDir(lr.s.tom.p, lr.l.ID)
	if err != nil {
		return false
	}
	lock, err := lockLinkDir(dir)
	if err != nil {
		return false
	}
	f := lr.s.hit(lr.l, dir, k)
	if f == nil {
		_ = lock.Close()
		return false
	}
	lr.dir, lr.lock, lr.cur = dir, lock, diskChunk(lr.s, f, k, chunkLen(lr.l.Src.Size, k))
	return true
}

// joinChunk leaves the current chunk and takes chunk k: from disk, else
// from its download.
func (lr *linkReader) joinChunk(k int64) error {
	if lr.cur != nil {
		lr.cur.leave()
		lr.cur = nil
	}
	if err := lr.prepare(); err != nil {
		return err
	}
	if f := lr.s.hit(lr.l, lr.dir, k); f != nil {
		lr.cur = diskChunk(lr.s, f, k, chunkLen(lr.l.Src.Size, k))
		return nil
	}
	f, err := lr.s.join(lr.l, lr.r, lr.dir, k)
	if err != nil {
		return err
	}
	lr.cur = f
	return nil
}

func (lr *linkReader) Read(p []byte) (int, error) {
	if lr.pos >= lr.l.Src.Size {
		return 0, io.EOF
	}
	if lr.exact != nil && lr.pos == lr.exactAt && lr.pos <= lr.exactEnd {
		n, err := lr.exact.Read(p[:min(int64(len(p)), lr.exactEnd-lr.pos+1)])
		lr.pos += int64(n)
		lr.exactAt = lr.pos
		return n, err
	}
	k := lr.pos / chunkSize
	if lr.cur == nil || lr.cur.n != k {
		if err := lr.joinChunk(k); err != nil {
			return 0, err
		}
	}
	// An error mid-body ends the response short: THP resumes with
	// bytes=N- and requires 206.
	n, err := lr.cur.readAt(lr.ctx, p[:min(int64(len(p)), lr.cur.size-(lr.pos-k*chunkSize))], lr.pos-k*chunkSize)
	lr.pos += int64(n)
	return n, err
}

func (lr *linkReader) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekCurrent:
		offset += lr.pos
	case io.SeekEnd:
		offset += lr.l.Src.Size
	case io.SeekStart:
	default:
		return 0, errors.New("link reader: bad whence")
	}
	if offset < 0 {
		return 0, errors.New("link reader: negative position")
	}
	lr.pos = offset
	return offset, nil
}

// close ends the reads: the last reader of a chunk waits for its temp file
// to be renamed or removed before .lock is let go.
func (lr *linkReader) close() {
	if lr.exact != nil {
		_ = lr.exact.Close()
	}
	if lr.cur != nil {
		lr.cur.leave()
	}
	if lr.lock != nil {
		_ = lr.lock.Close()
	}
}
