package services

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"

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

	exact     io.ReadCloser // the source's body of [exactAt, exactEnd]
	exactAt   int64
	exactEnd  int64
	exactEnds context.CancelFunc // the exact read's deadline
	dir       string
	lock      *os.File // dir's .lock, shared: the cleaner leaves the dir alone
	cur       *chunkFetch
	// read: the response read its range to the end with its client there;
	// set by ServeHTTP before close. A download of the last chunk then
	// finishes into the cache.
	read bool
	// cut: the class a read was cut mid-stream by -- busy for want of a
	// budget or a slot, or the verdict or the source asked before a chunk.
	cut string
}

func newLinkReader(ctx context.Context, s *LinkSeeder, l *link, r *http.Request) *linkReader {
	return &linkReader{s: s, l: l, r: r, ctx: ctx}
}

// prime asks the source for what the response starts with, before the
// response's status is written: "" or the class of the refusal. An exact
// range inside a chunk on disk is read from it once the source confirms the
// version; any other exact range is fetched as asked and read by Read; any
// other start joins its chunk and waits until the source's answer passed its
// checks.
func (lr *linkReader) prime(start, end int64, exact bool) string {
	if k := start / chunkSize; exact && k == end/chunkSize {
		if onDisk, class := lr.fromDisk(k); onDisk {
			return class
		}
	}
	if exact {
		// Within the session's budget and chunkTimeout from its start.
		session, n := sessionKey(lr.r, lr.l.ID), end-start+1
		if !lr.s.budgets.take(session, n) {
			return classBusy
		}
		ctx, cancel := context.WithTimeout(lr.ctx, lr.s.chunkTimeout)
		resp, class := lr.s.src.fetch(ctx, "exact", lr.l.Src, start, end)
		if class != "" {
			cancel()
			lr.s.budgets.refund(session, n)       // no byte came
			dir, _ := GetDir(lr.s.tom.p, lr.l.ID) // a "no" drops the ID's chunks
			// lr.ctx: ctx is cancelled already, and would hide the refusal.
			lr.s.answered(lr.ctx, lr.l.ID, dir, class)
			return class
		}
		lr.s.answered(lr.ctx, lr.l.ID, "", "")
		lr.exact, lr.exactAt, lr.exactEnd, lr.exactEnds = resp.Body, start, end, cancel
		return ""
	}
	class, err := lr.joinChunk(start / chunkSize)
	if err != nil {
		log.WithField("id", lr.l.ID).WithError(err).Error("failed to start a link chunk")
		return classLocal
	}
	if class != "" {
		return class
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

// fromDisk reports whether chunk k is on disk; then class is the source's
// answer to confirm, and with "" the chunk is lr.cur. The dir is locked as
// it is and never made: a miss leaves nothing behind.
func (lr *linkReader) fromDisk(k int64) (onDisk bool, class string) {
	dir, err := GetDir(lr.s.tom.p, lr.l.ID)
	if err != nil {
		return false, ""
	}
	lock, err := lockLinkDir(dir)
	if err != nil {
		return false, ""
	}
	f := lr.s.hit(lr.l, dir, k)
	if f == nil {
		_ = lock.Close()
		return false, ""
	}
	lr.dir, lr.lock = dir, lock
	if class := lr.s.confirm(lr.ctx, lr.l, dir); class != "" {
		_ = f.Close()
		return true, class
	}
	lr.cur = diskChunk(lr.s, f, lr.l.ID+"."+strconv.FormatInt(k, 10), k, chunkLen(lr.l.Src.Size, k))
	return true, ""
}

// joinChunk leaves the current chunk and takes chunk k: from disk once the
// source confirms the version, else from its download. class is the
// source's refusal to confirm it, or busy when the session may not start a
// download. Only the chunk the position is in is taken: none ahead.
func (lr *linkReader) joinChunk(k int64) (class string, err error) {
	if lr.cur != nil {
		lr.cur.leave(true) // read through: Read moves on at its end
		lr.cur = nil
	}
	// A ban, a host denial or a record gone reaches a response already open
	// at its next chunk (W2-21): the map asks the store at most every
	// linkStoreTTL.
	if _, err := lr.s.lsm.Get(lr.l.ID); err != nil {
		if _, class := verdictOf(err); class != "" {
			return class, nil
		}
		return classRefused, nil // no record: 404 like it
	}
	if err := lr.prepare(); err != nil {
		return "", err
	}
	if f := lr.s.hit(lr.l, lr.dir, k); f != nil {
		if class := lr.s.confirm(lr.ctx, lr.l, lr.dir); class != "" {
			_ = f.Close()
			return class, nil
		}
		lr.cur = diskChunk(lr.s, f, lr.l.ID+"."+strconv.FormatInt(k, 10), k, chunkLen(lr.l.Src.Size, k))
		return "", nil
	}
	f, err := lr.s.join(lr.l, lr.r, lr.dir, lr.lock, k)
	if errors.Is(err, errBudget) {
		return classBusy, nil
	}
	if err != nil {
		return "", err
	}
	lr.cur = f
	return "", nil
}

func (lr *linkReader) Read(p []byte) (int, error) {
	if lr.pos >= lr.l.Src.Size {
		return 0, io.EOF
	}
	if lr.exact != nil && lr.pos == lr.exactAt && lr.pos <= lr.exactEnd {
		n, err := lr.exact.Read(p[:min(int64(len(p)), lr.exactEnd-lr.pos+1)])
		mt.bytes.WithLabelValues("rx", "source", "self").Add(float64(n))
		lr.sent(nil, n)
		lr.pos += int64(n)
		lr.exactAt = lr.pos
		return n, err
	}
	k := lr.pos / chunkSize
	if lr.cur == nil || lr.cur.n != k {
		// A chunk on disk further in the stream is confirmed too: from
		// memory, unless the source's last word is confirmEvery old.
		class, err := lr.joinChunk(k)
		if err != nil {
			return 0, err
		}
		if class != "" {
			// The status went out: this line and the count by class are
			// what tells a cut session or verdict apart from a cut source.
			log.WithFields(log.Fields{"id": lr.l.ID, "chunk": k, "class": class}).Info("cut a link read mid-stream")
			lr.cut = class
			return 0, errChunkRefused
		}
	}
	// An error mid-body ends the response short: THP resumes with
	// bytes=N- and requires 206.
	n, err := lr.cur.readAt(lr.ctx, p[:min(int64(len(p)), lr.cur.size-(lr.pos-k*chunkSize))], lr.pos-k*chunkSize)
	lr.pos += int64(n)
	lr.sent(lr.cur, n)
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

// close ends the reads: the last reader of a chunk whose client left waits
// for its temp file to be removed; a download that goes on holds .lock of
// its own.
func (lr *linkReader) close() {
	if lr.exact != nil {
		_ = lr.exact.Close()
		lr.exactEnds()
	}
	if lr.cur != nil {
		lr.cur.leave(lr.read)
	}
	if lr.lock != nil {
		_ = lr.lock.Close()
	}
}
