package services

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/webtor-io/torrent-store/links"
)

// The piece cache follows the source: a read from disk starts with the
// source's word that the version is still there, at most confirmEvery old,
// and a "no" drops the version's chunks on the node.

// confirmEvery is how old the source's last word on a version may be for a
// read from disk to go without asking it again.
const confirmEvery = 60 * time.Second

// confirm is "" when chunks of l in dir may be read: the source confirmed
// the version less than confirmEvery ago, or confirms it now with a
// conditional bytes=0-0. Otherwise it is the class of the refusal, and the
// read from disk does not happen.
func (s *LinkSeeder) confirm(ctx context.Context, l *link, dir string) string {
	s.mu.Lock()
	at, ok := s.confirmed[l.ID]
	s.mu.Unlock()
	if ok && s.now().Sub(at) < confirmEvery {
		return ""
	}
	// ponytail: reads of an ID that go stale together each ask the source;
	// a per-ID singleflight if 2.19 shows more than one check a minute.
	return s.askVersion(ctx, "check", l, dir)
}

// askVersion asks l's source whether its version stands (a conditional
// bytes=0-0, the body closed unread), keeps the answer and returns its
// class; kind labels the request. stale, a clip's check that asked no one
// about the clip, is not kept.
func (s *LinkSeeder) askVersion(ctx context.Context, kind string, l *link, dir string) string {
	resp, class := s.fetchLink(ctx, kind, l, 0, 0)
	if class == classStale {
		return class
	}
	if class == "" {
		_ = resp.Body.Close()
	}
	s.answered(ctx, l.ID, dir, class)
	return class
}

// refusal is a source's refusal of an ID and when it came.
type refusal struct {
	class string
	at    time.Time
}

// answered keeps what an answer of the source about the version of id says:
// "" confirms it now (the source's liveness, not the content: fpMatched
// is for that) and forgets its refusal; gone, changed and denied hold for
// the version, so its confirmation and its matched fp are forgotten and its
// chunks in dir ("": unknown) dropped; any other class may pass, and leaves
// the confirmation, so reads from disk go on. A refusal is kept with its
// time for the status panel, unless it is local (this pod's disk, not the
// source) or ctx was cancelled (the reader left before the source answered);
// a deadline that ran out is the source being slow, and is kept.
func (s *LinkSeeder) answered(ctx context.Context, id, dir, class string) {
	drop := false
	s.mu.Lock()
	switch class {
	case "":
		s.confirmed[id] = s.now()
		delete(s.refused, id)
	case classGone, classChanged, classDenied:
		delete(s.confirmed, id)
		delete(s.fpOK, id)
		drop = dir != ""
	}
	if class != "" && class != classLocal && !errors.Is(ctx.Err(), context.Canceled) {
		s.refused[id] = refusal{class, s.now()}
	}
	s.mu.Unlock()
	if drop {
		s.dropChunks(dir)
	}
}

// lastAnswer is the source's last answer about id on this pod: "ok" with
// its time, a class with its time, or "" and the zero time.
func (s *LinkSeeder) lastAnswer(id string) (state string, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.refused[id]; ok {
		return r.class, r.at // newer than any confirmation: "" deletes it
	}
	if at, ok := s.confirmed[id]; ok {
		return "ok", at
	}
	return "", time.Time{}
}

// dropChunks removes the chunks in <dir>/link. The temp files are left to
// the downloads writing them, and sweep takes those of a killed pod.
func (s *LinkSeeder) dropChunks(dir string) {
	ents, _ := os.ReadDir(filepath.Join(dir, "link"))
	for _, e := range ents {
		if !strings.HasPrefix(e.Name(), ".tmp-") && os.Remove(filepath.Join(dir, "link", e.Name())) == nil {
			mt.chunks.WithLabelValues("drop").Inc()
		}
	}
}

// fpEdges lays out fp's edges in a file of size bytes as links.ContentFP
// takes them: head is [0, headLen), tail is [tailFrom, size), the last
// min(links.Edge, size-headLen) bytes, so the two never overlap. m2t's
// mediaFP lays them out the same (W2-11).
func fpEdges(size int64) (headLen, tailFrom int64) {
	return min(size, links.Edge), min(size, max(links.Edge, size-links.Edge))
}

// checkFP writes chunk 0 from body into the temp file until fp's edges are
// in: its head, and its tail when the chunk holds it (a file of one chunk);
// a tail beyond the chunk is read meanwhile by a request of its own. got is
// the bytes written; class is changed when the edges are not the
// descriptor's fp, else the tail request's refusal; err is the source
// stopping short.
func (f *chunkFetch) checkFP(ctx context.Context, l *link, body io.Reader) (got int64, class string, err error) {
	size := l.Src.Size
	headLen, tailFrom := fpEdges(size)
	need := size
	var tail []byte
	var tailClass string
	var tailErr error
	tailDone := make(chan struct{})
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if size > f.size {
		need = headLen
		go func() {
			defer close(tailDone)
			tail, tailClass, tailErr = f.s.fetchTail(ctx, l, tailFrom)
		}()
	} else {
		close(tailDone)
	}
	got, err = io.CopyN(f, body, need)
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		cancel()
	}
	<-tailDone
	switch {
	case err != nil:
		return got, "", err
	case tailClass != "":
		return got, tailClass, nil
	case tailErr != nil:
		return got, "", tailErr
	}
	head := make([]byte, headLen)
	if _, err := f.file.ReadAt(head, 0); err != nil {
		return got, "", err
	}
	if tail == nil {
		tail = make([]byte, size-tailFrom)
		if _, err := f.file.ReadAt(tail, tailFrom); err != nil {
			return got, "", err
		}
	}
	if fp, err := links.ContentFP(size, head, tail); err != nil || fp != l.FP {
		mt.fpMismatch.Inc()
		return got, classChanged, nil
	}
	return got, "", nil
}

// fetchTail reads bytes [from, l.Src.Size) of l: fp's tail beyond chunk 0.
func (s *LinkSeeder) fetchTail(ctx context.Context, l *link, from int64) ([]byte, string, error) {
	resp, class := s.fetchLink(ctx, "tail", l, from, l.Src.Size-1)
	if class != "" {
		return nil, class, nil
	}
	defer resp.Body.Close()
	b := make([]byte, l.Src.Size-from)
	if _, err := io.ReadFull(resp.Body, b); err != nil {
		return nil, "", err
	}
	return b, "", nil
}

// fpCheck is a check of a version's edges in progress: its readers wait for
// done, then read class.
type fpCheck struct {
	done  chan struct{}
	class string
}

// fpMatched keeps that the edges of id's version matched its fp.
func (s *LinkSeeder) fpMatched(id string) {
	s.mu.Lock()
	s.fpOK[id] = true
	s.mu.Unlock()
}

// fpChecked is "" once l's edges matched its fp on this pod: by chunk 0's
// download, or by a check of the edges now, one per ID at a time that every
// caller waits for (until its ctx is done: unreachable). Else the class of
// the check's refusal; changed when the edges are not l's fp, which is not
// kept: the next read checks again.
// ponytail: the check runs before the chunk's request, a round trip more on
// the first read past chunk 0 of a version on the pod; run both at once if
// 2.19 shows the wait.
func (s *LinkSeeder) fpChecked(ctx context.Context, l *link) string {
	s.mu.Lock()
	if s.fpOK[l.ID] {
		s.mu.Unlock()
		return ""
	}
	c := s.fpChecks[l.ID]
	if c == nil {
		c = &fpCheck{done: make(chan struct{})}
		s.fpChecks[l.ID] = c
		s.mu.Unlock()
		// Its own deadline: a reader that leaves does not fail the others.
		cctx, cancel := context.WithTimeout(context.Background(), s.chunkTimeout)
		c.class = s.checkEdges(cctx, l)
		cancel()
		s.mu.Lock()
		delete(s.fpChecks, l.ID)
		if c.class == "" {
			s.fpOK[l.ID] = true
		}
		s.mu.Unlock()
		close(c.done)
	} else {
		s.mu.Unlock()
	}
	select {
	case <-c.done:
		return c.class
	case <-ctx.Done():
		return classUnreachable
	}
}

// checkEdges reads fp's edges of l from its source, the tail under the
// head's slot, and is "" when they hash to l's fp, changed when not, else
// the class of the refusal.
func (s *LinkSeeder) checkEdges(ctx context.Context, l *link) string {
	headLen, tailFrom := fpEdges(l.Src.Size)
	resp, class := s.fetchLink(ctx, "head", l, 0, headLen-1)
	if class != "" {
		return class
	}
	defer resp.Body.Close()
	head := make([]byte, headLen)
	if _, err := io.ReadFull(resp.Body, head); err != nil {
		return classUnreachable
	}
	tail, class, err := s.fetchTail(ctx, l, tailFrom)
	if class != "" {
		return class
	}
	if err != nil {
		return classUnreachable
	}
	if fp, err := links.ContentFP(l.Src.Size, head, tail); err != nil || fp != l.FP {
		mt.fpMismatch.Inc()
		return classChanged
	}
	return ""
}
