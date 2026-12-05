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
	resp, class := s.src.fetch(ctx, "check", l.Src, 0, 0)
	if class == "" {
		_ = resp.Body.Close()
	}
	s.answered(l.ID, dir, class)
	return class
}

// answered keeps what an answer of the source about the version of id says:
// "" confirms it now; gone, changed and denied hold for the version, so its
// confirmation is forgotten and its chunks in dir ("": unknown) dropped; any
// other class may pass, and is neither kept nor acted on.
func (s *LinkSeeder) answered(id, dir, class string) {
	switch class {
	case "":
		s.mu.Lock()
		s.confirmed[id] = s.now()
		s.mu.Unlock()
	case classGone, classChanged, classDenied:
		s.mu.Lock()
		delete(s.confirmed, id)
		s.mu.Unlock()
		if dir != "" {
			s.dropChunks(dir)
		}
	}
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
			tail, tailClass, tailErr = f.s.fetchTail(ctx, l.Src, tailFrom)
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

// fetchTail reads bytes [from, src.Size) of src: fp's tail beyond chunk 0.
func (s *LinkSeeder) fetchTail(ctx context.Context, src source, from int64) ([]byte, string, error) {
	resp, class := s.src.fetch(ctx, "tail", src, from, src.Size-1)
	if class != "" {
		return nil, class, nil
	}
	defer resp.Body.Close()
	b := make([]byte, src.Size-from)
	if _, err := io.ReadFull(resp.Body, b); err != nil {
		return nil, "", err
	}
	return b, "", nil
}
