package services

import (
	"context"
	"io"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"
)

// A clip's poster.jpg is its post's picture, read at the locator's thumb by
// the source client (every hop judged, https only), never logged, and kept
// on the locator: one read per locator.
const (
	posterPath    = "poster.jpg"
	posterMax     = 1 << 20
	posterTimeout = 15 * time.Second
)

var posterTypes = []string{"image/jpeg", "image/png", "image/webp"}

// posterOnce is poster.jpg of a locator: 200 with the picture, or 404 or 424
// with the class of the refusal.
type posterOnce struct {
	once  sync.Once
	code  int
	class string
	typ   string
	body  []byte
}

// read reads thumb on a deadline of its own, so a reader who leaves does not
// end it for the others.
func (p *posterOnce) read(ctx context.Context, src *sourceClient, thumb string) {
	if thumb == "" {
		p.code = http.StatusNotFound
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), posterTimeout)
	defer cancel()
	resp, class := src.fetch(ctx, "poster", source{URL: thumb, Whole: true}, 0, posterMax-1)
	if class == "" {
		body, err := io.ReadAll(io.LimitReader(resp.Body, posterMax+1))
		_ = resp.Body.Close()
		p.typ = http.DetectContentType(body)
		switch {
		case err != nil:
			class = classUnreachable
		case len(body) > posterMax: // past its Content-Range, or a 200 of no length
			class = classNoRange
		case !slices.Contains(posterTypes, p.typ):
			class = classRefused
		default:
			p.code, p.body = http.StatusOK, body
			return
		}
	}
	p.code, p.class = http.StatusNotFound, class
	if class == classBusy || class == classUnreachable {
		p.code = http.StatusFailedDependency
	}
}

// servePoster answers poster.jpg of clip l. It never locates again nor drops
// the locator: a refusal of the picture is no word on the clip.
func (s *LinkSeeder) servePoster(w http.ResponseWriter, r *http.Request, l *link) {
	loc, _, class := s.locatorOf(r.Context(), l, nil)
	if class != "" {
		if ra := s.locateRetry(l.ID); class == classBusy && ra > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(ra))
		}
		s.refuse(w, l.ID, statusOf(class), class, nil)
		return
	}
	p := loc.poster
	p.once.Do(func() { p.read(r.Context(), s.src, loc.thumb) })
	if p.code != http.StatusOK {
		s.refuse(w, l.ID, p.code, p.class, nil)
		return
	}
	h := w.Header()
	h.Set("Content-Type", p.typ)
	h.Set("Content-Length", strconv.Itoa(len(p.body)))
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(p.body)
	}
	mt.requests.WithLabelValues("ok").Inc()
}
