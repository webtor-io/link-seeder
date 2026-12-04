package services

import (
	"net/textproto"
	"strconv"
	"strings"
)

// firstRange is the first range of a Range header that overlaps a file of
// size bytes, clipped to it. The header is read as http.ServeContent reads it
// (parseRange, go1.27.2 net/http/fs.go:1042-1117): one broken spec breaks the
// whole header, specs past the end are skipped. closed: the client gave an
// end or a suffix. ok is false without a header, with a broken one or when no
// range overlaps.
func firstRange(header string, size int64) (start, end int64, closed, ok bool) {
	specs, found := strings.CutPrefix(header, "bytes=")
	if !found {
		return 0, 0, false, false
	}
	for ra := range strings.SplitSeq(specs, ",") {
		ra = textproto.TrimString(ra)
		if ra == "" {
			continue
		}
		s, e, cut := strings.Cut(ra, "-")
		if !cut {
			return 0, 0, false, false
		}
		s, e = textproto.TrimString(s), textproto.TrimString(e)
		var rs, re int64
		var rc bool
		if s == "" {
			if e == "" || e[0] == '-' {
				return 0, 0, false, false
			}
			n, err := strconv.ParseInt(e, 10, 64)
			if err != nil || n < 0 {
				return 0, 0, false, false
			}
			rs, re, rc = size-min(n, size), size-1, true
		} else {
			i, err := strconv.ParseInt(s, 10, 64)
			if err != nil || i < 0 {
				return 0, 0, false, false
			}
			if i >= size {
				continue // past the end: parseRange does not read its end
			}
			rs, re = i, size-1
			if e != "" {
				j, err := strconv.ParseInt(e, 10, 64)
				if err != nil || i > j {
					return 0, 0, false, false
				}
				re, rc = min(j, size-1), true
			}
		}
		// rs == size: a suffix of 0 bytes, or a suffix of an empty file.
		if !ok && rs < size {
			start, end, closed, ok = rs, re, rc, true
		}
	}
	return start, end, closed, ok
}
