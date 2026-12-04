package services

import (
	"strconv"
	"strings"
	"testing"
)

func TestFirstRange(t *testing.T) {
	many := make([]string, 200)
	for i := range many {
		many[i] = strconv.Itoa(2*i) + "-" + strconv.Itoa(2*i)
	}
	for _, c := range []struct {
		header         string
		start, end     int64
		closed, wantOK bool
	}{
		{"bytes=0-0", 0, 0, true, true},
		{"bytes=10-", 10, 99, false, true},
		{"bytes=-5", 95, 99, true, true},
		{"bytes=-500", 0, 99, true, true},
		{"bytes=" + strings.Join(many, ","), 0, 0, true, true},
		{"bytes=200-300,0-0", 0, 0, true, true},
		{"bytes=200-x,0-0", 0, 0, true, true}, // parseRange skips a start past the end before its end
		{"bytes=50-1000", 50, 99, true, true},
		{"bytes= 7-8 ", 7, 8, true, true},
		{"bytes=100-", 0, 0, false, false},
		{"bytes=-0", 0, 0, false, false},
		{"items=0-1", 0, 0, false, false},
		{"bytes=5-2", 0, 0, false, false},
		{"bytes=0-0,x", 0, 0, false, false},
		{"bytes=", 0, 0, false, false},
		{"", 0, 0, false, false},
	} {
		start, end, closed, ok := firstRange(c.header, 100)
		if ok != c.wantOK || ok && (start != c.start || end != c.end || closed != c.closed) {
			h := c.header
			if len(h) > 40 {
				h = h[:40] + "…"
			}
			t.Errorf("%q: %d,%d closed=%v ok=%v, want %d,%d closed=%v ok=%v",
				h, start, end, closed, ok, c.start, c.end, c.closed, c.wantOK)
		}
	}
}
