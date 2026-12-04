// Copied from torrent-web-seeder 8715643 server/services/web_seeder.go.

package services

import (
	"context"
	"net"
	"net/http"
	"time"

	log "github.com/sirupsen/logrus"
)

// watchStall cancels a stream that has made no progress for timeout: a
// request whose client is gone or whose swarm is dead would otherwise hold
// its torrent (and a goroutine) until the process restarts. lastProgress is
// when the stream last moved, called once a tick; a stream that just started
// counts from start.
func watchStall(ctx context.Context, cancel context.CancelFunc, lastProgress func() time.Time, timeout time.Duration, logger *log.Entry) {
	if timeout <= 0 {
		return
	}
	start := time.Now()
	tick := time.NewTicker(min(timeout/4, 30*time.Second))
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			last := lastProgress()
			if last.IsZero() {
				last = start
			}
			if idle := time.Since(last); idle > timeout {
				logger.WithField("idle", idle.Round(time.Second)).Warn("stream stalled, cancelling")
				cancel()
				return
			}
		}
	}
}

// abortWrite fails r's pending and later writes. A client that stays
// connected and stops reading blocks the response in Write, where watchStall's
// cancel does not reach: the handler stayed until the client left, and on the
// torrent path its Hold kept the torrent and its dir (75 times on 2026-10-05
// for an hour or more).
func abortWrite(r *http.Request) {
	if c, ok := r.Context().Value(connKey{}).(net.Conn); ok {
		_ = c.SetWriteDeadline(time.Now())
	}
}
