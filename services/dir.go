package services

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// prepareDir makes dir ready for a link: <dir>.touch (the cleaner's clock) is
// created or touched first, so a dir never exists without one; then
// <dir>/link, then <dir>/.lock, which the cleaner takes exclusive to drop the
// dir. It touches the file itself, not through TouchMap's 30 s cache: a cache
// hit must not skip the first touch of a dir. The data dir itself is made
// too: a DATA_DIR without a shard glob (the self-hosted image's /data) exists
// only once the torrent seeder has written to it.
func prepareDir(dir string) error {
	if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(dir+".touch", os.O_WRONLY|os.O_CREATE, 0o644)
	if err != nil {
		return err
	}
	_ = f.Close()
	now := time.Now()
	if err := os.Chtimes(dir+".touch", now, now); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(dir, "link"), 0o755); err != nil {
		return err
	}
	l, err := os.OpenFile(filepath.Join(dir, ".lock"), os.O_RDONLY|os.O_CREATE, 0o644)
	if err != nil {
		return err
	}
	return l.Close()
}

// errDirGone: the link has no dir here, or the cleaner removed it.
var errDirGone = errors.New("link dir is gone")

// lockLinkDir takes dir's .lock shared. Copied from the seeder's lockUpload
// (torrent-web-seeder 8715643 server/services/upload.go:222-247). .lock is not
// created: a dir without one is gone, as is one whose .lock was unlinked while
// this waited for the cleaner's exclusive hold to end (Nlink 0).
func lockLinkDir(dir string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, ".lock"), os.O_RDONLY, 0)
	if os.IsNotExist(err) {
		return nil, errDirGone
	}
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_SH); err != nil {
		_ = f.Close()
		return nil, err
	}
	var st syscall.Stat_t
	if err := syscall.Fstat(int(f.Fd()), &st); err != nil {
		_ = f.Close()
		return nil, err
	}
	if st.Nlink == 0 { // uint16 on darwin, uint64 on linux
		_ = f.Close()
		return nil, errDirGone
	}
	return f, nil
}
