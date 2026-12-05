package services

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestPrepareDirOrder(t *testing.T) {
	t.Run("ok", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), lsID)
		if err := prepareDir(dir); err != nil {
			t.Fatal(err)
		}
		if fi, err := os.Stat(dir + ".touch"); err != nil || !fi.Mode().IsRegular() {
			t.Errorf(".touch: %v", err)
		}
		if fi, err := os.Stat(filepath.Join(dir, "link")); err != nil || !fi.IsDir() {
			t.Errorf("link: %v", err)
		}
		if fi, err := os.Stat(filepath.Join(dir, ".lock")); err != nil || !fi.Mode().IsRegular() {
			t.Errorf(".lock: %v", err)
		}
	})
	// DATA_DIR without a shard glob (the self-hosted image's /data) need not
	// exist yet: the torrent seeder makes it on its first write.
	t.Run("data dir missing", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "data", lsID)
		if err := prepareDir(dir); err != nil {
			t.Fatal(err)
		}
		if fi, err := os.Stat(dir + ".touch"); err != nil || !fi.Mode().IsRegular() {
			t.Errorf(".touch: %v", err)
		}
		if fi, err := os.Stat(filepath.Join(dir, ".lock")); err != nil || !fi.Mode().IsRegular() {
			t.Errorf(".lock: %v", err)
		}
	})
	t.Run("again touches", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), lsID)
		if err := prepareDir(dir); err != nil {
			t.Fatal(err)
		}
		past := ageTouch(t, dir)
		if err := prepareDir(dir); err != nil {
			t.Fatal(err)
		}
		if fi, _ := os.Stat(dir + ".touch"); !fi.ModTime().After(past) {
			t.Errorf(".touch not touched: %v", fi.ModTime())
		}
	})
	t.Run(".touch blocked", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), lsID)
		if err := os.Mkdir(dir+".touch", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir+".touch", "x"), nil, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := prepareDir(dir); err == nil {
			t.Error("no error")
		}
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Errorf("dir exists without a usable .touch: %v", err)
		}
	})
	t.Run("dir blocked", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), lsID)
		if err := os.WriteFile(dir, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := prepareDir(dir); err == nil {
			t.Error("no error")
		}
		if _, err := os.Stat(dir + ".touch"); err != nil {
			t.Errorf(".touch: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, ".lock")); err == nil {
			t.Error(".lock exists")
		}
	})
}

// Two cases as TestUploadReadGone (torrent-web-seeder 8715643
// server/services/upload_test.go:304-385).
func TestLockLinkDirGone(t *testing.T) {
	t.Run("no lock", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), lsID)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if _, err := lockLinkDir(dir); !errors.Is(err, errDirGone) {
			t.Errorf("err = %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, ".lock")); !os.IsNotExist(err) {
			t.Errorf(".lock created: %v", err)
		}
	})
	t.Run("removed while waiting", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), lsID)
		if err := prepareDir(dir); err != nil {
			t.Fatal(err)
		}
		lock, err := os.Open(filepath.Join(dir, ".lock"))
		if err != nil {
			t.Fatal(err)
		}
		if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
			t.Fatal(err)
		}
		res := make(chan error)
		go func() {
			f, err := lockLinkDir(dir)
			if f != nil {
				_ = f.Close()
			}
			res <- err
		}()
		time.Sleep(200 * time.Millisecond) // the goroutine has opened .lock and waits for it
		if err := os.RemoveAll(dir); err != nil {
			t.Fatal(err)
		}
		_ = lock.Close()
		if err := <-res; !errors.Is(err, errDirGone) {
			t.Errorf("err = %v", err)
		}
	})
}

// A reader holds the dir against the cleaner for as long as it keeps the lock.
func TestLockLinkDirHoldsCleaner(t *testing.T) {
	dir := filepath.Join(t.TempDir(), lsID)
	if err := prepareDir(dir); err != nil {
		t.Fatal(err)
	}
	f, err := lockLinkDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if cleanerDrop(t, dir) {
		t.Error("the cleaner dropped a held dir")
	}
	_ = f.Close()
	if !cleanerDrop(t, dir) {
		t.Error("the cleaner could not drop a released dir")
	}
}
