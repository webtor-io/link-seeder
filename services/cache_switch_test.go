package services

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/webtor-io/torrent-store/links"
)

func TestCacheSwitch(t *testing.T) {
	quietLog(t)
	path := filepath.Join(t.TempDir(), "cache")
	write := func(s string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	clock := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	c := newCacheSwitch(path, func() time.Time { return clock })

	write("off\n")
	if !c.Off() {
		t.Fatal("1: \"off\\n\" does not turn the cache off")
	}
	write("on")
	if !c.Off() {
		t.Fatal("2: re-read before links.DenyReload")
	}
	clock = clock.Add(links.DenyReload)
	if c.Off() {
		t.Fatal("2: \"on\" keeps the cache off")
	}
	write(" OFF ")
	clock = clock.Add(links.DenyReload)
	if !c.Off() {
		t.Fatal("3: \" OFF \" does not turn the cache off")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(links.DenyReload)
	if c.Off() {
		t.Fatal("4: a missing file keeps the cache off")
	}
	write("off")
	clock = clock.Add(links.DenyReload)
	if !c.Off() {
		t.Fatal("5: \"off\" does not turn the cache off")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(links.DenyReload)
	if !c.Off() {
		t.Fatal("5: a read error dropped the value read before")
	}

	if newCacheSwitch("", nil) != nil {
		t.Fatal("6: no path, yet a switch")
	}
	if (*cacheSwitch)(nil).Off() {
		t.Fatal("6: nil is off")
	}
}
