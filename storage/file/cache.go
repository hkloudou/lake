package file

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/internal/xsync"
)

// Cache keeps cached snapshots in a directory tree, one file per entry at
// root/namespace/key. It has the methods of cached.Cache, so it goes where a
// cached.NewRedisCache would: in front of a bucket that stays the place of
// record.
//
// A snapshot never changes, and only the newest ones of a catalog are ever
// read, so nothing expires with age. Instead each directory keeps the
// snapshots of its keep newest stop seconds — the "{ts}" of the tsSeq in
// their file names: when an entry is written, the snapshots of earlier
// seconds are deleted. Counting seconds, not files, is what keeps the cache
// useful for a catalog written many times a second: a reader is handed a
// snapshot when it lists and fetches it a moment later, and by then several
// newer ones may exist. What trimming cannot reach — the last snapshots of a
// catalog nobody writes to any more — Sweep removes when the program calls
// it. Nothing runs in the background.
//
// Every file may vanish at any time without harm: a missing or unreadable
// entry is a miss, answered from the bucket, and a failed write is ignored.
// So a full disk, or a Sweep running beside readers, costs reads of the
// bucket and never an error.
type Cache struct {
	root   string
	keep   int
	flight xsync.SingleFlight[[]byte]
}

// NewCache returns a Cache under the directory root that keeps, for each
// catalog, the snapshots of its keep newest stop seconds; keep < 1 keeps
// every snapshot. With 2, a snapshot stays for at least a second after a
// newer one arrives, however fast they come; a catalog with ten snapshots a
// second then holds up to twenty of them. Nothing is created until the first
// entry is stored.
func NewCache(root string, keep int) *Cache {
	return &Cache{root: root, keep: keep}
}

func (c *Cache) file(namespace, key string) (string, error) {
	if !filepath.IsLocal(filepath.FromSlash(namespace)) || !filepath.IsLocal(filepath.FromSlash(key)) {
		return "", fmt.Errorf("file: %q/%q is not a path inside the cache", namespace, key)
	}
	return filepath.Join(c.root, filepath.FromSlash(namespace), filepath.FromSlash(key)), nil
}

// Take is read-through. A missing or unreadable entry is a miss: the loader
// then runs once per entry across concurrent callers, and its result is
// stored best-effort. Every caller gets a private slice.
func (c *Cache) Take(ctx context.Context, namespace, key string, loader func() ([]byte, error)) ([]byte, error) {
	name, err := c.file(namespace, key)
	if err != nil {
		return nil, err
	}
	if data, err := os.ReadFile(name); err == nil {
		return data, nil
	}
	data, err := c.flight.Do(ctx, name, func() ([]byte, error) {
		data, err := loader()
		if err == nil {
			_ = c.write(name, data) // best-effort
		}
		return data, err
	})
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), data...), nil
}

// Set writes data through to the cache (write-through warming).
func (c *Cache) Set(_ context.Context, namespace, key string, data []byte) error {
	name, err := c.file(namespace, key)
	if err != nil {
		return err
	}
	return c.write(name, data)
}

// write makes room in the entry's directory, then stores the entry. The
// trimming comes first: on a full disk it is what lets the write succeed. A
// snapshot of a second earlier than the keep newest already there is not
// stored at all — the reader that asked for it holds its bytes, and nobody
// will ask again.
func (c *Cache) write(name string, data []byte) error {
	if !c.trim(filepath.Dir(name), filepath.Base(name)) {
		return nil
	}
	return writeFile(name, data)
}

// trim deletes the snapshots of dir that fall outside the keep newest stop
// seconds once incoming is there, and reports whether incoming is within
// them. A second of a later removal generation counts as newer than any of
// an earlier one. Only files named like snapshots take part: anything else
// in the directory, the directories of the catalogs below included, is left
// alone.
func (c *Cache) trim(dir, incoming string) (store bool) {
	order, isSnap := objkey.SnapOrder(incoming)
	if c.keep < 1 || !isSnap {
		return true
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return true // no directory yet: nothing to trim
	}
	type second = [2]uint64 // removal generation, stop second
	of := func(o [3]uint64) second { return second{o[0], o[1]} }
	seconds := []second{of(order)}
	others := map[string]second{}
	for _, e := range entries {
		if o, ok := objkey.SnapOrder(e.Name()); ok && e.Type().IsRegular() && e.Name() != incoming {
			others[e.Name()] = of(o)
			seconds = append(seconds, of(o))
		}
	}
	slices.SortFunc(seconds, func(a, b second) int { return slices.Compare(b[:], a[:]) }) // newest first
	seconds = slices.Compact(seconds)
	if len(seconds) <= c.keep {
		return true
	}
	oldestKept := seconds[c.keep-1]
	kept := func(s second) bool { return slices.Compare(s[:], oldestKept[:]) >= 0 }
	for name, s := range others {
		if !kept(s) {
			_ = os.Remove(filepath.Join(dir, name))
		}
	}
	return kept(of(order))
}

// Sweep deletes every file under the root that was written more than
// olderThan ago, and reports how many it removed and how many bytes of
// entries remain; with olderThan <= 0 it only measures. It is the one way to
// reach the files of a catalog that is no longer written, so a long-lived
// cache needs it now and then; the program decides when, for example nightly
// with a week as olderThan. A snapshot that is still current is fetched from
// the bucket again on its next read. Sweep may run beside readers and
// writers. The walk visits every file once, so its cost grows with the
// number of entries. Directories are left in place.
func (c *Cache) Sweep(ctx context.Context, olderThan time.Duration) (removed int, remaining int64, err error) {
	err = filepath.WalkDir(c.root, func(path string, d fs.DirEntry, walkErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if walkErr != nil || d.IsDir() {
			return nil // a directory or file that vanished meanwhile: nothing to do
		}
		info, err := d.Info()
		if err != nil || !info.Mode().IsRegular() {
			return nil
		}
		if olderThan > 0 && time.Since(info.ModTime()) > olderThan {
			if os.Remove(path) == nil {
				removed++
			}
			return nil
		}
		remaining += info.Size()
		return nil
	})
	return removed, remaining, err
}
