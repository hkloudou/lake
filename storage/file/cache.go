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
// read, so nothing expires with age. Instead each directory keeps its keep
// newest snapshots, by the tsSeq in their file names: when an entry is
// written, the older ones of that directory are deleted. What that cannot
// reach — the last snapshots of a catalog nobody writes to any more — Sweep
// removes when the program calls it. Nothing runs in the background.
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

// NewCache returns a Cache under the directory root that keeps the keep
// newest snapshots of each catalog; keep < 1 keeps all of them. Two is a
// good number: a reader that listed just before a new snapshot was saved
// still finds the one it was pointed at. Nothing is created until the first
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
// snapshot older than the keep newest already there is not stored at all —
// the reader that asked for it holds its bytes, and nobody will ask again.
func (c *Cache) write(name string, data []byte) error {
	if !c.trim(filepath.Dir(name), filepath.Base(name)) {
		return nil
	}
	return writeFile(name, data)
}

// trim deletes the snapshots of dir that would fall outside the keep newest
// once incoming is there, and reports whether incoming is one of those keep.
// Only files named like snapshots take part: anything else in the directory,
// the directories of the catalogs below included, is left alone.
func (c *Cache) trim(dir, incoming string) (store bool) {
	order, isSnap := objkey.SnapOrder(incoming)
	if c.keep < 1 || !isSnap {
		return true
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return true // no directory yet: nothing to trim
	}
	type snap struct {
		name  string
		order [3]uint64
	}
	snaps := []snap{{incoming, order}}
	for _, e := range entries {
		if o, ok := objkey.SnapOrder(e.Name()); ok && e.Type().IsRegular() && e.Name() != incoming {
			snaps = append(snaps, snap{e.Name(), o})
		}
	}
	slices.SortFunc(snaps, func(a, b snap) int { return slices.Compare(b.order[:], a.order[:]) }) // newest first
	for i, s := range snaps {
		switch {
		case s.name == incoming:
			store = i < c.keep
		case i >= c.keep:
			_ = os.Remove(filepath.Join(dir, s.name))
		}
	}
	return store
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
