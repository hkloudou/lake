package file

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/hkloudou/lake/v3/internal/xsync"
)

// Cache keeps cached objects in a directory tree, one file per entry at
// root/namespace/key. It has the methods of cached.Cache, so it goes where a
// cached.NewRedisCache would: in front of a bucket that stays the place of
// record.
//
// An entry older than ttl is not served. Expired files are deleted at two
// moments: when an entry is written, those of its own directory go; and
// Sweep clears the whole tree whenever the program calls it. Nothing runs in
// the background. With ttl <= 0 nothing expires.
//
// Every file may vanish at any time without harm: a missing, unreadable or
// expired entry is a miss, answered from the bucket, and a failed write is
// ignored. So a full disk, or a Sweep running beside readers, costs reads of
// the bucket and never an error.
type Cache struct {
	root   string
	ttl    time.Duration
	flight xsync.SingleFlight[[]byte]
}

// NewCache returns a Cache under the directory root. Nothing is created
// until the first entry is stored.
func NewCache(root string, ttl time.Duration) *Cache {
	return &Cache{root: root, ttl: ttl}
}

func (c *Cache) file(namespace, key string) (string, error) {
	if !filepath.IsLocal(filepath.FromSlash(namespace)) || !filepath.IsLocal(filepath.FromSlash(key)) {
		return "", fmt.Errorf("file: %q/%q is not a path inside the cache", namespace, key)
	}
	return filepath.Join(c.root, filepath.FromSlash(namespace), filepath.FromSlash(key)), nil
}

// Take is read-through. A missing, unreadable or expired entry is a miss:
// the loader then runs once per entry across concurrent callers, and its
// result is stored best-effort. Every caller gets a private slice.
func (c *Cache) Take(ctx context.Context, namespace, key string, loader func() ([]byte, error)) ([]byte, error) {
	name, err := c.file(namespace, key)
	if err != nil {
		return nil, err
	}
	if data, ok := c.read(name); ok {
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

func (c *Cache) expired(modTime time.Time) bool {
	return c.ttl > 0 && time.Since(modTime) > c.ttl
}

func (c *Cache) read(name string) ([]byte, bool) {
	if c.ttl > 0 {
		if info, err := os.Stat(name); err != nil || c.expired(info.ModTime()) {
			return nil, false
		}
	}
	data, err := os.ReadFile(name)
	return data, err == nil
}

// write drops the expired files of the entry's directory, then stores the
// entry. Stale entries pile up where new ones arrive — every snapshot of a
// catalog is a file of its own in that catalog's directory — so each write
// cleans the directory it lands in: that one directory, not what lies below
// it. The cleaning comes first: on a full disk it is what makes room for the
// write.
func (c *Cache) write(name string, data []byte) error {
	if c.ttl > 0 {
		dir := filepath.Dir(name)
		if entries, err := os.ReadDir(dir); err == nil {
			for _, e := range entries {
				if !e.Type().IsRegular() {
					continue // the directories of the catalogs below: listed, never opened
				}
				if info, err := e.Info(); err == nil && c.expired(info.ModTime()) {
					_ = os.Remove(filepath.Join(dir, e.Name()))
				}
			}
		}
	}
	return writeFile(name, data)
}

// Sweep deletes every expired file under the root and reports how many it
// removed and how many bytes of entries remain. It is the one way to reach
// the files of a catalog that is no longer written, so a long-lived cache
// needs it now and then; the program decides when, for example nightly. It
// may run beside readers and writers. The walk visits every file once, so
// its cost grows with the number of entries. Directories are left in place.
func (c *Cache) Sweep(ctx context.Context) (removed int, remaining int64, err error) {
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
		if c.expired(info.ModTime()) {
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
