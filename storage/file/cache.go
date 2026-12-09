package file

import (
	"context"
	"fmt"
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
// An entry older than ttl is not served, and is deleted the next time an
// entry is written into its directory. There is no background sweep: a
// directory nothing is written to keeps its last files. With ttl <= 0
// nothing expires.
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

// write stores one entry, then deletes the expired files next to it. Stale
// entries pile up where new ones arrive — every snapshot of a catalog is a
// file of its own in that catalog's directory — so each write cleans the
// directory it lands in, and no sweep of the whole tree is ever needed.
func (c *Cache) write(name string, data []byte) error {
	if err := writeFile(name, data); err != nil {
		return err
	}
	if c.ttl <= 0 {
		return nil
	}
	dir := filepath.Dir(name)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	for _, e := range entries {
		if info, err := e.Info(); err == nil && info.Mode().IsRegular() && c.expired(info.ModTime()) {
			_ = os.Remove(filepath.Join(dir, e.Name()))
		}
	}
	return nil
}
