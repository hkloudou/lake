package file

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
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
// read, so nothing expires with age. Instead each directory keeps a window
// of its own history: the snapshots whose stop — the "{ts}" of the tsSeq in
// their file names — lies within the window before its newest snapshot's.
// When an entry is written, the snapshots from before that are deleted. The
// window is measured on the catalog's own timeline, not on the clock: a
// catalog snapshotted once a day keeps its latest snapshot, one snapshotted
// every second keeps the last few minutes of them. What trimming cannot
// reach — the last snapshots of a catalog nobody writes to any more — Sweep
// removes by age when the program calls it, and it spares what is still
// being read: a hit refreshes the time of a file that has not been touched
// for an hour. Nothing runs in the background.
//
// Every file may vanish at any time without harm: a missing or unreadable
// entry is a miss, answered from the bucket, and a failed write is ignored.
// So a full disk, or a Sweep running beside readers, costs reads of the
// bucket and never an error.
//
// A cache must never answer with the wrong bytes, so every file ends with
// four bytes the rest has to agree with: the CRC-32C, big-endian, of the
// entry's name, a zero byte, and the content. The content comes first and
// is the snapshot as it is.
//
// A file that does not check out is a miss like a missing one. That covers
// a file cut short by a crash (which is why writes are not flushed to disk),
// one damaged later, and one that belongs to another entry: on a filesystem
// that does not tell upper-case names from lower-case ones — the default on
// macOS and Windows — the catalogs "Users" and "users" share their files,
// and each is still only ever given its own snapshot, because the name is
// part of what is checked. There is no version field: a file in any other
// layout fails the check and is rewritten on its next load.
//
// Known and accepted: on such a filesystem those two catalogs also share
// their window, since it is kept per directory. The one written less may
// then never stay cached, and every read of it goes to the backend. What it
// reads is right either way; the cache is only less of one.
type Cache struct {
	root   string
	window uint64 // seconds
	flight xsync.SingleFlight[[]byte]
}

// DefaultWindow is the window a Cache keeps when none is given.
const DefaultWindow = 5 * time.Minute

// touchAfter is how old the modification time of a file that is still being
// read may get before a hit sets it to now. It keeps the write this costs to
// one an hour per file, and means Sweep never removes a file that was read
// within its age less this hour.
const touchAfter = time.Hour

// NewCache returns a Cache under the directory root that keeps, for each
// catalog, the snapshots of the window before its newest one. A window
// shorter than a second, zero included, means DefaultWindow.
//
// The window is how long a reader may take between listing a catalog and
// fetching the snapshot it was pointed at and still find it here. Its cost
// is disk: a directory holds every snapshot saved in that span, so a catalog
// snapshotted ten times a second holds 3,000 of them under the default. Give
// such catalogs a shorter window. Nothing is created until the first entry
// is stored.
func NewCache(root string, window time.Duration) *Cache {
	if window < time.Second {
		window = DefaultWindow
	}
	return &Cache{root: root, window: uint64(window / time.Second)}
}

func (c *Cache) file(namespace, key string) (string, error) {
	if !filepath.IsLocal(filepath.FromSlash(namespace)) || !filepath.IsLocal(filepath.FromSlash(key)) {
		return "", fmt.Errorf("file: %q/%q is not a path inside the cache", namespace, key)
	}
	return filepath.Join(c.root, filepath.FromSlash(namespace), filepath.FromSlash(key)), nil
}

// Take is read-through. An entry that is missing, unreadable or does not
// check out is a miss: the loader then runs once per entry across concurrent
// callers, and its result is stored best-effort. Every caller gets a private
// slice.
func (c *Cache) Take(ctx context.Context, namespace, key string, loader func() ([]byte, error)) ([]byte, error) {
	name, err := c.file(namespace, key)
	if err != nil {
		return nil, err
	}
	entry := namespace + "/" + key
	if data, ok := read(name, entry); ok {
		return data, nil
	}
	data, err := c.flight.Do(ctx, name, func() ([]byte, error) {
		data, err := loader()
		if err == nil {
			_ = c.write(name, entry, data) // best-effort
		}
		return data, err
	})
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), data...), nil
}

// read returns the content of the cache file name if it is whole and is the
// one for entry. A hit on a file whose modification time is older than
// touchAfter sets it to now: that time is what Sweep goes by, so a file that
// is still being read is not swept away.
func read(name, entry string) (data []byte, ok bool) {
	f, err := os.Open(name)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, false
	}
	raw := make([]byte, info.Size())
	if _, err := io.ReadFull(f, raw); err != nil {
		return nil, false
	}
	if data, ok = unframe(raw, entry); ok && time.Since(info.ModTime()) > touchAfter {
		now := time.Now()
		_ = os.Chtimes(name, now, now)
	}
	return data, ok
}

// Set writes data through to the cache (write-through warming).
func (c *Cache) Set(_ context.Context, namespace, key string, data []byte) error {
	name, err := c.file(namespace, key)
	if err != nil {
		return err
	}
	return c.write(name, namespace+"/"+key, data)
}

// write makes room in the entry's directory, then stores the entry. The
// trimming comes first: on a full disk it is what lets the write succeed. A
// snapshot from before the window is not stored at all — the reader that
// asked for it holds its bytes, and nobody will ask again.
func (c *Cache) write(name, entry string, data []byte) error {
	if !c.trim(filepath.Dir(name), filepath.Base(name)) {
		return nil
	}
	tail := checksum(entry, data)
	return writeFile(name, false, data, tail[:])
}

const checksumLen = 4

var crc32c = crc32.MakeTable(crc32.Castagnoli)

// checksum is what follows the content of a cache file for data stored as
// entry. It covers the entry's name as well as the content.
func checksum(entry string, data []byte) (tail [checksumLen]byte) {
	sum := crc32.Update(0, crc32c, []byte(entry))
	sum = crc32.Update(sum, crc32c, []byte{0})
	sum = crc32.Update(sum, crc32c, data)
	binary.BigEndian.PutUint32(tail[:], sum)
	return tail
}

// unframe returns the content of a cache file, if the file is whole and is
// the one for entry.
func unframe(raw []byte, entry string) (data []byte, ok bool) {
	if len(raw) < checksumLen {
		return nil, false
	}
	n := len(raw) - checksumLen
	data = raw[:n:n] // capped, so that appending to it never reaches the checksum
	return data, [checksumLen]byte(raw[n:]) == checksum(entry, data)
}

// trim deletes the snapshots of dir from before the window, counted back
// from the newest snapshot once incoming is there, and reports whether
// incoming is within it. The newest is the one with the latest stop. Only
// files named like snapshots take part: anything else in the directory, the
// directories of the catalogs below included, is left alone.
func (c *Cache) trim(dir, incoming string) (store bool) {
	newest, isSnap := objkey.SnapOrder(incoming)
	if !isSnap {
		return true
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return true // no directory yet: nothing to trim
	}
	stops := map[string]uint64{incoming: newest[0]}
	for _, e := range entries {
		if o, ok := objkey.SnapOrder(e.Name()); ok && e.Type().IsRegular() && e.Name() != incoming {
			stops[e.Name()] = o[0]
			newest[0] = max(newest[0], o[0])
		}
	}
	if newest[0] < c.window {
		return true // the window reaches back past the beginning of time
	}
	oldest := newest[0] - c.window
	for name, stop := range stops {
		if stop < oldest && name != incoming {
			_ = os.Remove(filepath.Join(dir, name))
		}
	}
	return stops[incoming] >= oldest
}

// Sweep deletes every file under the root whose modification time is more
// than olderThan ago, and reports how many it removed and how many bytes of
// entries remain; with olderThan <= 0 it only measures. That time is when
// the file was written or, for a file still being read, at most an hour
// before its last hit — so Sweep removes what has not been read for
// olderThan less an hour. Use an age well above that hour: a day, a week.
// Sweep is the one way to reach the files of a catalog that is no longer
// written or read, so a long-lived cache needs it now and then; the program
// decides when, for example nightly. It may run beside readers and writers.
// The walk visits every file once, so its cost grows with the number of
// entries. Directories are left in place. A file that is old enough and
// cannot be removed is still there, so it is counted among what remains.
// Known and accepted: a directory that cannot be read is passed over, and
// what is in it is neither removed nor counted. Sweep is housekeeping for a
// cache: it does what it can and does not fail over the rest.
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
			switch err := os.Remove(path); {
			case err == nil:
				removed++
				return nil
			case errors.Is(err, fs.ErrNotExist):
				return nil // another sweep, or a writer, was faster
			}
			// It could not be removed, so it is still there, taking its space.
		}
		remaining += info.Size()
		return nil
	})
	return removed, remaining, err
}
