// Package file keeps Lake objects in a directory tree: a local disk, a NAS
// mount, JuiceFS. It offers the tree in two roles.
//
// NewCache is a cache in front of a bucket: the bucket stays the place of
// record and the directory answers the reads. This is the role for a local
// disk, which is fast but is not where a catalog's only snapshot should live.
//
// New is a storage backend: one Store vends many buckets, each a directory
// under the root. A filesystem cannot presign an upload, so the backend
// holds what Lake itself writes — snapshots — and not client-uploaded deltas.
// Every process that reads a catalog must then see the same tree; the root
// may be mounted at a different place on each machine, because a recorded
// URI names only the bucket and the path below it. Snapshots are what is
// left when the index is lost, so use this role only on a filesystem as
// durable as the object store.
//
// Catalog names are case-sensitive, so the filesystem under a Store must be
// too; a Cache checks each file against the name it was asked for and needs
// no such thing. A catalog's snapshot files sit in the directory of its
// name, beside the directories of the catalogs below it; the two never share
// a name, because a segment of a catalog name has no "." except one in front
// of it.
package file

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/hkloudou/lake/v3/storage"
)

// Store is a directory tree of buckets.
type Store struct{ root string }

// New returns a Store rooted at the directory root. Nothing is created until
// the first Put.
func New(root string) *Store { return &Store{root: root} }

// Bucket returns a bucket-scoped Storage whose objects live under
// root/name; use it inside a storage.Resolver.
func (s *Store) Bucket(name string) storage.Storage { return bucket{s.root, name} }

type bucket struct{ root, name string }

// file maps an object path to its file. Both parts must stay inside the root:
// a name that is absolute or climbs out with ".." is refused. The check is on
// the name only. A symbolic link inside the tree is followed: nothing Lake
// does creates one, so it is the operator's own, for example a bucket kept on
// another disk.
func (b bucket) file(path string) (string, error) {
	if !filepath.IsLocal(b.name) || !filepath.IsLocal(filepath.FromSlash(path)) {
		return "", fmt.Errorf("file: %q/%q is not a path inside the store", b.name, path)
	}
	return filepath.Join(b.root, b.name, filepath.FromSlash(path)), nil
}

func (b bucket) Get(_ context.Context, path string) ([]byte, error) {
	name, err := b.file(path)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(name)
	if err != nil {
		return nil, fmt.Errorf("file: get: %w", err)
	}
	return data, nil
}

// Put writes the object so that a reader sees the old file or the whole new
// one, never part of it, and flushes it to disk first: this file is the
// place of record.
func (b bucket) Put(_ context.Context, path string, data []byte) error {
	name, err := b.file(path)
	if err != nil {
		return err
	}
	return writeFile(name, true, data)
}

// Delete removes the object's file; one that is not there is not an error.
func (b bucket) Delete(_ context.Context, path string) error {
	name, err := b.file(path)
	if err != nil {
		return err
	}
	if err := os.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("file: delete: %w", err)
	}
	return nil
}

// List returns the files directly inside dir. The directories of the
// catalogs below it and the temporary files of writes in progress are left
// out; a directory that does not exist is empty.
func (b bucket) List(_ context.Context, dir string) ([]storage.Object, error) {
	name, err := b.file(dir)
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("file: list: %w", err)
	}
	var out []storage.Object
	for _, e := range entries {
		if !e.Type().IsRegular() || strings.HasPrefix(e.Name(), ".put.") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue // removed since the directory was read
		}
		out = append(out, storage.Object{Path: dir + "/" + e.Name(), Size: info.Size(), ModTime: info.ModTime()})
	}
	return out, nil
}

// writeFile puts the parts, one after the other, at name through a temporary
// file in the same directory, renamed into place when complete. With flush
// the bytes are forced to disk before the rename, so the name never refers
// to a file a crash could leave incomplete.
func writeFile(name string, flush bool, parts ...[]byte) (err error) {
	dir := filepath.Dir(name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("file: put: %w", err)
	}
	// ".put.NNN" has two dots, so it is never the name of a catalog's folder.
	tmp, err := os.CreateTemp(dir, ".put.*")
	if err != nil {
		return fmt.Errorf("file: put: %w", err)
	}
	defer func() {
		if err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmp.Name())
			err = fmt.Errorf("file: put: %w", err)
		}
	}()
	for _, part := range parts {
		if _, err = tmp.Write(part); err != nil {
			return err
		}
	}
	if err = tmp.Chmod(0o644); err != nil { // CreateTemp makes it owner-only
		return err
	}
	if flush {
		if err = tmp.Sync(); err != nil {
			return err
		}
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), name)
}
