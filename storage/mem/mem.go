// Package mem is an in-memory storage backend for tests and local dev.
// One Store vends many buckets; it does not support presign.
package mem

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/hkloudou/lake/v3/storage"
)

// Store is a process-local object store.
type Store struct {
	mu sync.RWMutex
	m  map[string]object // "bucket/path" -> object
}

type object struct {
	data []byte
	mod  time.Time
}

func New() *Store { return &Store{m: map[string]object{}} }

// Bucket returns a bucket-scoped Storage; use it inside a storage.Resolver.
// It can also delete and list (storage.Deleter, storage.Lister).
func (s *Store) Bucket(name string) storage.Storage { return &view{s: s, bucket: name} }

type view struct {
	s      *Store
	bucket string
}

func (v *view) key(path string) string { return v.bucket + "/" + path }

func (v *view) Get(_ context.Context, path string) ([]byte, error) {
	v.s.mu.RLock()
	o, ok := v.s.m[v.key(path)]
	v.s.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("mem: not found: %s", v.key(path))
	}
	return append([]byte(nil), o.data...), nil
}

func (v *view) Put(_ context.Context, path string, data []byte) error {
	o := object{data: append([]byte(nil), data...), mod: time.Now()}
	v.s.mu.Lock()
	v.s.m[v.key(path)] = o
	v.s.mu.Unlock()
	return nil
}

// Delete removes the object; one that is not there is not an error.
func (v *view) Delete(_ context.Context, path string) error {
	v.s.mu.Lock()
	delete(v.s.m, v.key(path))
	v.s.mu.Unlock()
	return nil
}

// List returns the objects directly inside dir, in no particular order.
func (v *view) List(_ context.Context, dir string) ([]storage.Object, error) {
	prefix := v.key(dir) + "/"
	var out []storage.Object
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	for key, o := range v.s.m {
		if name, ok := strings.CutPrefix(key, prefix); ok && name != "" && !strings.Contains(name, "/") {
			out = append(out, storage.Object{Path: dir + "/" + name, Size: int64(len(o.data)), ModTime: o.mod})
		}
	}
	return out, nil
}
