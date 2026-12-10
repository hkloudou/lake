// Package mem is an in-memory storage backend for tests and local dev.
// One Store vends many buckets. It does not presign; a test stands in for the
// client's upload with PutWithMeta.
package mem

import (
	"context"
	"fmt"
	"maps"
	"sync"

	"github.com/hkloudou/lake/v3/storage"
)

// Store is a process-local object store.
type Store struct {
	mu sync.RWMutex
	m  map[string]object // "bucket/path" -> object
}

type object struct {
	data []byte
	meta map[string]string
}

func New() *Store { return &Store{m: map[string]object{}} }

// Bucket returns a bucket-scoped Storage; use it inside a storage.Resolver.
// It also deletes (storage.Deleter) and returns an object's metadata
// (storage.MetaGetter).
func (s *Store) Bucket(name string) *Bucket { return &Bucket{s: s, bucket: name} }

// Bucket is one bucket of a Store.
type Bucket struct {
	s      *Store
	bucket string
}

var (
	_ storage.Storage    = (*Bucket)(nil)
	_ storage.Deleter    = (*Bucket)(nil)
	_ storage.MetaGetter = (*Bucket)(nil)
)

func (v *Bucket) key(path string) string { return v.bucket + "/" + path }

func (v *Bucket) Get(ctx context.Context, path string) ([]byte, error) {
	data, _, err := v.GetWithMeta(ctx, path)
	return data, err
}

func (v *Bucket) GetWithMeta(_ context.Context, path string) ([]byte, map[string]string, error) {
	v.s.mu.RLock()
	o, ok := v.s.m[v.key(path)]
	v.s.mu.RUnlock()
	if !ok {
		return nil, nil, fmt.Errorf("mem: not found: %s", v.key(path))
	}
	return append([]byte(nil), o.data...), maps.Clone(o.meta), nil
}

func (v *Bucket) Put(ctx context.Context, path string, data []byte) error {
	return v.PutWithMeta(ctx, path, data, nil)
}

// PutWithMeta stores an object with user metadata, as an upload through a
// presigned URL does in a real object store.
func (v *Bucket) PutWithMeta(_ context.Context, path string, data []byte, meta map[string]string) error {
	o := object{data: append([]byte(nil), data...), meta: maps.Clone(meta)}
	v.s.mu.Lock()
	v.s.m[v.key(path)] = o
	v.s.mu.Unlock()
	return nil
}

// Delete removes the object; one that is not there is not an error.
func (v *Bucket) Delete(_ context.Context, path string) error {
	v.s.mu.Lock()
	delete(v.s.m, v.key(path))
	v.s.mu.Unlock()
	return nil
}
