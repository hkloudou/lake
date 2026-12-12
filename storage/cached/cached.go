package cached

import (
	"bytes"
	"context"
	"fmt"

	"github.com/hkloudou/lake/v3/storage"
)

// cachedStorage decorates a storage.Storage with read-through Get and
// write-through Put. namespace isolates this backend's keys in a shared cache.
type cachedStorage struct {
	namespace string
	base      storage.Storage
	cache     Cache
}

// Get is read-through: a cache hit skips the backend; a miss loads from the
// backend and stores the result.
//
// An empty answer is an error here already, and so is not stored. No
// snapshot is empty, and Lake refuses one; kept in a cache, it would go on
// being refused after the backend answers rightly again — for good in a
// directory, and in Redis for as long as it is read.
//
// Known and accepted: an empty entry that a cache already holds, taken in
// before this was refused here, is still what the cache answers with, and
// Lake goes on refusing it. Such a cache is to be cleared; a hit is not
// looked at here.
func (s cachedStorage) Get(ctx context.Context, path string) ([]byte, error) {
	return s.cache.Take(ctx, s.namespace, path, func() ([]byte, error) {
		data, err := s.base.Get(ctx, path)
		if err == nil && len(bytes.TrimSpace(data)) == 0 {
			return nil, fmt.Errorf("cached: %s/%s is empty", s.namespace, path)
		}
		return data, err
	})
}

// Put writes to the backend, then warms the cache with the same bytes
// (write-through). This is what lets the next reader of a just-saved snapshot
// hit the cache instead of paying a cold backend round-trip. The warm is
// best-effort: a cache-write failure never fails the Put.
func (s cachedStorage) Put(ctx context.Context, path string, data []byte) error {
	if err := s.base.Put(ctx, path, data); err != nil {
		return err
	}
	_ = s.cache.Set(ctx, s.namespace, path, data)
	return nil
}

// Delete goes straight to the backend when it has the capability, and says
// so when it has not. A deleted object is not taken out of the cache:
// Lake deletes only what nothing points at any more, so nothing will ask for
// it, and the cache drops it in its own time.
func (s cachedStorage) Delete(ctx context.Context, path string) error {
	d, ok := s.base.(storage.Deleter)
	if !ok {
		return storage.ErrDeleteNotSupported
	}
	return d.Delete(ctx, path)
}

// Wrap decorates base with read-through (Get) and write-through (Put) caching
// under the given namespace. It is for a backend that holds snapshots: the
// wrapper is a plain Storage, so it neither presigns nor returns metadata,
// and cannot hold deltas.
func Wrap(namespace string, base storage.Storage, cache Cache) storage.Storage {
	return cachedStorage{namespace: namespace, base: base, cache: cache}
}

// Resolver puts the cache chosen by policy(provider, bucket) in front of the
// snapshots of every backend inner returns; a nil policy result leaves that
// backend uncached.
//
// Deltas are never cached: inner's Storage is returned for them as it is. A
// delta is read until the next snapshot absorbs it and not again, and it is
// read together with the metadata its upload was signed with, which a cache
// of bytes does not keep.
//
// Keys are namespaced by "provider/bucket" — NOT by deployment: two Lake
// deployments sharing one cache whose resolvers map the same
// (provider, bucket) pair to DIFFERENT physical buckets (e.g. staging and
// prod both calling it "oss"/"data" against separate accounts) would collide
// on cache keys and could serve each other's bytes. Give such deployments
// separate cache instances/DBs, or distinct provider/bucket naming.
//
//	snapCache := file.NewCache("/var/cache/lake", 5*time.Minute)
//	resolve := cached.Resolver(backends, func(provider, bucket string) cached.Cache {
//	    return snapCache
//	})
func Resolver(inner storage.Resolver, policy func(provider, bucket string) Cache) storage.Resolver {
	if policy == nil {
		return inner
	}
	return func(kind storage.Kind, provider, bucket string) (storage.Storage, error) {
		base, err := inner(kind, provider, bucket)
		if err != nil || base == nil || kind != storage.Snap {
			return base, err // a nil storage is left for Lake to refuse, not wrapped into one that looks like something
		}
		c := policy(provider, bucket)
		if c == nil {
			return base, nil
		}
		return Wrap(provider+"/"+bucket, base, c), nil
	}
}
