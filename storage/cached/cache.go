// Package cached is a ready-made caching decorator for any storage.Storage,
// composed in a storage.Resolver (alongside the storage backends). Lake core
// is cache-agnostic: it only ever calls Get/Put on the Storage the Resolver
// returns, so caching is entirely an embedder concern wired here.
//
// Wrap adds read-through caching on Get and write-through warming on Put — the
// latter is why a freshly saved snapshot is served from cache on the next read
// instead of a cold object-store round-trip. It is for snapshots: the wrapper
// neither presigns nor returns an object's metadata, and Resolver never puts
// it in front of the backend of deltas.
package cached

import "context"

// Cache is a []byte cache keyed by (namespace, key). Take is read-through with a
// single-flight loader on miss; Set is the write-through path used to warm the
// cache with bytes the caller already holds. Two ship: NewRedisCache here, and
// file.NewCache (storage/file) for a snapshot cache in a directory.
type Cache interface {
	Take(ctx context.Context, namespace, key string, loader func() ([]byte, error)) ([]byte, error)
	Set(ctx context.Context, namespace, key string, data []byte) error
}
