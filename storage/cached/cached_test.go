package cached

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hkloudou/lake/v3/storage"
	"github.com/hkloudou/lake/v3/storage/file"
	"github.com/hkloudou/lake/v3/storage/mem"
)

// countingStore is a minimal in-memory storage.Storage that counts Get/Put so a
// test can assert exactly when the backend is (not) touched.
type countingStore struct {
	mu   sync.Mutex
	data map[string][]byte
	gets atomic.Int32
	puts atomic.Int32
}

func newCountingStore() *countingStore { return &countingStore{data: map[string][]byte{}} }

func (s *countingStore) Get(_ context.Context, path string) ([]byte, error) {
	s.gets.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[path]
	if !ok {
		return nil, fmt.Errorf("not found: %s", path)
	}
	return append([]byte(nil), v...), nil
}

func (s *countingStore) Put(_ context.Context, path string, data []byte) error {
	s.puts.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[path] = append([]byte(nil), data...)
	return nil
}

// mapCache is the simplest possible Cache, for exercising Wrap / Resolver
// without a Redis.
type mapCache struct {
	mu sync.Mutex
	m  map[string][]byte
}

func newMapCache() *mapCache { return &mapCache{m: map[string][]byte{}} }

func (c *mapCache) Take(_ context.Context, ns, key string, loader func() ([]byte, error)) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if v, ok := c.m[ns+":"+key]; ok {
		return v, nil
	}
	v, err := loader()
	if err == nil {
		c.m[ns+":"+key] = v
	}
	return v, err
}

func (c *mapCache) Set(_ context.Context, ns, key string, data []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.m[ns+":"+key] = data
	return nil
}

// TestWrap_WriteThroughWarmsCache is the core property: a Put warms the cache,
// so the next Get of the same key is served WITHOUT a backend round-trip. This
// is exactly what spares a freshly saved snapshot its cold object-store GET.
func TestWrap_WriteThroughWarmsCache(t *testing.T) {
	base := newCountingStore()
	w := Wrap("oss|snaps", base, newMapCache())
	ctx := context.Background()

	if err := w.Put(ctx, "ab/cd/100.snap", []byte(`{"a":1}`)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if got := base.puts.Load(); got != 1 {
		t.Fatalf("backend puts = %d, want 1", got)
	}
	got, err := w.Get(ctx, "ab/cd/100.snap")
	if err != nil || string(got) != `{"a":1}` {
		t.Fatalf("Get = %s, %v; want {\"a\":1}", got, err)
	}
	if n := base.gets.Load(); n != 0 {
		t.Fatalf("backend gets = %d, want 0 (served from write-through warm)", n)
	}
}

// TestWrap_ReadThroughCachesMiss: a miss hits the backend once and caches the
// result; subsequent Gets are served from cache.
func TestWrap_ReadThroughCachesMiss(t *testing.T) {
	base := newCountingStore()
	ctx := context.Background()
	if err := base.Put(ctx, "ab/cd/d.dat", []byte(`{"b":2}`)); err != nil {
		t.Fatalf("seed: %v", err)
	}
	w := Wrap("oss|data", base, newMapCache())
	for i := 0; i < 3; i++ {
		if got, err := w.Get(ctx, "ab/cd/d.dat"); err != nil || string(got) != `{"b":2}` {
			t.Fatalf("Get #%d = %s, %v; want {\"b\":2}", i, got, err)
		}
	}
	if n := base.gets.Load(); n != 1 {
		t.Fatalf("backend gets = %d, want 1 (miss once, then cached)", n)
	}
}

// TestWrap_AnEmptyAnswerIsNotKept: no snapshot is empty, so Lake refuses an
// empty one. Kept in a cache, it would go on being refused after the backend
// answers rightly again: a directory keeps a file for good, and Redis for as
// long as it is read. It is refused here already and stored nowhere, so the
// next read asks the backend, and what that answers is kept.
func TestWrap_AnEmptyAnswerIsNotKept(t *testing.T) {
	for name, open := range map[string]func(*testing.T) (Cache, string){
		"a map":       func(*testing.T) (Cache, string) { return newMapCache(), "oss/snaps" },
		"a directory": func(t *testing.T) (Cache, string) { return file.NewCache(t.TempDir(), 0), "oss/snaps" },
		"redis":       func(t *testing.T) (Cache, string) { c, ns := redisCacheForTest(t); return c, ns },
	} {
		t.Run(name, func(t *testing.T) {
			cache, namespace := open(t)
			ctx := context.Background()
			for i, emptied := range []string{"", " \n"} {
				base, path := newCountingStore(), fmt.Sprintf("orders/170000000%d_1.snap", i)
				w := Wrap(namespace, base, cache)
				if err := base.Put(ctx, path, []byte(emptied)); err != nil {
					t.Fatal(err)
				}
				if got, err := w.Get(ctx, path); err == nil || !strings.Contains(err.Error(), "is empty") {
					t.Fatalf("Get of %q = %q, %v; want an error that says it is empty", emptied, got, err)
				}
				if err := base.Put(ctx, path, []byte(`{"total":7}`)); err != nil { // the backend answers rightly again
					t.Fatal(err)
				}
				for range 2 {
					if got, err := w.Get(ctx, path); err != nil || string(got) != `{"total":7}` {
						t.Fatalf("Get after %q = %q, %v; want the snapshot", emptied, got, err)
					}
				}
				if n := base.gets.Load(); n != 2 {
					t.Fatalf("backend gets = %d, want 2: the empty answer, then the snapshot once", n)
				}
			}
		})
	}
}

// TestResolver_PolicyRoutesCache: the combinator wraps a snapshot backend
// only when policy returns a non-nil cache, and a nil policy returns inner
// unchanged.
func TestResolver_PolicyRoutesCache(t *testing.T) {
	inner := func(_ storage.Kind, _, _ string) (storage.Storage, error) { return newCountingStore(), nil }
	resolve := Resolver(inner, func(_, bucket string) Cache {
		if bucket == "cached" {
			return newMapCache()
		}
		return nil
	})
	if raw, err := resolve(storage.Snap, "oss", "raw"); err != nil {
		t.Fatalf("resolve raw: %v", err)
	} else if _, ok := raw.(*countingStore); !ok {
		t.Fatalf("uncached bucket should return the base unwrapped, got %T", raw)
	}
	if wrapped, err := resolve(storage.Snap, "oss", "cached"); err != nil {
		t.Fatalf("resolve cached: %v", err)
	} else if _, ok := wrapped.(*countingStore); ok {
		t.Fatalf("cached bucket should be wrapped, got bare base %T", wrapped)
	}
	if got, err := Resolver(inner, nil)(storage.Snap, "oss", "b"); err != nil {
		t.Fatalf("resolve: %v", err)
	} else if _, ok := got.(*countingStore); !ok {
		t.Fatalf("nil policy should keep inner storage unchanged, got %T", got)
	}
}

// TestResolver_DeltasAreNeverCached: a delta is read with the metadata its
// upload was signed with, and is uploaded through a presigned URL; a cache of
// bytes offers neither. So the backend of deltas comes back as inner made
// it, whatever the policy says of its bucket, and the policy is not asked.
func TestResolver_DeltasAreNeverCached(t *testing.T) {
	base := newCountingStore()
	asked := 0
	resolve := Resolver(
		func(storage.Kind, string, string) (storage.Storage, error) { return base, nil },
		func(_, _ string) Cache { asked++; return newMapCache() },
	)
	got, err := resolve(storage.Delta, "oss", "data")
	if err != nil {
		t.Fatal(err)
	}
	if got != storage.Storage(base) || asked != 0 {
		t.Fatalf("resolve(Delta) = %T after asking the policy %d times; want the backend itself, unasked", got, asked)
	}
	if snaps, _ := resolve(storage.Snap, "oss", "data"); snaps == storage.Storage(base) || asked != 1 {
		t.Fatalf("resolve(Snap) = %T after asking the policy %d times; want it wrapped", snaps, asked)
	}
}

// TestResolver_DirectoryCacheInFrontOfABucket: the cache is whatever the
// program hands the policy. With file.NewCache a snapshot stays in its
// bucket and a directory answers the reads: a Put lands in both, at
// root/provider/bucket/path in the directory, and a Get never reaches the
// bucket.
func TestResolver_DirectoryCacheInFrontOfABucket(t *testing.T) {
	var _ Cache = (*file.Cache)(nil)

	ctx, root := context.Background(), t.TempDir()
	base := newCountingStore()
	dirCache := file.NewCache(root, time.Hour)
	resolve := Resolver(
		func(storage.Kind, string, string) (storage.Storage, error) { return base, nil },
		func(_, _ string) Cache { return dirCache },
	)
	snaps, err := resolve(storage.Snap, "oss", "my-bucket")
	if err != nil {
		t.Fatal(err)
	}

	const path = "acme/.common/orders/1700000000_5.snap"
	if err := snaps.Put(ctx, path, []byte(`{"total":7}`)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if n := base.puts.Load(); n != 1 {
		t.Fatalf("bucket puts = %d, want 1: the bucket stays the place of record", n)
	}
	onDisk := filepath.Join(root, "oss", "my-bucket", "acme", ".common", "orders", "1700000000_5.snap")
	if data, err := os.ReadFile(onDisk); err != nil || !strings.HasPrefix(string(data), `{"total":7}`) {
		t.Fatalf("cache file = %q, %v", data, err)
	}
	if got, err := snaps.Get(ctx, path); err != nil || string(got) != `{"total":7}` {
		t.Fatalf("Get = %q, %v", got, err)
	}
	if n := base.gets.Load(); n != 0 {
		t.Fatalf("the bucket was read %d times; the directory should have answered", n)
	}
}

// TestWrap_DeleteGoesToTheBackend: a cleanup works through the caching
// wrapper as it does without it. Delete reaches the backend when it can
// delete; when it cannot, the wrapper says so instead of pretending.
func TestWrap_DeleteGoesToTheBackend(t *testing.T) {
	ctx := context.Background()
	backend := mem.New().Bucket("snaps")
	w := Wrap("mem/snaps", backend, newMapCache())
	if err := w.Put(ctx, "users/1_1.snap", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := w.(storage.Deleter).Delete(ctx, "users/1_1.snap"); err != nil {
		t.Fatal(err)
	}
	if _, err := backend.Get(ctx, "users/1_1.snap"); err == nil {
		t.Fatal("the object is still in the backend after a delete through the wrapper")
	}

	bare := Wrap("p/b", newCountingStore(), newMapCache()) // Get and Put only
	if err := bare.(storage.Deleter).Delete(ctx, "users/1_1.snap"); !errors.Is(err, storage.ErrDeleteNotSupported) {
		t.Errorf("Delete on a backend that cannot delete = %v, want ErrDeleteNotSupported", err)
	}
}

// TestResolver_ANilStorageIsNotWrapped: a resolver that returns no storage
// and no error has made a mistake, and Lake says so when it is handed nil.
// Wrapped, the nil would look like a storage and fail at its first use.
func TestResolver_ANilStorageIsNotWrapped(t *testing.T) {
	inner := func(storage.Kind, string, string) (storage.Storage, error) { return nil, nil }
	got, err := Resolver(inner, func(_, _ string) Cache { return newMapCache() })(storage.Snap, "oss", "snaps")
	if got != nil || err != nil {
		t.Fatalf("Resolver = %v, %v; want the nil it was given", got, err)
	}
}
