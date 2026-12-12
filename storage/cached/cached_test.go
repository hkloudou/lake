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

// countingStore 是一个最小的内存 storage.Storage，它统计 Get/Put 的次数，好让
// 测试能精确断言后端何时被（或没有被）触及。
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

// mapCache 是尽可能简单的 Cache，用来在没有 Redis 的情况下演练
// Wrap / Resolver。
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

// TestWrap_WriteThroughWarmsCache 是核心性质：一次 Put 预热缓存，所以对同一个
// 键的下一次 Get 不需要后端往返就能得到回答。正是这一点让刚保存的快照省去一次
// 冷的对象存储 GET。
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

// TestWrap_ReadThroughCachesMiss：一次未命中访问后端一次并缓存结果；之后的
// Get 由缓存提供。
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

// TestWrap_AnEmptyAnswerIsNotKept：没有哪个快照是空的，所以 Lake 拒绝空快照。
// 如果把它留在缓存里，后端重新给出正确回答之后它还会继续被拒绝：目录会永远
// 留着一个文件，Redis 则只要它还在被读取就一直留着。它在这里就已被拒绝，哪里
// 也不存，所以下一次读取去问后端，后端的回答会被留下。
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
				if err := base.Put(ctx, path, []byte(`{"total":7}`)); err != nil { // 后端重新给出正确回答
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

// TestResolver_PolicyRoutesCache：这个组合子只在 policy 返回非 nil 的缓存时
// 才包装快照后端，而 policy 为 nil 时原样返回 inner。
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

// TestResolver_DeltasAreNeverCached：delta 是连同其上传签名时所用的元数据一起
// 读取的，并且通过预签名 URL 上传；一个只存字节的缓存两样都提供不了。所以不管
// policy 对它的 bucket 怎么说，delta 的后端都按 inner 造出来的样子返回，
// policy 也不会被问到。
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

// TestResolver_DirectoryCacheInFrontOfABucket：缓存是什么，取决于程序交给
// policy 的是什么。用 file.NewCache 时，快照留在它的 bucket 里，由一个目录来
// 回答读取：一次 Put 两边都落，在目录里落在 root/provider/bucket/path，而 Get
// 永远到不了 bucket。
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

// TestWrap_DeleteGoesToTheBackend：清理工作隔着缓存包装器照样进行，和没有它时
// 一样。后端能删除时，Delete 到达后端；不能时，包装器如实说明，而不是假装。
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

	bare := Wrap("p/b", newCountingStore(), newMapCache()) // 只有 Get 和 Put
	if err := bare.(storage.Deleter).Delete(ctx, "users/1_1.snap"); !errors.Is(err, storage.ErrDeleteNotSupported) {
		t.Errorf("Delete on a backend that cannot delete = %v, want ErrDeleteNotSupported", err)
	}
}

// TestResolver_ANilStorageIsNotWrapped：一个既不返回 storage 也不返回错误的
// resolver 是犯了错，Lake 在拿到 nil 时会指出这一点。如果被包装起来，这个 nil
// 会看起来像一个 storage，并在第一次使用时失败。
func TestResolver_ANilStorageIsNotWrapped(t *testing.T) {
	inner := func(storage.Kind, string, string) (storage.Storage, error) { return nil, nil }
	got, err := Resolver(inner, func(_, _ string) Cache { return newMapCache() })(storage.Snap, "oss", "snaps")
	if got != nil || err != nil {
		t.Fatalf("Resolver = %v, %v; want the nil it was given", got, err)
	}
}
