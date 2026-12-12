package cached

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// redisCacheForTest 返回本地测试 Redis（db 14，缓存层）上的一个 RedisCache，
// 否则跳过测试。键按测试加前缀，并在清理时删除。
func redisCacheForTest(t *testing.T) (*RedisCache, string) {
	t.Helper()
	addr := os.Getenv("LAKE_TEST_REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr, DB: 14, DialTimeout: 200 * time.Millisecond, MaxRetries: -1, DialerRetries: 1})
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		t.Skipf("redis not reachable, skipping integration test: %v", err)
	}
	ns := fmt.Sprintf("cachetest_%d_%s", os.Getpid(), t.Name())
	t.Cleanup(func() {
		c := context.Background()
		keys, _ := rdb.Keys(c, "lake3:c:"+ns+":*").Result()
		if len(keys) > 0 {
			rdb.Del(c, keys...)
		}
		_ = rdb.Close()
	})
	return NewRedisCache(rdb, time.Minute), ns
}

// TestRedisCacheConcurrentTakeCopies：对同一个键并发调用 Take 的调用方只运行
// loader 一次，并且各自收到一个私有的切片；Lake 的读取路径允许调用方修改
// 合并后的文档，而对一个已完全做成快照的 catalog 来说，这个文档就是 Take
// 返回的那个切片。
func TestRedisCacheConcurrentTakeCopies(t *testing.T) {
	c, ns := redisCacheForTest(t)
	ctx := context.Background()

	const n = 8
	var loads atomic.Int32
	gate := make(chan struct{})
	results := make([][]byte, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Go(func() {
			<-gate
			v, err := c.Take(ctx, ns, "k", func() ([]byte, error) {
				loads.Add(1)
				time.Sleep(30 * time.Millisecond) // 加宽 flight 的窗口
				return []byte(`{"doc":1}`), nil
			})
			if err != nil {
				t.Error(err)
				return
			}
			results[i] = v
		})
	}
	close(gate)
	wg.Wait()

	if loads.Load() != 1 {
		t.Fatalf("loader ran %d times, want 1 (single-flight)", loads.Load())
	}
	for i, v := range results {
		if v == nil {
			t.Fatalf("result %d missing", i)
		}
		for j := i + 1; j < n; j++ {
			if results[j] != nil && &v[0] == &results[j][0] {
				t.Fatalf("results %d and %d share a backing array", i, j)
			}
		}
	}
	results[0][0] = 'X'
	v, err := c.Take(ctx, ns, "k", func() ([]byte, error) { return nil, fmt.Errorf("loader must not run on a hit") })
	if err != nil || !bytes.Equal(v, []byte(`{"doc":1}`)) {
		t.Fatalf("cache content corrupted by caller mutation: %q err=%v", v, err)
	}
}

// TestRedisCacheHitDoesNotSerialize：在另一个不相关的键的 loader 卡住时，一次
// 命中照样完成；命中从不进入 single flight。
func TestRedisCacheHitDoesNotSerialize(t *testing.T) {
	c, ns := redisCacheForTest(t)
	ctx := context.Background()
	if err := c.Set(ctx, ns, "hot", []byte("v")); err != nil {
		t.Fatal(err)
	}
	stuck := make(chan struct{})
	go c.Take(ctx, ns, "cold", func() ([]byte, error) { <-stuck; return []byte("cold"), nil })
	defer close(stuck)

	done := make(chan struct{})
	go func() {
		if v, err := c.Take(ctx, ns, "hot", func() ([]byte, error) { return nil, fmt.Errorf("loader ran for a cached key") }); err != nil || string(v) != "v" {
			t.Errorf("hit = %q, %v", v, err)
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("hit blocked behind an unrelated in-flight miss")
	}
}

// TestNewRedisCache_NilClientPanics：缺少 Redis 是程序的错误，在传入它的地方
// 就报告，而不是等到第一次读取。
func TestNewRedisCache_NilClientPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("NewRedisCache(nil, ...) did not panic")
		}
	}()
	NewRedisCache(nil, time.Minute)
}

// TestRedisCache_KeysStartWithLake3：Lake 的每个 Redis 键都以 "lake3" 开头，
// 缓存的键也不例外，不管它在哪个 Redis 里。
func TestRedisCache_KeysStartWithLake3(t *testing.T) {
	c := &RedisCache{}
	if got, want := c.cacheKey("oss/snaps", "acme/orders/1_1.snap"), "lake3:c:oss/snaps:acme/orders/1_1.snap"; got != want {
		t.Fatalf("cache key = %q, want %q", got, want)
	}
}
