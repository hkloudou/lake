package index

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// indexTestRedis 返回一个真实的 Redis 客户端（db 13——索引数据，不是缓存）
// 和一个唯一的键前缀，Redis 连不上时则跳过测试。每个索引 Redis 测试（快照、
// notify）都共用它。它从不清空这个 DB：清理时只删除本测试的 "<prefix>:*"
// 键，所以其他任何数据都不受影响。地址默认是 127.0.0.1:6379；
// LAKE_TEST_REDIS_ADDR 可以覆盖它（根包的辅助函数认的也是这个变量）。
func indexTestRedis(t *testing.T) (*redis.Client, string) {
	t.Helper()
	addr := os.Getenv("LAKE_TEST_REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	// MaxRetries -1 / DialerRetries 1：Redis 不在时，让决定是否跳过的那次探测
	// 快速失败，而不是把 ping 的 context 耗在 go-redis 的重试循环里。
	rdb := redis.NewClient(&redis.Options{Addr: addr, DB: 13, DialTimeout: 200 * time.Millisecond, MaxRetries: -1, DialerRetries: 1})
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("redis not reachable, skipping integration test: %v", err)
	}
	prefix := fmt.Sprintf("laketest_%d_%s", os.Getpid(), strings.ReplaceAll(t.Name(), "/", "_"))
	t.Cleanup(func() {
		c := context.Background()
		var cursor uint64
		for {
			keys, next, err := rdb.Scan(c, cursor, prefix+":*", 256).Result()
			if err != nil {
				break
			}
			if len(keys) > 0 {
				rdb.Del(c, keys...)
			}
			if next == 0 {
				break
			}
			cursor = next
		}
		_ = rdb.Close()
	})
	return rdb, prefix
}

// liveSnap 是一次读取所看到的 catalog 当前快照：也就是 List 连同 delta 一起
// 返回的那个。
func liveSnap(ctx context.Context, x *Index, catalog string) (*SnapInfo, error) {
	l := x.List(ctx, catalog)
	return l.Snap, l.Err
}

// record 把一条快照记录直接放进 catalog 的 zset，写法与 AddSnap 相同，但
// 不带 AddSnap 的条件，供那些针对读取记录的测试使用。
func record(t *testing.T, x *Index, catalog string, stop TimeSeqID, uri string) {
	t.Helper()
	if err := x.rdb.ZAdd(context.Background(), x.snapKey(catalog), redis.Z{Score: stop.Score(), Member: uri}).Err(); err != nil {
		t.Fatal(err)
	}
}

// write 提交一个 delta 并返回它的 tsSeq。
func write(t *testing.T, x *Index, catalog string, n int) TimeSeqID {
	t.Helper()
	id, err := x.Notify(context.Background(), catalog, fmt.Sprintf("oss://b/%s/%032x.dat", catalog, n))
	if err != nil {
		t.Fatalf("Notify: %v", err)
	}
	return id
}

func snapURI(catalog string, stop TimeSeqID) string {
	return "oss://b/" + catalog + "/" + stop.String() + ".snap"
}

// scriptFlushRedis 是 indexTestRedis 再加一次整个服务器范围的
// SCRIPT FLUSH——也就是 Redis 重启之后的状态。需要主动开启
// （LAKE_TEST_SCRIPT_FLUSH=1，由 CI 针对它专用的 Redis 设置）：这次 flush
// 会清掉该服务器每个客户端的脚本缓存，这会搞坏一个用 pipeline 发 EVALSHA
// 却没有重新加载路径的无关客户端，所以共用的 Redis 会跳过这些测试。
func scriptFlushRedis(t *testing.T) (*Index, context.Context) {
	t.Helper()
	if os.Getenv("LAKE_TEST_SCRIPT_FLUSH") != "1" {
		t.Skip("set LAKE_TEST_SCRIPT_FLUSH=1 to run (issues a server-wide SCRIPT FLUSH; only safe on a dedicated Redis)")
	}
	rdb, prefix := indexTestRedis(t)
	ctx := context.Background()
	if err := rdb.ScriptFlush(ctx).Err(); err != nil {
		t.Fatalf("SCRIPT FLUSH: %v", err)
	}
	return New(rdb, prefix), ctx
}
