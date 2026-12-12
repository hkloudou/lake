package lake

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hkloudou/lake/v3/storage/cached"
	"github.com/hkloudou/lake/v3/storage/file"
	"github.com/hkloudou/lake/v3/storage/mem"
)

// TestConcurrentReadsSeeWholeWritesAndNeverGoBack 让所有事情同时进行：
// 多个写入方、多个读取方、每次读取都在保存快照、两个实例各有一个快照缓存
// 目录，还有一个清扫在循环里删除缓存文件。不管由此产生怎样的交错，一次
// 读取返回的必须是 catalog 确实处于过的状态：
//
//   - 绝不是半次写入：每次写入把两个字段设为同一个数，读取方必须总是发现
//     这两个字段相等；
//   - 绝不是比它已经见过的更旧的状态：每个写入方的数只增不减，所以任何
//     读取方都不能看到它变小；
//   - 而写入方都停止之后，恰好是每个写入方的最后一次写入。
func TestConcurrentReadsSeeWholeWritesAndNeverGoBack(t *testing.T) {
	rdb := redisTestDB(t, 13)
	prefix := testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")
	store, ctx := mem.New(), context.Background()

	// 同一个部署的两个实例：相同的索引和 bucket，各有自己的快照缓存目录。
	var (
		clients []*Client
		caches  []*file.Cache
	)
	for range 2 {
		dirCache := file.NewCache(t.TempDir(), time.Second)
		resolve := cached.Resolver(presignResolver(store), func(_, _ string) cached.Cache { return dirCache })
		clients = append(clients, testClient(prefix, rdb, resolve, WithSnapTarget("mem", "snaps")))
		caches = append(caches, dirCache)
	}

	const (
		catalog = "acct/.common/state"
		writers = 3
		readers = 6
	)
	var (
		wg      sync.WaitGroup
		stop    = make(chan struct{})
		written [writers]atomic.Int64
		reads   atomic.Int64
	)
	running := func() bool {
		select {
		case <-stop:
			return false
		default:
			return true
		}
	}
	for w := range writers {
		wg.Go(func() {
			c := clients[w%len(clients)]
			for i := int64(1); running(); i++ {
				h, err := beginWrite(c, WriteRequest{Catalog: catalog, Path: "/", MergeType: MergeTypeRFC7396, Provider: "mem", Bucket: "data"})
				if err == nil {
					err = upload(store, h, fmt.Sprintf(`{"a%d":%d,"b%d":%d}`, w, i, w, i))
				}
				if err == nil {
					err = c.WriteNotify(ctx, h)
				}
				if err != nil {
					t.Errorf("writer %d: %v", w, err)
					return
				}
				written[w].Store(i)
				// 稍停一下，否则写入方会把读取方甩开几千个 delta，几乎没有哪次读取能
				// 遇上一个新的快照。
				time.Sleep(time.Millisecond)
			}
		})
	}
	for r := range readers {
		wg.Go(func() {
			c := clients[r%len(clients)]
			var last [writers]float64
			for running() {
				doc, err := ReadMap(ctx, c.List(ctx, catalog))
				if err != nil {
					t.Errorf("reader %d: %v", r, err)
					return
				}
				for w := range writers {
					a, _ := doc[fmt.Sprintf("a%d", w)].(float64)
					b, _ := doc[fmt.Sprintf("b%d", w)].(float64)
					if a != b {
						t.Errorf("reader %d saw half of a write of writer %d: a=%v b=%v", r, w, a, b)
						return
					}
					if a < last[w] {
						t.Errorf("reader %d went back in time for writer %d: %v after %v", r, w, a, last[w])
						return
					}
					last[w] = a
				}
				reads.Add(1)
			}
		})
	}
	wg.Go(func() {
		for running() {
			for _, dirCache := range caches {
				if _, _, err := dirCache.Sweep(ctx, time.Millisecond); err != nil {
					t.Errorf("Sweep: %v", err)
					return
				}
			}
		}
	})
	time.Sleep(1500 * time.Millisecond)
	close(stop)
	wg.Wait()
	if t.Failed() {
		return
	}

	var total int64
	for w := range writers {
		total += written[w].Load()
	}
	if total == 0 || reads.Load() == 0 {
		t.Fatalf("%d writes and %d reads: nothing ran side by side", total, reads.Load())
	}
	for i, c := range clients {
		doc, err := ReadMap(ctx, c.List(ctx, catalog))
		if err != nil {
			t.Fatalf("final read on instance %d: %v", i, err)
		}
		for w := range writers {
			want := float64(written[w].Load())
			if a, b := doc[fmt.Sprintf("a%d", w)], doc[fmt.Sprintf("b%d", w)]; a != want || b != want {
				t.Errorf("instance %d, writer %d: final state a=%v b=%v, want the last write %v", i, w, a, b, want)
			}
		}
	}
	snap, _ := liveSnap(ctx, clients[0], catalog)
	if snap == nil {
		t.Error("no snapshot was published: the snapshot path was not exercised")
	}
	t.Logf("%d writes and %d reads side by side", total, reads.Load())
}
