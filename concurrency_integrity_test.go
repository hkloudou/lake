package lake

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hkloudou/lake/v3/storage"
	"github.com/hkloudou/lake/v3/storage/cached"
	"github.com/hkloudou/lake/v3/storage/file"
	"github.com/hkloudou/lake/v3/storage/mem"
)

// TestConcurrentReadsSeeWholeWritesAndNeverGoBack_Redis runs everything at
// once: several writers, several readers, snapshots being saved by every
// read, two instances with a snapshot cache directory each, and a sweep
// deleting cache files in a loop. Whatever interleaving that produces, a
// read must return a state the catalog really was in:
//
//   - never half of a write: each write sets two fields to one number, and
//     a reader must always find the two equal;
//   - never an older state than it has already seen: a writer's number only
//     grows, so no reader may see it shrink;
//   - and once the writers have stopped, exactly the last write of each.
func TestConcurrentReadsSeeWholeWritesAndNeverGoBack_Redis(t *testing.T) {
	rdb := redisTestDB(t, 13)
	prefix := testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")
	store, ctx := mem.New(), context.Background()

	// Two instances of one deployment: the same index and buckets, and a
	// snapshot cache directory of their own.
	var (
		clients []*Client
		caches  []*file.Cache
	)
	for range 2 {
		dirCache := file.NewCache(t.TempDir(), time.Second)
		resolve := cached.Resolver(presignResolver(store), func(kind storage.Kind, _, _ string) cached.Cache {
			if kind == storage.Snap {
				return dirCache
			}
			return nil
		})
		clients = append(clients, newClient(prefix, rdb, resolve, WithSnapTarget("mem", "snaps")))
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
				// A short pause, or the writers leave the readers thousands of
				// deltas behind and hardly any read meets a fresh snapshot.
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
	snap, _ := clients[0].idx.GetLatestSnap(ctx, catalog)
	if snap == nil {
		t.Error("no snapshot was published: the snapshot path was not exercised")
	}
	t.Logf("%d writes and %d reads side by side", total, reads.Load())
}
