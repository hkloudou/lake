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

// indexTestRedis returns a real Redis client (db 13 — index data, not cache)
// and a unique key prefix, or skips when Redis is unreachable. Shared by every
// index Redis test (snapshots, notify). It never flushes the DB: cleanup
// deletes only this test's "<prefix>:*" keys, so any other data is untouched.
// The address defaults to 127.0.0.1:6379; LAKE_TEST_REDIS_ADDR overrides it
// (same variable the root package's helper honours).
func indexTestRedis(t *testing.T) (*redis.Client, string) {
	t.Helper()
	addr := os.Getenv("LAKE_TEST_REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	// MaxRetries -1 / DialerRetries 1: fail the skip probe fast when Redis is
	// absent instead of burning the ping context in go-redis retry loops.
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

// liveSnap is the catalog's live snapshot as a read sees it: what List
// returns with the deltas.
func liveSnap(ctx context.Context, x *Index, catalog string) (*SnapInfo, error) {
	l := x.List(ctx, catalog)
	return l.Snap, l.Err
}

// record puts a snapshot record straight into the catalog's zset, as AddSnap
// writes it and without AddSnap's condition, for tests that are about
// reading records.
func record(t *testing.T, x *Index, catalog string, stop TimeSeqID, uri string) {
	t.Helper()
	if err := x.rdb.ZAdd(context.Background(), x.snapKey(catalog), redis.Z{Score: stop.Score(), Member: uri}).Err(); err != nil {
		t.Fatal(err)
	}
}

// write commits one delta and returns its tsSeq.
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

// scriptFlushRedis is indexTestRedis plus a server-wide SCRIPT FLUSH — the
// state after a Redis restart. Opt-in (LAKE_TEST_SCRIPT_FLUSH=1, set by CI
// against its dedicated Redis): the flush clears the script cache for every
// client of the server, which would break an unrelated client that pipelines
// EVALSHA without a reload path, so a shared Redis skips these tests.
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
