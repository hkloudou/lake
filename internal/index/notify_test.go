package index

import (
	"context"
	"slices"
	"testing"

	"github.com/redis/go-redis/v9"
)

// TestNotifyScoreConsistency_Redis pins the Lua↔Go contract: the notify
// script stores the uri as the member, untouched, at the score
// ts + seq/1e6, and TimeSeqIDOfScore takes the tsSeq back out of it. Only a
// real Redis catches a drift between the two.
func TestNotifyScoreConsistency_Redis(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)
	ctx := context.Background()
	const catalog = "users"

	uris := []string{"oss://bucket/users/a.dat", "oss://bucket/users/b.dat"}
	var issued []TimeSeqID
	for i, uri := range uris {
		id, err := x.Notify(ctx, catalog, uri)
		if err != nil {
			t.Fatalf("Notify #%d: %v", i+1, err)
		}
		issued = append(issued, id)
	}

	zs, err := rdb.ZRangeByScoreWithScores(ctx, x.deltaKey(catalog), &redis.ZRangeBy{Min: "-inf", Max: "+inf"}).Result()
	if err != nil || len(zs) != 2 {
		t.Fatalf("zset = %v, %v; want the two writes", zs, err)
	}
	for i, z := range zs {
		got, err := decodeEntry(z.Member.(string), z.Score)
		if err != nil || z.Member != uris[i] || got != issued[i] || got.Score() != z.Score {
			t.Fatalf("entry %d is %q at %v, read as %v (%v); want %q at %v — the Lua score drifted from the Go decoder",
				i, z.Member, z.Score, got, err, uris[i], issued[i])
		}
	}
	if l := x.List(ctx, catalog); l.Err != nil || len(l.Deltas) != 2 || l.Deltas[0].URI != uris[0] || l.Deltas[1].TsSeq != issued[1] {
		t.Fatalf("List = %+v; want the two writes in order", l)
	}
}

// TestNotifyCommitsAHandleOnce: notifying a write again finds its entry in
// the log and returns the tsSeq it has, without appending and without a
// record of its own anywhere else — whatever was written in between, and
// whether or not a snapshot has absorbed it since. What makes two calls the
// same write is the uri. Once the entry is gone from the log, the same call
// is a new write.
func TestNotifyCommitsAHandleOnce(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)
	ctx := context.Background()
	notify := func(uri string) TimeSeqID {
		t.Helper()
		id, err := x.Notify(ctx, "users", uri)
		if err != nil {
			t.Fatalf("Notify: %v", err)
		}
		return id
	}
	entries := func() int64 { return rdb.ZCard(ctx, x.deltaKey("users")).Val() }

	a := notify("oss://bucket/users/a.dat")
	b := notify("oss://bucket/users/b.dat")
	if again := notify("oss://bucket/users/a.dat"); again != a || entries() != 2 {
		t.Fatalf("the repeat got %v with %d entries; want the original %v and still 2", again, entries(), a)
	}

	// A snapshot absorbs both; the entries stay in the log until a Collect.
	if err := x.AddSnap(ctx, "users", b, "oss://bucket/users/"+b.String()+".snap"); err != nil {
		t.Fatal(err)
	}
	if again := notify("oss://bucket/users/a.dat"); again != a || entries() != 2 {
		t.Fatalf("the repeat after a snapshot got %v with %d entries; want the original %v and still 2", again, entries(), a)
	}
	if l := x.List(ctx, "users"); l.Err != nil || len(l.Deltas) != 0 {
		t.Fatalf("List = %+v; want nothing past the snapshot", l)
	}

	// The index holds the log, the snapshots and the allocator: nothing else.
	keys, _ := rdb.Keys(ctx, prefix+":*").Result()
	slices.Sort(keys)
	if want := []string{x.deltaKey("users"), x.snapKey("users"), x.allocKey("users")}; !slices.Equal(keys, want) {
		t.Fatalf("keys = %v, want %v", keys, want)
	}

	// Removed from the log, the handle commits again, as the newest write.
	if removed, err := x.RemoveDelta(ctx, "users", a); err != nil || !removed {
		t.Fatalf("RemoveDelta = %v, %v", removed, err)
	}
	if again := notify("oss://bucket/users/a.dat"); again.Score() <= b.Score() || entries() != 2 {
		t.Fatalf("the repeat after the removal got %v with %d entries; want a new write after %v", again, entries(), b)
	}
}
