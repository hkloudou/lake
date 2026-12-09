package index

import (
	"context"
	"slices"
	"testing"

	"github.com/redis/go-redis/v9"
)

// TestNotifyMemberConsistency_Redis pins the Lua↔Go contract: the notify
// script is the sole encoder of a delta (member via cjson, score via
// ts + seq/1e6) and DecodeDeltaMember + TimeSeqIDOfScore are the decoders.
// Only a real Redis catches a drift between the two.
func TestNotifyMemberConsistency_Redis(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)
	ctx := context.Background()
	const catalog = "users"

	ts1, err := x.Notify(ctx, catalog, "/profile", MergeTypeRFC7396, "oss://bucket/users/a.dat")
	if err != nil {
		t.Fatalf("Notify #1: %v", err)
	}
	ts2, err := x.Notify(ctx, catalog, "/", MergeTypeReplace, "oss://bucket/users/b.dat")
	if err != nil {
		t.Fatalf("Notify #2: %v", err)
	}

	zs, err := rdb.ZRangeByScoreWithScores(ctx, x.deltaKey(catalog), &redis.ZRangeBy{Min: "-inf", Max: "+inf"}).Result()
	if err != nil || len(zs) != 2 {
		t.Fatalf("zset = %v, %v; want the two writes", zs, err)
	}
	for i, want := range []struct {
		tsSeq TimeSeqID
		mt    MergeType
		path  string
		uri   string
	}{{ts1, MergeTypeRFC7396, "/profile", "oss://bucket/users/a.dat"}, {ts2, MergeTypeReplace, "/", "oss://bucket/users/b.dat"}} {
		d := DecodeOrFatal(t, zs[i])
		if d.TsSeq != want.tsSeq || d.TsSeq.Score() != zs[i].Score || d.MergeType != want.mt || d.Path != want.path || d.URI != want.uri {
			t.Fatalf("entry %d decodes to %+v at score %v; want %+v — the Lua member or score drifted from the Go decoder", i, d, zs[i].Score, want)
		}
	}
}

// TestNotifyCommitsAHandleOnce: notifying a write again finds its entry in
// the log and returns the tsSeq it has, without appending and without a
// record of its own anywhere else — whatever was written in between, and
// whether or not a snapshot has absorbed it since. What makes two calls the
// same write is the merge type, the path and the uri together. Once the
// entry is gone from the log, the same call is a new write.
func TestNotifyCommitsAHandleOnce(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)
	ctx := context.Background()
	notify := func(path, uri string) TimeSeqID {
		t.Helper()
		id, err := x.Notify(ctx, "users", path, MergeTypeRFC7396, uri)
		if err != nil {
			t.Fatalf("Notify: %v", err)
		}
		return id
	}
	entries := func() int64 { return rdb.ZCard(ctx, x.deltaKey("users")).Val() }

	a := notify("/profile", "oss://bucket/users/a.dat")
	b := notify("/profile", "oss://bucket/users/b.dat")
	if again := notify("/profile", "oss://bucket/users/a.dat"); again != a || entries() != 2 {
		t.Fatalf("the repeat got %v with %d entries; want the original %v and still 2", again, entries(), a)
	}

	// A snapshot absorbs both; the entries stay in the log until a Collect.
	if err := x.AddSnap(ctx, "users", b, "oss://bucket/users/"+b.String()+".snap"); err != nil {
		t.Fatal(err)
	}
	if again := notify("/profile", "oss://bucket/users/a.dat"); again != a || entries() != 2 {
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

	// The same uri under another path is another write.
	if other := notify("/settings", "oss://bucket/users/a.dat"); other == a || entries() != 3 {
		t.Fatalf("the same uri under another path got %v with %d entries; want a new write", other, entries())
	}

	// Removed from the log, the handle commits again, as the newest write.
	if removed, err := x.RemoveDelta(ctx, "users", a); err != nil || !removed {
		t.Fatalf("RemoveDelta = %v, %v", removed, err)
	}
	if again := notify("/profile", "oss://bucket/users/a.dat"); again.Score() <= b.Score() || entries() != 3 {
		t.Fatalf("the repeat after the removal got %v with %d entries; want a new write after %v", again, entries(), b)
	}
}

func DecodeOrFatal(t *testing.T, z redis.Z) *DeltaInfo {
	t.Helper()
	d, err := DecodeDeltaMember(z.Member.(string), z.Score)
	if err != nil {
		t.Fatal(err)
	}
	return d
}
